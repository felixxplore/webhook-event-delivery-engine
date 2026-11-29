# 02 · API Specification

Base path: `/api/v1`. All bodies are JSON (`Content-Type: application/json`). All timestamps are ISO-8601 UTC (`2026-11-29T08:30:00Z`).

## 1. Conventions

### Authentication
| Audience | Header | Used by |
|---|---|---|
| Tenant | `X-API-Key: wh_live_...` | everything under `/api/v1/events*` and `/api/v1/stats` |
| Admin | `X-Admin-Token: <config webhook.admin-token>` | everything under `/api/v1/admin/*` |
| Public | none | `/actuator/health`, `/actuator/prometheus`, `/api/v1/ping` |

### Error body (all non-2xx responses)
```json
{
  "timestamp": "2026-11-29T08:30:00Z",
  "status": 429,
  "error": "Too Many Requests",
  "code": "RATE_LIMITED",
  "message": "Rate limit of 100 events/sec exceeded",
  "path": "/api/v1/events"
}
```
Error codes: `VALIDATION_ERROR` (400), `INVALID_API_KEY` (401), `INVALID_ADMIN_TOKEN` (401), `TENANT_DISABLED` (403), `NOT_FOUND` (404), `INVALID_STATE` (409), `IDEMPOTENCY_MISMATCH` (422), `RATE_LIMITED` (429), `SERVICE_UNAVAILABLE` (503), `INTERNAL_ERROR` (500).
For `VALIDATION_ERROR` add `"details": [{"field":"eventType","message":"must not be blank"}]`.

### Pagination
Query: `?page=0&size=20`. Response:
```json
{ "content": [ ... ], "page": 0, "size": 20, "totalElements": 134 }
```

---

## 2. Admin: tenants

### POST `/api/v1/admin/tenants`: create tenant
Request:
```json
{ "name": "Acme Corp", "webhookUrl": "https://acme.example.com/hooks", "rateLimitPerSec": 100 }
```
Validation: `name` 1-100 chars; `webhookUrl` valid URL passing SSRF rules (D15); `rateLimitPerSec` 1-10000 (default 100 if omitted).

Response `201`:
```json
{
  "id": "6f1c2c0e-....",
  "name": "Acme Corp",
  "webhookUrl": "https://acme.example.com/hooks",
  "rateLimitPerSec": 100,
  "apiKey": "wh_live_xxxxxxxx...",
  "webhookSecret": "whsec_xxxxxxxx...",
  "createdAt": "2026-11-29T08:30:00Z"
}
```
`apiKey` is shown **only here**. Errors: 400, 401.

### GET `/api/v1/admin/tenants/{id}`
`200` same shape **without** `apiKey` and `webhookSecret`, plus `"apiKeyPrefix":"wh_live_ab12"`, `"active":true`. `404` if unknown.

### PATCH `/api/v1/admin/tenants/{id}`
Request (all optional): `{ "webhookUrl": "...", "rateLimitPerSec": 500, "active": false }`. Returns updated tenant. Must **evict tenant cache** (auth cache) so changes apply immediately.

### POST `/api/v1/admin/tenants/{id}/rotate-secret`
`200` `{ "webhookSecret": "whsec_new..." }`. (Old secret stops working immediately; grace period is future work.)

---

## 3. Tenant: events

### POST `/api/v1/events`: ingest an event
Headers: `X-API-Key`, `Idempotency-Key` (required, 1-128 chars), `Content-Type`.
Request:
```json
{ "eventType": "payment.succeeded", "payload": { "orderId": "1234", "amount": 49900, "currency": "INR" } }
```
Validation: `eventType` matches `^[a-zA-Z0-9._-]{1,100}$`; `payload` is a JSON object, serialized size ≤ 256 KB.

| Outcome | Status | Body / headers |
|---|---|---|
| Accepted | `202` | `{ "eventId": "uuid", "status": "PENDING" }` |
| Duplicate key, same content | `200` | same body as original, header `Idempotent-Replayed: true` |
| Duplicate key, different content | `422` | `IDEMPOTENCY_MISMATCH` |
| Missing/blank `Idempotency-Key`, invalid body | `400` | `VALIDATION_ERROR` |
| Bad API key | `401` | `INVALID_API_KEY` |
| Disabled tenant | `403` | `TENANT_DISABLED` |
| Rate limited | `429` | `RATE_LIMITED`, header `Retry-After: 1` |
| DB down | `503` | `SERVICE_UNAVAILABLE` |

All successful and `429` responses include `X-RateLimit-Limit` and `X-RateLimit-Remaining`.

### GET `/api/v1/events`
Query: `status` (PENDING/FAILED/DELIVERED/DLQ), `eventType`, `from`, `to` (ISO instants on `created_at`), `page`, `size`. Sorted by `createdAt` desc. Only the caller's tenant's events.
Item:
```json
{ "id":"uuid","eventType":"payment.succeeded","status":"DLQ","attemptCount":5,
  "nextRetryAt":null,"createdAt":"...","updatedAt":"..." }
```

### GET `/api/v1/events/{id}`
Item above plus `"idempotencyKey"` and `"payload"`. `404` if not found **or belongs to another tenant** (never reveal existence).

### GET `/api/v1/events/{id}/attempts`
```json
[ { "attemptNo":1,"httpStatus":500,"responseBody":"Internal Server Error","errorMessage":null,
    "latencyMs":132,"attemptedAt":"..." },
  { "attemptNo":2,"httpStatus":null,"responseBody":null,"errorMessage":"timeout","latencyMs":10001,"attemptedAt":"..." } ]
```
Ordered by `attemptedAt` asc.

### POST `/api/v1/events/{id}/replay`
Allowed only when status is `DLQ` or `FAILED`. Effect: `status=PENDING`, `attempt_count=0`, `next_retry_at=NULL`, publish to `events.incoming`.
`202` `{ "eventId":"uuid","status":"PENDING","message":"Replay queued" }` · `409 INVALID_STATE` if `DELIVERED`/`PENDING` · `404` if not found / other tenant.

### POST `/api/v1/events/replay` (bonus): bulk replay
Query: `status=DLQ` (required), optional `from`, `to`, `limit` (default 100, max 1000). `202` `{ "queued": 42 }`.

### GET `/api/v1/stats`
Caller's tenant, optional `from`/`to`:
```json
{ "total": 1200, "delivered": 1100, "pending": 20, "failed": 30, "dlq": 50,
  "successRate": 0.9167, "avgLatencyMs": 143 }
```

---

## 4. Outbound webhook (what we send to the tenant's URL)

```
POST <tenant.webhook_url>
Content-Type: application/json
User-Agent: webhook-engine/1.0
X-Event-Id: <event uuid>
X-Event-Type: payment.succeeded
X-Attempt: 2
X-Signature: t=1732860000,v1=<hex hmac>
```
Body (exact bytes signed):
```json
{ "id":"<event uuid>", "type":"payment.succeeded", "createdAt":"2026-11-29T08:30:00Z",
  "data": { "orderId":"1234", "amount":49900, "currency":"INR" } }
```
Signature: `v1 = hex( HMAC_SHA256( secret, t + "." + rawBody ) )` where `t` = Unix seconds. The signed string uses the **exact raw body bytes** sent.

Receiver verification (document in README):
1. Parse `t` and `v1` from `X-Signature`.
2. Reject if `|now - t| > 300s` (replay protection).
3. Recompute HMAC over `t + "." + rawBody` with the tenant secret.
4. Compare with `v1` using a constant-time comparison.
5. De-duplicate by `X-Event-Id`.
Success = any `2xx` within 10 s.

---

## 5. Operational endpoints
| Endpoint | Purpose |
|---|---|
| `GET /actuator/health` | liveness + dependency health |
| `GET /actuator/prometheus` | metrics scrape |
| `GET /api/v1/ping` | smoke test (setup only; delete later) |

## 6. Kafka contracts
| Topic | Key | Value | Partitions |
|---|---|---|---|
| `events.incoming` | `tenantId` | `{"eventId":"uuid","tenantId":"uuid"}` | 6 |
| `events.dlq` | `tenantId` | `{"eventId","tenantId","attemptCount","lastStatus","lastError","failedAt"}` | 3 |
