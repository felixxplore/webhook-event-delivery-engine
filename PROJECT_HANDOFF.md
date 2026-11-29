# PROJECT HANDOFF: Fault-Tolerant Webhook & Event Delivery Engine

> Single-file bundle of the core docs. Paste into any AI chat, then use Prompt A from the last section. Full project (code, compose, long guide) is in the zip.


---

# 00 · AI Context (read this FIRST)

You are helping a developer build a **Fault-Tolerant Webhook & Event Delivery Engine** (a learning project inspired by Svix). The developer may switch between different AI assistants, so this file plus the other files in `docs/` are the single source of truth. Do not rely on any prior chat history.

## 1. Read order
1. `docs/00_AI_CONTEXT.md` (this file): rules, decisions, conventions
2. `docs/05_PROGRESS.md`: **what is already done and what is the current step**
3. `docs/02_API_SPEC.md`: exact endpoints and payloads
4. `docs/03_IMPLEMENTATION_PLAN.md`: step-by-step build plan with acceptance criteria
5. `docs/04_TESTING.md`: test strategy and test cases
6. `docs/COMPLETE_GUIDE.md`: long-form background (requirements, interview notes). Reference only. **If it conflicts with files 00/02/03/04, the numbered files win** (they contain later, refined decisions, e.g. the retry lease and the single `X-Signature` header).

Then look at the actual code in `src/` before writing anything. If code and docs disagree, **tell the developer** and ask which is right.

## 2. What the system does
Tenants (API clients) send events to `POST /api/v1/events`. The system validates, rate-limits, de-duplicates, stores the event in PostgreSQL, publishes it to Kafka, and immediately returns `202 Accepted`. Background workers consume from Kafka and deliver each event to the tenant's `webhook_url` via HTTP POST with an HMAC-SHA256 signature. Failed deliveries retry with exponential backoff (10s → 1m → 5m → 30m). After 5 failed attempts the event goes to a dead-letter queue (`events.dlq` + `status=DLQ`) and can be replayed through an API.

There are **two legs**: (1) ingestion: client → us, answered quickly with 202; (2) delivery: us → client's webhook URL, done asynchronously, never blocking leg 1.

Guarantee: **at-least-once** delivery. Receivers must de-duplicate using the `X-Event-Id` header. Never claim exactly-once.

## 3. Tech stack (fixed, do not swap without asking)
| Area | Choice |
|---|---|
| Language / runtime | Java 21, Virtual Threads (`spring.threads.virtual.enabled=true`) |
| Framework | Spring Boot 3.3.5 (Maven) |
| Data access | **`JdbcTemplate` / `NamedParameterJdbcTemplate`** (no JPA/Hibernate) |
| DB | PostgreSQL 16, migrations by Flyway (`src/main/resources/db/migration`) |
| Cache / limiter | Redis 7, Lettuce via Spring Data Redis, Lua token bucket |
| Messaging | Apache Kafka (KRaft) via Spring Kafka |
| HTTP client (outbound webhooks) | `java.net.http.HttpClient` |
| Metrics | Micrometer → Prometheus → Grafana |
| Tests | JUnit 5, AssertJ, Testcontainers, WireMock, Awaitility |
| Load test | k6 |
| CI | GitHub Actions |

Base package: `com.yourname.webhook` (developer may rename once; if so, rename everywhere consistently).

## 4. Package layout
```
config/        KafkaConfig (topics, producer/consumer), RedisConfig, HttpClientConfig, WebConfig
tenant/        TenantController(admin), TenantService, TenantRepository, dto/
auth/          ApiKeyAuthFilter, ApiKeyHasher, TenantContext, AdminTokenFilter
ratelimit/     RateLimiter (interface), RedisTokenBucketLimiter, RateLimitFilter
event/         EventController, EventService, EventRepository, dto/
idempotency/   IdempotencyService
kafka/         EventProducer, EventConsumer, Topics (constants)
delivery/      DeliveryService, WebhookHttpClient, HmacSigner, BackoffPolicy, DeliveryResult
retry/         RetryScheduler (Postgres SKIP LOCKED poller)
dlq/           DlqService, ReplayService
metrics/       DeliveryMetrics
common/        ApiError, GlobalExceptionHandler, SsrfValidator, exceptions
```

## 5. Fixed design decisions (do not change silently)
| # | Decision |
|---|---|
| D1 | Idempotency is **per tenant**: `UNIQUE (tenant_id, idempotency_key)`. Duplicate key + same body → `200 OK` with the original `eventId` and header `Idempotent-Replayed: true`, no new Kafka message. Same key + different body (`event_type` or `payload` differs) → `422` `IDEMPOTENCY_MISMATCH`. |
| D2 | API keys: format `wh_live_<base64url(32 random bytes)>`. Store only `SHA-256` hex in `api_key_hash` plus a 12-char `api_key_prefix`. Plain key is returned **once**, at tenant creation. |
| D3 | Webhook secret: `whsec_<base64url(32 random bytes)>`, stored in `tenants.secret_key` (plain, documented limitation; encryption at rest is future work). |
| D4 | Admin endpoints are protected by header `X-Admin-Token` compared (constant-time) to config `webhook.admin-token`. |
| D5 | Ingestion order: auth → rate limit → validate → idempotency → INSERT (PENDING) → Kafka publish → 202. DB is the source of truth. |
| D6 | **Kafka message value is small**: JSON `{"eventId","tenantId"}` only; key = `tenantId`. The worker loads the event + tenant from Postgres. |
| D7 | If Kafka publish fails at ingestion, **still return 202**: set `next_retry_at = now()` so the retry poller re-publishes. (Transactional outbox is documented future work.) |
| D8 | Status meaning: `PENDING` = not yet successfully delivered, no failed attempt yet · `FAILED` = at least one failed attempt, will be retried · `DELIVERED` = 2xx received · `DLQ` = gave up. `failed_events` is a **view** (`status='DLQ'`). |
| D9 | Retryable outcomes: network error, timeout, HTTP `408`, `429`, `5xx`. **Non-retryable**: other `4xx` → go straight to `DLQ`. Redirects (3xx) are **not followed** and count as non-retryable. |
| D10 | Max attempts = 5 (`webhook.retry.max-attempts`). After failed attempt *n* (1..4) wait `backoff-seconds[n-1]` = 10, 60, 300, 1800 with ±15% jitter. Failure of attempt 5 → DLQ. |
| D11 | Retry poller uses `FOR UPDATE SKIP LOCKED` and a **lease**: claiming a row sets `next_retry_at = now() + 2 min` (not NULL), so a crash between claim and delivery cannot strand the event. Worker sets the final `next_retry_at` (NULL on success/DLQ). |
| D12 | Kafka consumer: manual ack, batch listener; each record handled on a virtual thread; ack the batch only after **all** records in it are finished. Global concurrency cap (semaphore, default 500) and per-tenant cap (default 20). |
| D13 | Outbound request: connect timeout 3s, request timeout 10s, `HttpClient.Redirect.NEVER`, response body truncated to 2 KB before storing. |
| D14 | Rate limit: Redis Lua token bucket, key `rl:{tenantId}`, capacity = refill rate = `tenants.rate_limit_per_sec`. Redis failure → **fail-open** (allow + log + metric). |
| D15 | SSRF: webhook URLs must be `https` and must not resolve to loopback, private, link-local or multicast addresses. A dev flag `webhook.allow-insecure-urls=true` (default **false**, enabled in `application-dev.yml` and tests) permits `http://localhost`. |
| D16 | Standard error body (see `02_API_SPEC.md` §1). No stack traces in responses. |
| D17 | Pagination: `page` (0-based) and `size` (default 20, max 100). Responses include `totalElements`. |

## 6. Coding conventions
- Constructor injection only. No field `@Autowired`.
- Java records for DTOs. Bean Validation annotations on request DTOs.
- SQL lives in repository classes, uses named parameters, **never** string concatenation of user input.
- Never edit an applied Flyway migration. Add `V2__...sql`, `V3__...sql`.
- Never log API keys, secrets, or full payloads. Log `eventId`, `tenantId`, `attempt`.
- Config via `application.yml` / env vars. No hard-coded URLs or secrets.
- Every feature ships with tests (see `04_TESTING.md`). A feature is not done without them.
- Small commits, message style `feat(scope): ...`, `fix(scope): ...`, `test(scope): ...`.

## 7. How to run locally
```bash
docker compose up -d           # postgres, redis, kafka, kafka-ui, prometheus, grafana
mvn spring-boot:run            # app on :8080 (add -Dspring-boot.run.profiles=dev for dev flags)
bash scripts/verify.sh         # environment smoke check
mvn verify                     # unit + integration tests (Docker required)
```
Ports: app 8080 · Postgres 5432 (`webhook`/`webhook`) · Redis 6379 · Kafka 9092 · Kafka UI 8081 · Prometheus 9090 · Grafana 3000 (`admin`/`admin`).

## 8. Rules for the AI assistant
1. Read `05_PROGRESS.md` first and work on **only the current step** unless told otherwise.
2. Before writing code, inspect the existing files you will touch. Match their style.
3. Give complete files (or precise diffs) the developer can paste. State the file path for every file.
4. Do not invent libraries, APIs or config keys. If unsure whether something exists in Spring Boot 3.3 / Spring Kafka 3.2 / Testcontainers 1.20, say so and suggest how to verify.
5. After producing code, give: (a) the command to run it, (b) the expected output, (c) the tests that prove it works.
6. Never say tests pass unless you actually ran them. If you cannot run code, say "not executed".
7. Explain **why** for each non-obvious design choice in 1-2 lines. The developer must be able to defend it in an interview.
8. When the step is finished, output an updated `05_PROGRESS.md` section for the developer to save.
9. Do not add features outside the plan without asking. Do not rewrite working code for style.
10. Keep security defaults: hashed API keys, constant-time comparisons, SSRF validation, no secrets in logs.


---

# 05 · Progress Tracker (update after EVERY work session)

> Any AI: read this before touching code. Developer: paste the updated block back here at the end of each session.

## Snapshot
| Field | Value |
|---|---|
| Last updated | 2026-11-29 |
| Current step | **Verify scaffold on laptop, then WEEK 1 · 1.1 Common plumbing** |
| Last AI used | Claude (initial scaffold + docs) |
| Build status | **NOT yet compiled by anyone.** The scaffold was generated in a sandbox without access to Maven Central. First action on the laptop: `mvn verify`. Fix any POM/compile issue before feature work. |
| Tests passing | `PingControllerTest` only (not yet run) |
| Known issues | none recorded yet |

## Checklist

### Week 0: Setup
- [x] Project scaffold: `pom.xml`, `docker-compose.yml`, `application.yml`, Flyway `V1__init.sql`, `token_bucket.lua` (draft), CI workflow, `SETUP.md`, `scripts/verify.sh`
- [ ] Laptop: JDK 21 + Maven + Docker installed
- [ ] `docker compose up -d` all healthy
- [ ] `mvn verify` green
- [ ] `mvn spring-boot:run` + `bash scripts/verify.sh` all PASS
- [ ] `git init` + first commit; GitHub repo created

### Week 1: Foundation
- [ ] 1.1 Error model + `GlobalExceptionHandler`
- [ ] 1.2 `CredentialGenerator`, `ApiKeyHasher` (+ U-09, U-10)
- [ ] 1.3 `SsrfValidator` (+ U-06..U-08)
- [ ] 1.4 Admin tenant CRUD + `AdminTokenFilter` (+ W1-01..03)
- [ ] 1.5 `ApiKeyAuthFilter` + tenant cache (+ W1-04)
- [ ] 1.6 Basic `POST /events` (+ W1-05..07)
- [ ] Testcontainers base class created (`IntegrationTestBase`)

### Week 2: Protection
- [ ] 2.1 Redis token bucket + filter (+ W2-01..04)
- [ ] 2.2 Idempotency (+ W2-05..09)

### Week 3: Kafka + delivery
- [ ] 3.1 Topics + producer
- [ ] 3.2 `HmacSigner`, `WebhookHttpClient`, `BackoffPolicy`, classification (+ U-01..U-05, U-11)
- [ ] 3.3 Consumer + `DeliveryService` + concurrency limits (+ W3-01..03, W3-05..07)
- [ ] 3.4 Ingestion → Kafka with fallback (+ W3-04)
- [ ] 3.5 Sample receiver app

### Week 4: Reliability
- [ ] 4.1 `RetryScheduler` with lease (+ W4-01, W4-09, W4-10)
- [ ] 4.2 DLQ + replay API (+ W4-02..08)
- [ ] 4.3 Query/stats endpoints (+ Q-01..03)
- [ ] Concurrency / restart tests (W4-11, W4-12)

### Week 5: Tests + CI
- [ ] All tests in `04_TESTING.md` implemented
- [ ] Surefire + Failsafe configured; `mvn verify` green locally
- [ ] GitHub Actions green; badge in README

### Week 6: Proof & polish
- [ ] Metrics added; visible in `/actuator/prometheus`
- [ ] Grafana dashboard provisioned (JSON committed) + screenshots
- [ ] k6 script + load-test report (`docs/load-test-report.md`) with real numbers
- [ ] Chaos runbook C1..C7 executed; results noted
- [ ] README final (diagram, decisions, results)
- [ ] (Optional) Admin UI
- [ ] LinkedIn/Twitter post (use real numbers; say "inspired by Svix, built for learning")

## Session log (append newest at the top)
```
### YYYY-MM-DD · <AI used> · step <x.y>
Done:       ...
Files changed: ...
Tests added / result: ...
Decisions made (also add to docs/decisions.md): ...
Open problems / next: ...
```

### 2026-11-29 · Claude · Week 0
Done: scaffold + full planning docs (this folder).
Files changed: everything (initial).
Tests: not run (no Maven access in sandbox).
Decisions: D1-D17 in `00_AI_CONTEXT.md`.
Next: verify on laptop (`SETUP.md`), then Week 1 step 1.1.

## Deviations from the original spec
- `idempotency_key` uniqueness is `(tenant_id, idempotency_key)` instead of global.
- `failed_events` is a view over `events`, not a separate table.
- Retry poller uses a lease (`next_retry_at = now()+2min`) instead of NULLing the column.


---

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


---

# 03 · Implementation Plan (step by step)

Work in order. Each step has **Goal → Files → Details → Done when → Tests**. Do not start a step before the previous one's "Done when" holds. Tick boxes in `05_PROGRESS.md`.

Extra dependencies to add to `pom.xml` when first needed:
```xml
<dependency><groupId>com.github.ben-manes.caffeine</groupId><artifactId>caffeine</artifactId></dependency>  <!-- tenant cache; version managed by Boot -->
<dependency><groupId>org.wiremock</groupId><artifactId>wiremock-standalone</artifactId><version>3.9.1</version><scope>test</scope></dependency>
```
(Awaitility ships with `spring-boot-starter-test`.) Also add `spring-boot-starter-cache` only if you use `@Cacheable`; a plain Caffeine `Cache` object is simpler.

---

## STEP 0: Environment (done by scaffold)
`docker compose up -d` → `mvn spring-boot:run` → `bash scripts/verify.sh` all PASS. See `SETUP.md`.

---

## WEEK 1 · Foundation: tenants, auth, basic ingestion

### 1.1 Common plumbing
**Files:** `common/ApiError.java` (record), `common/GlobalExceptionHandler.java` (`@RestControllerAdvice`), exceptions (`NotFoundException`, `InvalidStateException`, `IdempotencyMismatchException`, `RateLimitedException`, `UnauthorizedException`).
**Details:** map exceptions to the error body in `02_API_SPEC.md` §1. Map `MethodArgumentNotValidException`, `ConstraintViolationException`, `HttpMessageNotReadableException` → `400 VALIDATION_ERROR`. Catch-all → `500 INTERNAL_ERROR` (log stack trace, never return it).
**Done when:** invalid JSON to any endpoint returns the standard error body.

### 1.2 Key generation & hashing
**Files:** `auth/ApiKeyHasher.java`, `tenant/CredentialGenerator.java`.
```java
// CredentialGenerator
String newApiKey()  { return "wh_live_" + b64url(randomBytes(32)); }
String newSecret()  { return "whsec_"   + b64url(randomBytes(32)); }
// ApiKeyHasher
static String sha256Hex(String s) {
    MessageDigest md = MessageDigest.getInstance("SHA-256");
    return HexFormat.of().formatHex(md.digest(s.getBytes(StandardCharsets.UTF_8)));
}
```
Use `SecureRandom` (a single static instance), `Base64.getUrlEncoder().withoutPadding()`.
**Why SHA-256 and not bcrypt:** API keys are high-entropy random strings, so a fast hash is safe and lets us look up by hash in O(1). (bcrypt is for low-entropy passwords.)

### 1.3 SSRF validator
**File:** `common/SsrfValidator.java` with `void validate(String url)` throwing `ValidationException`.
Rules (D15): parse with `URI`; scheme must be `https` (or `http` only when `webhook.allow-insecure-urls=true`); host non-empty; resolve with `InetAddress.getAllByName(host)` and reject if **any** address `isLoopbackAddress() || isSiteLocalAddress() || isLinkLocalAddress() || isAnyLocalAddress() || isMulticastAddress()`; reject credentials in URL (`userInfo != null`); reject port numbers outside 1-65535.
Note: also **re-validate at delivery time** (DNS can change). Unit-test with `http://169.254.169.254/`, `https://localhost`, `https://10.0.0.5`, `https://[::1]`, `ftp://x`, `https://example.com` (ok).

### 1.4 Tenant CRUD (admin)
**Files:** `tenant/Tenant.java` (record), `tenant/TenantRepository.java` (JdbcTemplate), `tenant/TenantService.java`, `tenant/AdminTenantController.java`, `auth/AdminTokenFilter.java`, dto records.
**Details:** implement endpoints from `02_API_SPEC.md` §2. `AdminTokenFilter` guards `/api/v1/admin/**` with `MessageDigest.isEqual` on the token bytes. Store `api_key_prefix = apiKey.substring(0,12)`.
**Done when:** creating a tenant returns the key once; the DB row has only the hash.

### 1.5 API-key authentication filter
**Files:** `auth/ApiKeyAuthFilter.java` (`OncePerRequestFilter`), `auth/TenantContext.java` (request attribute holder; do NOT use a `ThreadLocal` that outlives the request), `auth/TenantCache.java` (Caffeine, TTL 5 min, max 10k).
**Flow:** read `X-API-Key` → missing → 401 → `sha256Hex` → cache lookup by hash → miss → `TenantRepository.findByApiKeyHash` → none → 401 `INVALID_API_KEY` → `!active` → 403 → store `Tenant` as request attribute. Apply to `/api/v1/events/**` and `/api/v1/stats`. Evict cache entry on tenant PATCH/rotate.
Filters must write the standard error JSON themselves (exceptions thrown in filters bypass `@RestControllerAdvice`).

### 1.6 Basic `POST /events` (no Kafka yet)
**Files:** `event/EventController.java`, `EventService.java`, `EventRepository.java`, dto `CreateEventRequest`, `CreateEventResponse`.
**Details:** validate → serialize `payload` to string (`ObjectMapper`) → size check → `INSERT ... payload ?::jsonb` → return `202 {eventId,status}`. (Idempotency arrives in Week 2; for now rely on DB unique and map `DuplicateKeyException` to 200 with the existing event.)
**Done when / Tests:** see `04_TESTING.md` rows W1-*.

---

## WEEK 2 · Protection: rate limiting + idempotency

### 2.1 Redis token bucket
**Files:** `ratelimit/RateLimiter.java`, `RateLimitResult(boolean allowed, long remaining, long limit)`, `RedisTokenBucketLimiter.java`, `RateLimitFilter.java`, `config/RedisConfig.java`.
Load the script once (it is already at `src/main/resources/scripts/token_bucket.lua`):
```java
DefaultRedisScript<List> script = new DefaultRedisScript<>();
script.setLocation(new ClassPathResource("scripts/token_bucket.lua"));
script.setResultType(List.class);

List<Long> r = redis.execute(script, List.of("rl:" + tenantId),
        String.valueOf(rate), String.valueOf(rate), String.valueOf(nowMillis), "1");
boolean allowed = r.get(0) == 1L;  long remaining = r.get(1);
```
(Spring serializes ARGV via the template's value serializer; with `StringRedisTemplate` all args are strings, which the Lua `tonumber` handles.)
**Behavior:** when not allowed → `429`, header `Retry-After: 1`. Always set `X-RateLimit-Limit`/`-Remaining`. Redis exception → **fail-open** (D14) + increment `rate_limiter_errors_total`.
Runs **after** auth (needs the tenant) and **before** body parsing/DB work.
**Done when:** with limit 10 and 50 parallel requests, ≈10 get 202 and the rest 429; after 1 s tokens refill.

### 2.2 Idempotency
**Files:** `idempotency/IdempotencyService.java`.
**Flow in `EventService.ingest`:**
1. Redis fast path: `SET idem:{tenantId}:{key} <eventId> NX EX 86400`. If it returns false → read existing value → load event → compare content (D1) → return 200 replay or throw 422.
2. If Redis says "new": INSERT. On `DuplicateKeyException` (race or Redis flushed) → load existing by `(tenant_id, idempotency_key)` → same compare logic.
3. If INSERT fails for any other reason after the Redis key was set, **delete the Redis key** so the client can retry.
Generate `eventId` (UUID) in Java before the Redis SET so both stores agree.
Redis down → skip step 1 and rely on the DB constraint.
**Done when:** 10 concurrent requests with the same key produce exactly 1 row and 1 Kafka message (after Week 3).

---

## WEEK 3 · Kafka + delivery

### 3.1 Topics & producer
**Files:** `config/KafkaConfig.java` (`NewTopic` beans for `events.incoming` (6 partitions) and `events.dlq` (3)), `kafka/Topics.java`, `kafka/EventProducer.java`.
`application.yml` additions:
```yaml
spring:
  kafka:
    producer:
      acks: all
      compression-type: lz4
      batch-size: 32768
      properties:
        enable.idempotence: true
        linger.ms: 5
        delivery.timeout.ms: 10000
        max.block.ms: 3000
    consumer:
      group-id: webhook-workers
      enable-auto-commit: false
      auto-offset-reset: earliest
      max-poll-records: 100
      properties:
        max.poll.interval.ms: 300000
    listener:
      type: batch
      ack-mode: manual
      concurrency: 3
```
`EventProducer.publish(UUID eventId, UUID tenantId)` returns `CompletableFuture<SendResult>`; the ingestion path waits for it **with a short timeout (≤3 s)** so a Kafka outage cannot hang requests; on failure follow D7.

### 3.2 Delivery building blocks
**Files:** `delivery/HmacSigner.java`, `delivery/WebhookHttpClient.java`, `delivery/DeliveryResult.java`, `delivery/BackoffPolicy.java`.
```java
// HmacSigner
String sign(String secret, long ts, String body) {
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(secret.getBytes(UTF_8), "HmacSHA256"));
    return HexFormat.of().formatHex(mac.doFinal((ts + "." + body).getBytes(UTF_8)));
}
// header value: "t=" + ts + ",v1=" + sig

// HttpClient bean
HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
        .followRedirects(HttpClient.Redirect.NEVER)
        .executor(Executors.newVirtualThreadPerTaskExecutor()).build();
// request: .timeout(Duration.ofSeconds(10)).header(...).POST(BodyPublishers.ofString(body))
```
`DeliveryResult(boolean success, boolean retryable, Integer httpStatus, String responseBodySnippet, String error, long latencyMs)`.
Classification (D9): 2xx → success; `408/429/5xx` → retryable; other 4xx and 3xx → non-retryable; `HttpTimeoutException`, `IOException` (connect/reset) → retryable with `httpStatus=null`.
```java
// BackoffPolicy
Duration delayAfterFailure(int failedAttemptNo) {      // 1..4
    long base = backoffSeconds.get(failedAttemptNo - 1);
    double jitter = 1 + ThreadLocalRandom.current().nextDouble(-0.15, 0.15);
    return Duration.ofMillis((long) (base * 1000 * jitter));
}
boolean exhausted(int attemptsDone) { return attemptsDone >= maxAttempts; }
```
Make the clock and jitter injectable for deterministic tests.

### 3.3 Consumer & delivery service
**Files:** `kafka/EventConsumer.java`, `delivery/DeliveryService.java`, `delivery/ConcurrencyLimiter.java`.
```java
@KafkaListener(topics = Topics.INCOMING)
void onBatch(List<ConsumerRecord<String,String>> records, Acknowledgment ack) {
    List<Future<?>> fs = records.stream()
        .map(r -> executor.submit(() -> deliveryService.process(parse(r)))).toList();
    for (Future<?> f : fs) f.get();   // process() must catch its own errors; never throws for normal failures
    ack.acknowledge();
}
```
`executor = Executors.newVirtualThreadPerTaskExecutor()`.
**`DeliveryService.process(eventId)`:**
1. Load event; if missing or status in (`DELIVERED`,`DLQ`) → return (idempotent consumer).
2. Load tenant (cache); if inactive → leave event untouched, log.
3. Acquire global + per-tenant permits (`Semaphore`); release in `finally`.
4. Re-validate URL (SSRF). Build body (§4 of API spec), `ts=now`, sign.
5. Call `WebhookHttpClient`, measure latency.
6. **One transaction:** insert `delivery_attempts` row (`attempt_no = attempt_count+1`, response truncated to 2 KB) and update the event: `attempt_count+1`, then
   - success → `status=DELIVERED`, `next_retry_at=NULL`
   - retryable and not exhausted → `status=FAILED`, `next_retry_at = now()+backoff`
   - non-retryable or exhausted → `status=DLQ`, `next_retry_at=NULL`
7. After commit: on DLQ publish to `events.dlq` (`DlqService`). Record metrics.
Unexpected exceptions (DB error etc.) → log and rethrow only if you want the batch retried; prefer letting the retry poller recover the event (lease expires).

### 3.4 Wire ingestion → Kafka
After the INSERT commits, `EventProducer.publish(...)`; on failure `UPDATE events SET next_retry_at = now()`.

### 3.5 Sample receiver
Folder `sample-receiver/` (small Spring Boot or Node app, port 9000): `POST /hooks` verifies signature (§4 of spec), logs the event, and responds according to env `MODE`: `ok` (200), `fail` (500), `flaky` (50% 500), `slow` (sleep 15 s), `bad` (400). Also `GET /received` returns the list of received event ids (to assert no loss / measure duplicates).

**Done when (Week 3):** ingest an event → receiver logs a verified signed request → event `DELIVERED` with 1 attempt row.

---

## WEEK 4 · Reliability: retry, DLQ, replay

### 4.1 Retry scheduler
**Files:** `retry/RetryScheduler.java`, `retry/RetryRepository.java`.
`@Scheduled(fixedDelayString = "${webhook.retry.poll-interval-ms:1000}")` (add `@EnableScheduling`). Per tick, in a transaction:
```sql
WITH due AS (
  SELECT id FROM events
  WHERE status IN ('PENDING','FAILED') AND next_retry_at <= now()
  ORDER BY next_retry_at
  LIMIT :batch
  FOR UPDATE SKIP LOCKED)
UPDATE events e SET next_retry_at = now() + interval '2 minutes', updated_at = now()
FROM due WHERE e.id = due.id
RETURNING e.id, e.tenant_id;
```
After the transaction commits, publish each returned `(id, tenant_id)` to `events.incoming`. Config `webhook.retry.lease-seconds: 120`, `batch-size: 500`.
Every `FAILED` event is thus re-queued by Kafka when its backoff expires, and the lease makes the loop crash-safe (D11).

### 4.2 DLQ & replay
**Files:** `dlq/DlqService.java` (publish to `events.dlq`, metric), `dlq/ReplayService.java`, replay endpoints on `EventController`.
Replay rules in `02_API_SPEC.md`. Do it in one statement: `UPDATE events SET status='PENDING', attempt_count=0, next_retry_at=NULL, updated_at=now() WHERE id=? AND tenant_id=? AND status IN ('DLQ','FAILED')`; 0 rows → check existence to return 404 vs 409. Then publish; on publish failure set `next_retry_at=now()` (poller will pick it up).

### 4.3 Query endpoints
`GET /events`, `GET /events/{id}`, `GET /events/{id}/attempts`, `GET /stats` (see spec). All queries scope by `tenant_id` from `TenantContext`.

**Done when (Week 4):** receiver in `fail` mode → event shows attempts at ≈0s, 10s, 70s, 370s, 2170s → `DLQ` (use `backoff-seconds: [1,2,3,4]` locally) → switch receiver to `ok` → `POST /replay` → `DELIVERED`.

---

## WEEK 5 · Tests + CI
Implement everything in `04_TESTING.md`. Add `application-test.yml` with short backoffs (`[1,1,1,1]`), `poll-interval-ms: 200`, `allow-insecure-urls: true`. Make `mvn verify` green locally and in GitHub Actions (`.github/workflows/ci.yml` already exists). Add a build badge to README.

---

## WEEK 6 · Proof & polish

### 6.1 Metrics (Micrometer, `metrics/DeliveryMetrics.java`)
| Metric | Type | Tags |
|---|---|---|
| `events_ingested_total` | Counter | none (avoid per-tenant cardinality) |
| `events_rate_limited_total` | Counter | none |
| `events_duplicate_total` | Counter | none |
| `delivery_attempts_total` | Counter | `result=success\|retry\|dlq` |
| `delivery_latency_seconds` | Timer, `publishPercentileHistogram()` | none |
| `dlq_events_total` | Counter | none |
| `retry_scheduler_claimed_total` | Counter | none |
| `rate_limiter_errors_total` | Counter | none |
Kafka consumer lag: Spring Kafka exposes `kafka_consumer_fetch_manager_records_lag_max` via Micrometer when a `MeterBinder`/listener metrics are enabled (verify the exact metric name in `/actuator/prometheus` on your version).
p99 query: `histogram_quantile(0.99, sum(rate(delivery_latency_seconds_bucket[1m])) by (le))`. Success rate: `sum(rate(delivery_attempts_total{result="success"}[1m])) / sum(rate(delivery_attempts_total[1m]))`.

### 6.2 Grafana
Create the dashboard in the UI, export JSON to `infra/grafana/provisioning/dashboards/webhook.json`, and add `infra/grafana/provisioning/dashboards/dashboards.yml`:
```yaml
apiVersion: 1
providers:
  - name: default
    folder: ''
    type: file
    options: { path: /etc/grafana/provisioning/dashboards }
```
Panels: ingest RPS, 429 rate, success rate %, p50/p95/p99 delivery latency, consumer lag, retries/min, DLQ total, JVM threads, Hikari pool usage.

### 6.3 k6 load test
File `load-test/k6/ingest.js` (see `COMPLETE_GUIDE.md` §12). Create **10+ tenants** (each with a high `rateLimitPerSec`) so the limiter does not cap the test; pass API keys via env `API_KEYS=k1,k2,...` and pick one per iteration. Point all tenants' `webhookUrl` at the sample receiver in `ok` mode. Record: achieved RPS, p50/p95/p99, error rate, CPU/RAM of the machine, JVM flags. Save the k6 summary to `docs/load-test-report.md` with before/after tuning rows.
Tuning checklist when RPS is low: Hikari pool size, tenant cache hit rate, Kafka `linger.ms`/`batch-size`, producer wait timeout, JSON serialization, Tomcat/virtual threads on, Redis round-trips (one Lua call per request), JVM heap/GC, run k6 on a separate machine/CPU limit.

### 6.4 Chaos / failure demos (include screenshots or a short GIF in README)
Kill the app during delivery → restart → no event lost. Stop receiver → retries → DLQ → replay. Stop Redis → ingestion continues (fail-open). Stop Kafka → ingestion still returns 202 and events catch up afterwards.

### 6.5 README (final)
One-line pitch · architecture diagram (Mermaid from `COMPLETE_GUIDE.md` §5) · features · tech stack · quick start · curl examples · **design decisions & trade-offs** (from `docs/decisions.md`) · failure scenarios handled · load-test results + Grafana screenshots · limitations/future work (outbox, secret encryption, circuit breaker, multi-region, per-event-type subscriptions).

### 6.6 Optional admin UI (React + Vite + TS)
Pages: Login (API key), Dashboard (`/stats`), Events list (filters), Event detail (attempts timeline + Replay button), DLQ list (bulk replay). Needs CORS config for the dev origin.


---

# 04 · Testing Strategy & Test Cases

Rule: a feature is **not done** until its tests exist and pass. Never claim a test passes without running it (`mvn verify`).

## 1. Test pyramid
| Layer | Tools | Needs Docker | Where |
|---|---|---|---|
| Unit | JUnit 5, AssertJ, Mockito | no | `src/test/java/.../*Test.java` |
| Integration | `@SpringBootTest` + Testcontainers (Postgres, Kafka, Redis) + WireMock | yes | `src/test/java/.../*IT.java` |
| Manual API | curl / Postman / `scripts/` | compose | below |
| Load | k6 | compose | `load-test/k6` |
| Chaos | manual runbook | compose | §6 |

Naming: unit tests end in `Test` (Surefire), integration tests end in `IT` (run by Failsafe, see §2.3).

## 2. Setup

### 2.1 Dependencies
`spring-boot-starter-test`, `spring-boot-testcontainers`, `testcontainers:junit-jupiter|postgresql|kafka` are already in `pom.xml`. Add WireMock:
```xml
<dependency><groupId>org.wiremock</groupId><artifactId>wiremock-standalone</artifactId><version>3.9.1</version><scope>test</scope></dependency>
```

### 2.2 Shared base class
```java
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@Testcontainers
abstract class IntegrationTestBase {

    @Container @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container @ServiceConnection
    static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    static final GenericContainer<?> REDIS =
        new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry r) {
        r.add("spring.data.redis.host", REDIS::getHost);
        r.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @RegisterExtension
    static WireMockExtension receiver = WireMockExtension.newInstance()
        .options(wireMockConfig().dynamicPort()).build();
    // helper: createTenant(webhookUrl = receiver.baseUrl() + "/hook") returns {id, apiKey, secret}
    // helper: ingest(apiKey, idemKey, body) using TestRestTemplate / RestClient
}
```
Static containers are shared across all subclasses (started once, big speed-up). Clean tables between tests (`TRUNCATE events, delivery_attempts, tenants CASCADE` + `FLUSHALL` on Redis) in `@BeforeEach`.

`src/test/resources/application-test.yml`:
```yaml
webhook:
  allow-insecure-urls: true          # WireMock is http://localhost
  admin-token: test-admin
  retry:
    backoff-seconds: [1, 1, 1, 1]
    poll-interval-ms: 200
    lease-seconds: 5
```
Use **Awaitility** for async assertions, never `Thread.sleep`:
```java
await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
    assertThat(statusOf(eventId)).isEqualTo("DELIVERED"));
```

### 2.3 Surefire + Failsafe (so `mvn verify` runs both)
Add to `<build><plugins>` in `pom.xml`:
```xml
<plugin><artifactId>maven-surefire-plugin</artifactId></plugin>
<plugin>
  <artifactId>maven-failsafe-plugin</artifactId>
  <executions><execution><goals><goal>integration-test</goal><goal>verify</goal></goals></execution></executions>
</plugin>
```
Quick runs: `mvn test` (unit only) · `mvn verify` (unit + IT) · `mvn -Dit.test=DeliveryIT verify` (one IT).

---

## 3. Unit test cases
| ID | Class | Case | Expected |
|---|---|---|---|
| U-01 | `HmacSigner` | known vector: secret `key`, ts `1`, body `{}` | equals value computed independently (e.g. with `openssl dgst -sha256 -hmac key`) |
| U-02 | `HmacSigner` | different body / secret / ts | different signature |
| U-03 | `BackoffPolicy` | attempts 1..4 with jitter disabled | 10s, 60s, 300s, 1800s |
| U-04 | `BackoffPolicy` | jitter enabled, 1000 samples | all within ±15% of base |
| U-05 | `BackoffPolicy` | `exhausted(5)` / `exhausted(4)` | true / false |
| U-06 | `SsrfValidator` | `https://example.com` | ok |
| U-07 | `SsrfValidator` | `http://x`, `ftp://x`, `https://localhost`, `https://127.0.0.1`, `https://10.0.0.5`, `https://192.168.1.1`, `https://169.254.169.254`, `https://[::1]`, `https://user:pw@example.com` | all rejected |
| U-08 | `SsrfValidator` | `http://localhost:9000` with `allow-insecure-urls=true` | ok |
| U-09 | `ApiKeyHasher` | same input twice; different inputs | stable hash; differs; 64 hex chars |
| U-10 | `CredentialGenerator` | 1000 keys | unique; prefix `wh_live_`; length ≥ 40 |
| U-11 | `DeliveryResult` classification | 200, 204 / 408, 429, 500, 503 / 400, 401, 404, 410, 301 / timeout / connection reset | success / retryable / non-retryable / retryable / retryable |
| U-12 | `GlobalExceptionHandler` | each exception type | correct status + `code` |
| U-13 | Event content comparison (idempotency) | same type + same JSON with different key order | treated as equal (compare parsed JSON, not strings) |

## 4. Integration test cases (Testcontainers)
| ID | Scenario | Steps | Expected |
|---|---|---|---|
| **Week 1** | | | |
| W1-01 | Create tenant | `POST /admin/tenants` with admin token | 201; response has `apiKey`; DB `api_key_hash` ≠ `apiKey` |
| W1-02 | Admin auth | no / wrong token | 401 `INVALID_ADMIN_TOKEN` |
| W1-03 | Bad webhook URL | `http://169.254.169.254/x` | 400 `VALIDATION_ERROR` |
| W1-04 | Event auth | no key / bad key / disabled tenant | 401 / 401 / 403 |
| W1-05 | Ingest valid | valid body + key | 202; row `PENDING`, payload stored as JSONB |
| W1-06 | Validation | missing `eventType`, blank `Idempotency-Key`, payload > 256 KB, payload not an object | 400 each |
| W1-07 | Tenant isolation read | tenant B calls `GET /events/{A's id}` | 404 |
| **Week 2** | | | |
| W2-01 | Rate limit burst | tenant limit 10; 50 parallel requests | between 10 and ~15 succeed, rest 429 with `Retry-After`; never > capacity + refill during window |
| W2-02 | Refill | exhaust, wait 1.1 s, send | 202 |
| W2-03 | Limits are per tenant | A exhausted; B sends | B gets 202 |
| W2-04 | Redis down (stop container) | send event | 202 (fail-open); metric incremented |
| W2-05 | Idempotent replay | same key + same body twice | 202 then 200 + `Idempotent-Replayed`; same `eventId`; 1 DB row |
| W2-06 | Idempotency mismatch | same key, different payload | 422 |
| W2-07 | Idempotency race | 20 threads, same key | exactly 1 row; all responses carry same `eventId` |
| W2-08 | Idempotency scoped per tenant | A and B use the same key | both 202; 2 rows |
| W2-09 | Redis flushed mid-way | send, `FLUSHALL`, send again | second is 200 (DB constraint catches it) |
| **Week 3** | | | |
| W3-01 | Happy delivery | WireMock `/hook` → 200; ingest | event `DELIVERED`; 1 attempt (status 200); WireMock got 1 request |
| W3-02 | Signature valid | capture request in WireMock | headers `X-Event-Id`, `X-Event-Type`, `X-Attempt=1`, `X-Signature`; recomputed HMAC over `t + "." + body` equals `v1` |
| W3-03 | Body shape | inspect body | has `id`, `type`, `createdAt`, `data` equal to submitted payload |
| W3-04 | Kafka down at ingest | pause Kafka; ingest | 202; later (unpause) event gets delivered via poller |
| W3-05 | Redirect not followed | receiver returns 302 | attempt recorded with 302; event → `DLQ` (non-retryable) |
| W3-06 | Large response truncated | receiver returns 10 KB body | stored `response_body` ≤ 2 KB |
| W3-07 | Duplicate Kafka message | publish same eventId twice | after `DELIVERED`, second is skipped (1 WireMock request) |
| **Week 4** | | | |
| W4-01 | Retry then success | receiver 500, 500, then 200 | `DELIVERED`; 3 attempts (500, 500, 200); `attempt_count=3` |
| W4-02 | Exhaust → DLQ | receiver always 500 | 5 attempts; status `DLQ`; message on `events.dlq`; `next_retry_at` NULL |
| W4-03 | Non-retryable | receiver 400 | 1 attempt; `DLQ` immediately |
| W4-04 | Timeout | WireMock fixed delay 12 s | attempt has `http_status` NULL, error `timeout`, latency ≈ 10 s; retried |
| W4-05 | 429 retried | receiver 429 then 200 | `DELIVERED` |
| W4-06 | Replay | DLQ event; receiver now 200; `POST /replay` | 202; later `DELIVERED`; `attempt_count` reset then 1 |
| W4-07 | Replay invalid state | replay a `DELIVERED` event | 409 |
| W4-08 | Replay other tenant | B replays A's event | 404 |
| W4-09 | Backoff timing (use real values in a single slow test, tagged `@Tag("slow")`) | receiver always 500 with `[2,4]` | gaps between attempts ≈ configured ±jitter |
| W4-10 | Poller lease / crash safety | set event `FAILED`, `next_retry_at` past; kill nothing but run two scheduler instances in parallel | event published once per lease window (no duplicate storm); `SKIP LOCKED` works |
| W4-11 | Consumer restart | stop app context mid-batch, restart | event delivered (at-least-once), none lost |
| W4-12 | Per-tenant concurrency cap | tenant with slow receiver (2 s) and 100 events; cap 5 | WireMock never sees > 5 concurrent requests; other tenant unaffected |
| **Query API** | | | |
| Q-01 | List filter + pagination | 25 events mixed statuses | `status=DLQ&size=10` returns only DLQ, `totalElements` correct |
| Q-02 | Attempts timeline | event with 3 attempts | ordered, correct fields |
| Q-03 | Stats | known mix | counts and `successRate` correct |

## 5. Manual API smoke test (curl)
```bash
# 0. start infra + app (profile dev), sample receiver on :9000
ADMIN=dev-admin-token-change-me
# 1. create tenant
curl -s -X POST localhost:8080/api/v1/admin/tenants -H "X-Admin-Token: $ADMIN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"Acme","webhookUrl":"http://localhost:9000/hooks","rateLimitPerSec":100}'
# copy apiKey -> KEY
# 2. ingest
curl -i -X POST localhost:8080/api/v1/events -H "X-API-Key: $KEY" -H 'Idempotency-Key: order-1' \
  -H 'Content-Type: application/json' \
  -d '{"eventType":"payment.succeeded","payload":{"orderId":"1","amount":100}}'     # 202
# 3. same again -> 200 + Idempotent-Replayed: true
# 4. status / attempts
curl -s localhost:8080/api/v1/events -H "X-API-Key: $KEY"
curl -s localhost:8080/api/v1/events/<id>/attempts -H "X-API-Key: $KEY"
# 5. wrong key -> 401
curl -i -X POST localhost:8080/api/v1/events -H 'X-API-Key: nope'
# 6. rate limit: fire 300 quickly and count codes
seq 300 | xargs -P 50 -I{} curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:8080/api/v1/events \
  -H "X-API-Key: $KEY" -H "Idempotency-Key: k-{}" -H 'Content-Type: application/json' \
  -d '{"eventType":"t","payload":{}}' | sort | uniq -c
```
Inspect state: `docker exec -it webhook-postgres psql -U webhook -d webhook -c "select id,status,attempt_count,next_retry_at from events order by created_at desc limit 10;"` and Kafka UI at http://localhost:8081.

## 6. Chaos / failure runbook (do these before the final demo)
| # | Action | Expected |
|---|---|---|
| C1 | Receiver `MODE=fail`; send 20 events | all end in DLQ after 5 attempts (use short backoff) |
| C2 | Then `MODE=ok`; bulk replay DLQ | all become DELIVERED |
| C3 | `kill -9` the app while 500 events are in flight; restart | after restart all 500 reach DELIVERED; receiver `GET /received` shows each id ≥ 1 time (duplicates allowed, **no losses**) |
| C4 | `docker stop webhook-redis`; send events | 202 continues (fail-open); restart Redis → limiter resumes |
| C5 | `docker stop webhook-kafka`; send 100 events; start Kafka | all 202 during outage; all delivered after recovery |
| C6 | Receiver `MODE=slow` for tenant A, normal for B; flood A | B's latency unaffected (bulkhead) |
| C7 | `docker stop webhook-postgres` | ingestion returns 503 (not 500 with stack trace); recovers after restart |

## 7. Load test (k6)
See `03_IMPLEMENTATION_PLAN.md` §6.3. Run: `k6 run -e API_KEYS=k1,k2,... load-test/k6/ingest.js`. Pass criteria for the headline claim: sustained ≥ 3,000 RPS for ≥ 3 minutes, error rate < 1%, p99 ingest < 200 ms, consumer lag returns to ~0 after load stops. Report whatever number you really get; the explanation of bottlenecks matters more than the number.

## 8. Definition of Done (per step)
- [ ] Code compiles, `mvn verify` green
- [ ] New unit + integration tests added for the step (see tables)
- [ ] Manual smoke test from §5 for the step passes
- [ ] No secrets/payloads in logs
- [ ] `docs/decisions.md` updated if a design choice was made
- [ ] `docs/05_PROGRESS.md` updated


---

# 06 · Prompt Templates (copy-paste into ANY AI)

How to use: start a new chat with **Prompt A**, attach/paste the files it names, then use **Prompt B** for each task. After the AI answers, save its code, run the tests yourself, then update `05_PROGRESS.md`.

> Tip: if the AI has file upload, upload the whole project zip. If it only takes text, paste `PROJECT_HANDOFF.md` (the combined file) and, for the task at hand, the source files you want changed.

---

## Prompt A: Start / resume a project (paste first in every new chat)
```
You are a senior Java backend engineer pairing with me on a project.
I will give you the project's handoff documents. They are the single source of truth;
you have no memory of earlier chats.

1. Read the documents carefully (00_AI_CONTEXT, 05_PROGRESS, 02_API_SPEC, 03_IMPLEMENTATION_PLAN, 04_TESTING).
2. Follow section "Rules for the AI assistant" in 00_AI_CONTEXT exactly.
3. Reply with ONLY: (a) a 5-line summary of the project, (b) the current step from 05_PROGRESS,
   (c) the list of files you'd need to see before starting that step.
Do not write code yet.
```

## Prompt B: Implement the next step
```
Current step: <e.g. "Week 1 · 1.4 Admin tenant CRUD">.
Here are the existing files you need: <paste or attach>.
Implement exactly this step per 03_IMPLEMENTATION_PLAN and 02_API_SPEC.
Output, in order:
1. The full content of every new/changed file, each with its path.
2. Any pom.xml / application.yml additions.
3. The tests from 04_TESTING for this step (full code).
4. The exact commands to run and the expected output.
5. A 3-line explanation of the key design choices (so I can explain them in an interview).
6. An updated section for 05_PROGRESS.md.
If something in the docs is ambiguous or conflicts with the code, ask me before guessing.
```

## Prompt C: Fix a failing build/test
```
The build/test fails. Context: step <x.y>.
Command run: <command>
Full error output:
<paste the whole stack trace>
Relevant files: <paste>
Find the root cause (not just the symptom), propose the minimal fix, show the changed code,
and tell me how to verify. Do not refactor unrelated code.
```

## Prompt D: Review my code before I commit
```
Review the following code against 00_AI_CONTEXT (decisions D1-D17, conventions) and 03_IMPLEMENTATION_PLAN.
Check specifically: correctness under failure (crash/retry/duplicate), concurrency, SQL injection,
secret/payload logging, SSRF, resource leaks, missing tests.
List findings as: severity (high/med/low) · file:line · problem · fix.
Do not rewrite the code unless a finding requires it.
<paste code>
```

## Prompt E: Explain it for the interview
```
Based on the code I just wrote for <feature>, give me:
1. A 60-second explanation.
2. The 5 hardest follow-up questions an interviewer could ask, with strong answers.
3. The trade-offs and what I'd change at 10x scale.
Use the project's actual design decisions (00_AI_CONTEXT D1-D17), not generic answers.
```

## Prompt F: Final README / LinkedIn post
```
Using docs/ and these real results (<paste k6 summary, test count, screenshots list>),
write: (1) the final README.md, (2) a LinkedIn post. Constraints: honest, "inspired by Svix,
built for learning", only use numbers I provided, no claims of production use.
```

---

## Checklist when switching AI mid-project
1. Save everything the old AI produced into the repo and commit.
2. Run `mvn verify` and note the result in `05_PROGRESS.md`.
3. Update the "Current step" and add a Session log entry.
4. Open a **new chat** with the new AI and paste Prompt A + the docs.
5. Give it only the files relevant to the current step (smaller context = better answers).
6. After each task: run tests yourself. Do not trust "this should work".

## If the AI starts drifting
Say: `Stop. Re-read 00_AI_CONTEXT.md section 5 (design decisions) and section 8 (rules). Your last answer violated <D#/rule>. Redo it.`


---

# APPENDIX: Database schema (V1__init.sql)
```sql
-- V1__init.sql: core schema

CREATE TABLE tenants (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                VARCHAR(100) NOT NULL,
    api_key_hash        CHAR(64) NOT NULL UNIQUE,      -- SHA-256 hex of API key
    api_key_prefix      VARCHAR(12) NOT NULL,          -- shown in UI/logs, e.g. "wh_live_ab12"
    webhook_url         TEXT NOT NULL,
    secret_key          VARCHAR(128) NOT NULL,         -- HMAC secret
    rate_limit_per_sec  INT NOT NULL DEFAULT 100,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE events (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id),
    idempotency_key  VARCHAR(128) NOT NULL,
    event_type       VARCHAR(100) NOT NULL,
    payload          JSONB NOT NULL,
    status           VARCHAR(20) NOT NULL DEFAULT 'PENDING'
                     CHECK (status IN ('PENDING','DELIVERED','FAILED','DLQ')),
    attempt_count    INT NOT NULL DEFAULT 0,
    next_retry_at    TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Idempotency is scoped PER TENANT, not global
    CONSTRAINT uq_tenant_idem UNIQUE (tenant_id, idempotency_key)
);

-- Partial index: keeps the retry poller (FOR UPDATE SKIP LOCKED) fast
CREATE INDEX idx_events_retry ON events (next_retry_at)
    WHERE status IN ('PENDING','FAILED');
CREATE INDEX idx_events_tenant_created ON events (tenant_id, created_at DESC);
CREATE INDEX idx_events_status ON events (status);

CREATE TABLE delivery_attempts (
    id            BIGSERIAL PRIMARY KEY,
    event_id      UUID NOT NULL REFERENCES events(id),
    attempt_no    INT NOT NULL,
    http_status   INT,                -- NULL on timeout / network error
    response_body TEXT,               -- truncate to ~2KB in code
    error_message TEXT,
    latency_ms    INT NOT NULL,
    attempted_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_attempts_event ON delivery_attempts (event_id, attempted_at);

-- "failed_events" view: DLQ'd events, served from the same table (no duplicated data)
CREATE VIEW failed_events AS
    SELECT * FROM events WHERE status = 'DLQ';
```

# APPENDIX: token_bucket.lua
```lua
-- Token bucket rate limiter (implemented in Week 2).
-- KEYS[1] = bucket key
-- ARGV[1] = capacity (burst), ARGV[2] = refill rate per sec,
-- ARGV[3] = now in ms,        ARGV[4] = tokens requested
-- Returns { allowed (0/1), remaining tokens }

local capacity  = tonumber(ARGV[1])
local rate      = tonumber(ARGV[2])
local now       = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local data   = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])

if tokens == nil then
  tokens = capacity
  ts = now
end

local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + (elapsed / 1000.0) * rate)

local allowed = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 1000) * 2)

return { allowed, math.floor(tokens) }
```

# APPENDIX: docker-compose.yml
```yaml
# Local infra for the webhook engine.
# The Spring Boot app runs on your HOST (via ./mvnw or your IDE), not in Docker, during development.
#
#   docker compose up -d
#   docker compose ps          # wait until everything is "healthy"
#   docker compose down        # stop (data kept)    |  docker compose down -v  # stop + wipe data

services:
  postgres:
    image: postgres:16-alpine
    container_name: webhook-postgres
    environment:
      POSTGRES_DB: webhook
      POSTGRES_USER: webhook
      POSTGRES_PASSWORD: webhook
    ports:
      - "5432:5432"      # if 5432 is busy on your laptop, change left side to e.g. 5433 and set DB_URL
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U webhook -d webhook"]
      interval: 5s
      timeout: 3s
      retries: 10

  redis:
    image: redis:7-alpine
    container_name: webhook-redis
    ports:
      - "6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 10

  kafka:
    image: apache/kafka:3.8.0       # KRaft mode: no ZooKeeper needed
    container_name: webhook-kafka
    ports:
      - "9092:9092"                 # host apps connect here (localhost:9092)
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:29092,CONTROLLER://:9093,PLAINTEXT_HOST://:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
    volumes:
      - kafkadata:/var/lib/kafka/data
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list > /dev/null 2>&1"]
      interval: 10s
      timeout: 10s
      retries: 15
      start_period: 15s

  # One-shot job: creates the topics, then exits.
  kafka-init:
    image: apache/kafka:3.8.0
    container_name: webhook-kafka-init
    depends_on:
      kafka:
        condition: service_healthy
    restart: "no"
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic events.incoming --partitions 6 --replication-factor 1
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic events.dlq --partitions 3 --replication-factor 1
        echo "Topics ready:"
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: webhook-kafka-ui
    depends_on:
      kafka:
        condition: service_healthy
    ports:
      - "8081:8080"                 # http://localhost:8081
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092

  prometheus:
    image: prom/prometheus:v2.54.1
    container_name: webhook-prometheus
    ports:
      - "9090:9090"                 # http://localhost:9090
    volumes:
      - ./infra/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
    extra_hosts:
      - "host.docker.internal:host-gateway"   # lets Prometheus reach the app running on your host (Linux too)

  grafana:
    image: grafana/grafana:11.2.2
    container_name: webhook-grafana
    depends_on:
      - prometheus
    ports:
      - "3000:3000"                 # http://localhost:3000  (admin / admin)
    environment:
      GF_SECURITY_ADMIN_USER: admin
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_USERS_DEFAULT_THEME: dark
    volumes:
      - ./infra/grafana/provisioning:/etc/grafana/provisioning:ro
      - grafanadata:/var/lib/grafana

volumes:
  pgdata:
  kafkadata:
  grafanadata:
```

# APPENDIX: pom.xml
```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.3.5</version>
        <relativePath/>
    </parent>

    <groupId>com.yourname</groupId>
    <artifactId>webhook-engine</artifactId>
    <version>0.1.0-SNAPSHOT</version>
    <name>webhook-engine</name>
    <description>Fault-Tolerant Webhook &amp; Event Delivery Engine</description>

    <properties>
        <java.version>21</java.version>
        <testcontainers.version>1.20.3</testcontainers.version>
    </properties>

    <dependencies>
        <!-- Web + validation -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>

        <!-- Database -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-jdbc</artifactId>
        </dependency>
        <dependency>
            <groupId>org.postgresql</groupId>
            <artifactId>postgresql</artifactId>
            <scope>runtime</scope>
        </dependency>
        <dependency>
            <groupId>org.flywaydb</groupId>
            <artifactId>flyway-core</artifactId>
        </dependency>
        <dependency>
            <groupId>org.flywaydb</groupId>
            <artifactId>flyway-database-postgresql</artifactId>
        </dependency>

        <!-- Redis (rate limiter, idempotency) -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-redis</artifactId>
        </dependency>

        <!-- Kafka -->
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>

        <!-- Observability -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
        </dependency>

        <!-- Tests -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-testcontainers</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>junit-jupiter</artifactId>
            <version>${testcontainers.version}</version>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>postgresql</artifactId>
            <version>${testcontainers.version}</version>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>kafka</artifactId>
            <version>${testcontainers.version}</version>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```
