# Fault-Tolerant Webhook & Event Delivery Engine: Complete Guide

> Is file mein sab kuch hai: project type, requirements, tech stack, architecture, flows, har feature ka input/output, DB schema, API spec, build steps, testing, observability, aur interview preparation.

---

## 0. Kya yeh Backend project hai ya Full Stack?

**Short answer: Yeh 90% backend / infrastructure project hai.** Asli kaam aur asli value backend mein hai.

Lekin ek **chhota Admin Dashboard (frontend)** banana strongly recommended hai, kyunki:

- Interviewer ko 2 minute mein demo dikha sakte ho (terminal ke bajay visual).
- "1-Click Manual Replay" ka matlab hi ek button hai, jo UI par natural lagta hai.
- Resume par "Full-stack" tag mil jata hai bina bahut time lagaye.

| Part | Priority | Time |
|---|---|---|
| Backend (API, Kafka, workers, retry, DLQ) | **Must** | 5 weeks |
| Observability (Prometheus, Grafana, k6) | **Must** | 3-4 din |
| Admin Dashboard (React) | **Nice to have** | 4-6 din |
| Sample receiver app (test ke liye) | **Must** (chhota) | 2-3 ghante |

**Meri salah:** Pehle backend + Grafana + k6 poora karo. Frontend sabse last mein, simple rakho. Fancy UI se zyada tumhara backend depth dekha jayega.

---

## 1. Project kya hai (recap)

Ek **multi-tenant webhook delivery platform**. Tenants (clients) tumhari API ko events bhejte hain. Tumhara system un events ko tenant ke diye hue `webhook_url` par **reliably, securely, aur at-least-once** deliver karta hai.

**Problems jo solve hoti hain:** receiver down ho toh retry, duplicate events block, noisy tenant baaki ko affect na kare (rate limit), fake events pehchaan (HMAC), traffic spike (Kafka buffer), visibility (metrics), failed events ka replay (DLQ).

---

## 2. Functional Requirements (FR)

| ID | Requirement | Detail |
|---|---|---|
| FR-1 | Tenant management | Admin tenant create kar sake. System `api_key` aur `webhook_secret` generate kare. API key sirf ek baar plain-text dikhe, DB mein sirf hash store ho. |
| FR-2 | API key authentication | Har request mein `X-API-Key` header. Invalid ho toh `401`. |
| FR-3 | Event ingestion | `POST /api/v1/events` payload validate kare, DB mein save kare, Kafka `events.incoming` par push kare, turant `202 Accepted` de. |
| FR-4 | Idempotency | Same `Idempotency-Key` dobara aaye toh duplicate event na bane. Original response wapas mile. |
| FR-5 | Per-tenant rate limiting | Default 100 events/sec per tenant (configurable per tenant). Limit cross ho toh `429` + `Retry-After`. |
| FR-6 | Webhook delivery | Worker Kafka se event uthaye, tenant ke `webhook_url` par HTTP POST kare, saath mein HMAC-SHA256 `X-Signature` header. |
| FR-7 | Retry with backoff | 5xx / timeout / network error par retry: `10s → 1m → 5m → 30m`. |
| FR-8 | DLQ | 5 failures ke baad event `events.dlq` topic mein jaye aur `events.status = DLQ`. |
| FR-9 | Manual replay | `POST /api/v1/events/{id}/replay` se DLQ/failed event dobara delivery ke liye queue ho. |
| FR-10 | Delivery history | Har attempt ka record (`http_status`, `response_body`, `latency_ms`). API se dekha ja sake. |
| FR-11 | Event query | Tenant apne events ko status/time se filter karke dekh sake (pagination ke saath). |
| FR-12 | Metrics | Success rate, p99 latency, consumer lag, retry count Prometheus par expose ho. |
| FR-13 (optional) | Admin dashboard | Events list, attempts timeline, DLQ list, replay button, tenant stats. |

---

## 3. Non-Functional Requirements (NFR)

| Category | Target |
|---|---|
| **Throughput** | Ingestion API **3,000+ RPS** (k6 se prove karo) |
| **Latency** | Ingestion API p99 < 100 ms (kyunki sirf validate + save + produce) |
| **Delivery guarantee** | **At-least-once**. Exactly-once claim mat karo. Receiver ko idempotent hona chahiye, README mein likho. |
| **Availability** | Ek worker/pod mar jaye toh Kafka rebalance se doosra kaam utha le. Koi event lose na ho. |
| **Durability** | Event pehle Postgres mein commit, phir Kafka. Kafka `acks=all`. |
| **Fairness / Isolation** | Ek tenant ka spike baaki tenants ko starve na kare. |
| **Security** | API key hashed (SHA-256/bcrypt), webhook secret encrypted ya protected, HMAC signing, replay-attack se bachne ke liye timestamp, SSRF protection. |
| **Scalability** | Workers horizontally scale ho (Kafka partitions = parallelism). API stateless ho. |
| **Observability** | Metrics, structured logs, correlation/trace ID. |
| **Testability** | Real Kafka/Postgres/Redis ke saath Testcontainers integration tests. |
| **Maintainability** | Clean layered structure, config via env, DB migrations (Flyway). |

> **SSRF protection zaroori hai:** Tenant `webhook_url` de raha hai, toh koi `http://localhost:5432` ya `http://169.254.169.254` (cloud metadata) de sakta hai. URL validate karo: sirf `https`, private/loopback IP block karo. Interview mein yeh point bahut impress karta hai.

---

## 4. Tech Stack

### Backend
| Layer | Technology | Kyun |
|---|---|---|
| Language | **Java 21** | Virtual Threads (Project Loom) |
| Framework | **Spring Boot 3.2+** | `spring.threads.virtual.enabled=true` |
| API | Spring Web (MVC) + Validation | REST + request validation |
| Auth | Custom `OncePerRequestFilter` (ya Spring Security) | API key hashing + lookup |
| DB | **PostgreSQL 16** | JSONB, `FOR UPDATE SKIP LOCKED` |
| Migrations | **Flyway** | Versioned schema |
| Data access | Spring Data JPA ya **JdbcTemplate/jOOQ** | Hot path ke liye JdbcTemplate fast rehta hai |
| Cache / Limiter | **Redis 7** + Lua script | Atomic token bucket |
| Redis client | Lettuce (Spring Data Redis) | Script execution |
| Messaging | **Apache Kafka** (KRaft mode) + Spring Kafka | Buffer, parallelism, replay |
| HTTP client | `java.net.http.HttpClient` ya Spring `RestClient` | Virtual-thread friendly (blocking style OK) |
| Metrics | Micrometer + Prometheus | `/actuator/prometheus` |
| Dashboards | **Grafana** | Visualization |
| Load test | **k6** | JS-based scripts |
| Testing | JUnit 5, **Testcontainers**, AssertJ, WireMock/MockWebServer | Real containers |
| CI | **GitHub Actions** | Build + test on every push |
| Packaging | Docker, Docker Compose | Local environment |
| Build tool | Maven ya Gradle | Dono theek |

### Frontend (optional, Week 6 ke baad)
| Layer | Technology |
|---|---|
| Framework | **React + Vite + TypeScript** |
| UI | Tailwind CSS + shadcn/ui (ya MUI) |
| Data fetching | TanStack Query |
| Charts | Recharts |
| Routing | React Router |
| Auth | API key / admin token localStorage mein (demo ke liye) |

### Support tools
- **Sample Receiver:** ek chhota Spring Boot / Node app jo webhook receive kare, signature verify kare, aur randomly 500 de (retry test karne ke liye).
- **Kafka UI** (provectuslabs/kafka-ui) topic dekhne ke liye.
- **Postman/Bruno** API testing ke liye.

---

## 5. High-Level Architecture

```
                         ┌─────────────────────────────┐
                         │   Tenant's System (Client)  │
                         └──────────────┬──────────────┘
                                        │ POST /api/v1/events
                                        │ X-API-Key, Idempotency-Key
                                        ▼
┌───────────────────────────────────────────────────────────────────┐
│                       INGESTION API (Spring Boot)                  │
│                                                                    │
│  1. Auth Filter ──► api_key hash lookup (Postgres / Redis cache)   │
│  2. Rate Limiter ──► Redis Lua Token Bucket  ──► 429 if exceeded   │
│  3. Validation  ──► payload, event_type, size limit                │
│  4. Idempotency ──► Redis SETNX + DB UNIQUE constraint             │
│  5. Persist     ──► INSERT events (status=PENDING)                 │
│  6. Produce     ──► Kafka topic: events.incoming (key = tenant_id) │
│  7. Return 202 Accepted { event_id }                               │
└───────────┬───────────────────────────┬───────────────────────────┘
            │                           │
            ▼                           ▼
   ┌─────────────────┐        ┌─────────────────────┐
   │   PostgreSQL    │        │       Redis         │
   │ tenants, events │        │ rate-limit buckets  │
   │ delivery_attempts│       │ idempotency cache   │
   └────────▲────────┘        └─────────────────────┘
            │
            │                  ┌──────────────────────────┐
            │                  │   Kafka: events.incoming │
            │                  └────────────┬─────────────┘
            │                               ▼
            │        ┌───────────────────────────────────────────┐
            │        │        DELIVERY WORKER (Java 21)          │
            │        │  Kafka Consumer ─► Virtual Thread per     │
            │        │  event ─► Build payload ─► HMAC sign ─►   │
            │        │  HTTP POST to tenant.webhook_url          │
            │        └──────┬───────────────┬────────────────────┘
            │               │ success        │ failure (5xx/timeout)
            │               ▼                ▼
            │        status=DELIVERED   attempt_count++, compute
            │        + save attempt     next_retry_at (backoff)
            │                           status=PENDING/FAILED
            │                                │
            │                                ▼
            │              ┌───────────────────────────────────┐
            └──────────────┤   RETRY SCHEDULER (Postgres       │
                           │   SKIP LOCKED poller) ya Kafka    │
                           │   retry topics                    │
                           └──────────────┬────────────────────┘
                                          │ attempt_count >= 5
                                          ▼
                           ┌───────────────────────────────────┐
                           │ Kafka: events.dlq  +  status=DLQ  │
                           └──────────────┬────────────────────┘
                                          │ POST /events/{id}/replay
                                          ▼
                                 Re-publish to events.incoming

   ┌───────────────────────────────────────────────────────────┐
   │ Prometheus scrapes /actuator/prometheus ──► Grafana       │
   └───────────────────────────────────────────────────────────┘
```

### Mermaid version (README mein paste kar sakte ho)

```mermaid
flowchart LR
    C[Tenant Client] -->|POST /events| API[Ingestion API]
    API --> RL{Redis Rate Limit}
    RL -->|429| C
    RL --> IDEM{Idempotency Check}
    IDEM -->|duplicate| C
    IDEM --> PG[(PostgreSQL)]
    API -->|produce| K1[[Kafka events.incoming]]
    K1 --> W[Delivery Workers<br/>Virtual Threads]
    W -->|HMAC signed POST| R[Tenant Webhook URL]
    W -->|result| PG
    W -->|fail| RS[Retry Scheduler]
    RS -->|backoff| K1
    RS -->|5 failures| DLQ[[Kafka events.dlq]]
    DLQ --> PG
    Admin[Admin/Replay API] --> K1
    API -.metrics.-> P[Prometheus] --> G[Grafana]
    W -.metrics.-> P
```

---

## 6. Database Schema (PostgreSQL)

```sql
-- V1__init.sql (Flyway)

CREATE TABLE tenants (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                VARCHAR(100) NOT NULL,
    api_key_hash        CHAR(64) NOT NULL UNIQUE,      -- SHA-256 hex of API key
    api_key_prefix      VARCHAR(12) NOT NULL,          -- "wh_live_ab12" (display/debug ke liye)
    webhook_url         TEXT NOT NULL,
    secret_key          VARCHAR(128) NOT NULL,         -- HMAC secret (encrypt at rest ideal)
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
    -- Idempotency PER TENANT hona chahiye, global nahi
    CONSTRAINT uq_tenant_idem UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX idx_events_retry ON events (next_retry_at)
    WHERE status IN ('PENDING','FAILED');           -- partial index: poller ke liye fast
CREATE INDEX idx_events_tenant_created ON events (tenant_id, created_at DESC);
CREATE INDEX idx_events_status ON events (status);

CREATE TABLE delivery_attempts (
    id            BIGSERIAL PRIMARY KEY,
    event_id      UUID NOT NULL REFERENCES events(id),
    attempt_no    INT NOT NULL,
    http_status   INT,                               -- NULL agar timeout/network error
    response_body TEXT,                              -- truncate karo (e.g. first 2KB)
    error_message TEXT,
    latency_ms    INT NOT NULL,
    attempted_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_attempts_event ON delivery_attempts (event_id, attempted_at);
```

> **Note:** Tumhare original schema mein `idempotency_key` globally UNIQUE tha. Multi-tenant system mein yeh galat hai, kyunki do tenants same key use kar sakte hain. Isliye `UNIQUE (tenant_id, idempotency_key)` rakha hai. Interview mein yeh batana ek achha design point hai.

`failed_events` table jo tumne mention kiya: simple approach hai ki `events` table mein `status = 'DLQ'` rakho aur ek **view/query** se `failed_events` serve karo. Agar alag table chahiye toh bana lo, lekin duplicate data se bacho.

---

## 7. Project Structure

```
webhook-engine/
├── docker-compose.yml
├── README.md
├── .github/workflows/ci.yml
├── pom.xml
├── src/main/java/com/yourname/webhook/
│   ├── WebhookApplication.java
│   ├── config/            # KafkaConfig, RedisConfig, HttpClientConfig, SecurityConfig
│   ├── tenant/            # TenantController, TenantService, TenantRepository, dto/
│   ├── auth/              # ApiKeyAuthFilter, ApiKeyHasher
│   ├── ratelimit/         # RateLimiter (interface), RedisTokenBucketLimiter, RateLimitInterceptor
│   ├── event/             # EventController, EventService, EventRepository, dto/
│   ├── idempotency/       # IdempotencyService
│   ├── kafka/             # EventProducer, EventConsumer, topic names
│   ├── delivery/          # DeliveryService, WebhookHttpClient, HmacSigner, BackoffPolicy
│   ├── retry/             # RetryScheduler (SKIP LOCKED poller)
│   ├── dlq/               # DlqService, ReplayController
│   ├── metrics/           # Micrometer meters
│   └── common/            # exceptions, GlobalExceptionHandler, SsrfValidator
├── src/main/resources/
│   ├── application.yml
│   ├── db/migration/V1__init.sql
│   └── scripts/token_bucket.lua
├── src/test/java/...      # unit + Testcontainers integration tests
├── infra/
│   ├── prometheus/prometheus.yml
│   └── grafana/{dashboards,provisioning}/
├── load-test/k6/ingest.js
├── sample-receiver/       # test webhook receiver
└── admin-ui/              # React dashboard (optional)
```

---

## 8. Feature by Feature: Input, Output, Flow

### Feature 1: Tenant Management

**Endpoint:** `POST /api/v1/admin/tenants` (Admin token se protected: `X-Admin-Token`)

**Input:**
```json
{
  "name": "Acme Corp",
  "webhookUrl": "https://acme.com/hooks/payments",
  "rateLimitPerSec": 100
}
```

**Output (201 Created):**
```json
{
  "id": "6f1c...-uuid",
  "name": "Acme Corp",
  "apiKey": "wh_live_9f8a7c...(sirf ek baar dikhega)",
  "webhookSecret": "whsec_b3d1e9...",
  "webhookUrl": "https://acme.com/hooks/payments",
  "rateLimitPerSec": 100
}
```

**Flow:**
1. Admin token verify karo.
2. `webhookUrl` validate karo (HTTPS + SSRF check).
3. API key generate karo: `SecureRandom` se 32 bytes, Base64URL, prefix `wh_live_`.
4. Secret generate karo: `SecureRandom` 32 bytes.
5. `api_key_hash = SHA256(apiKey)` DB mein store karo. Plain key kabhi store mat karo.
6. Response mein plain key ek baar return karo.

**Aur endpoints:** `GET /admin/tenants/{id}`, `PATCH /admin/tenants/{id}` (url, rate limit), `POST /admin/tenants/{id}/rotate-secret`.

**Errors:** `400` invalid URL, `401` bad admin token, `409` duplicate name (optional).

---

### Feature 2: API Key Authentication

**Flow (har request par):**
1. `X-API-Key` header padho. Missing ho toh `401`.
2. `SHA256(key)` nikalo.
3. Redis cache mein dekho (`tenant:hash:<hash>`, TTL 5 min). Miss ho toh DB se lo.
4. Tenant nahi mila ya `is_active=false` toh `401`/`403`.
5. `TenantContext` (request-scoped) mein tenant set karo.

**Interview point:** API key hash lookup constant-time compare se karo, aur cache mein invalidation strategy batao (tenant update/disable par cache evict).

---

### Feature 3: Event Ingestion (Core API)

**Endpoint:** `POST /api/v1/events`

**Headers:**
```
X-API-Key: wh_live_...
Idempotency-Key: order-1234-paid
Content-Type: application/json
```

**Input body:**
```json
{
  "eventType": "payment.succeeded",
  "payload": { "orderId": "1234", "amount": 49900, "currency": "INR" }
}
```

**Output (202 Accepted):**
```json
{ "eventId": "a1b2c3...-uuid", "status": "PENDING" }
```

**Possible errors:**
| Code | Kab |
|---|---|
| 400 | Invalid JSON, missing `eventType`, payload > 256 KB, missing `Idempotency-Key` |
| 401 | Bad/missing API key |
| 429 | Rate limit exceeded (header: `Retry-After: 1`) |
| 200 | Duplicate `Idempotency-Key`: original `eventId` return, naya event nahi (ya 202, apni choice, consistent raho) |
| 503 | Kafka/DB unavailable |

**Flow (order important hai):**
```
Request
  → Auth filter
  → Rate limiter (Redis Lua)           [fail fast, cheapest check pehle]
  → Validate body
  → Idempotency check
  → INSERT event (status=PENDING)       [DB = source of truth]
  → kafkaProducer.send(events.incoming, key=tenantId, value=eventId+payload)
  → 202
```

**Dual-write problem (BAHUT important interview topic):**
DB insert aur Kafka publish do alag systems hain. Agar DB commit ho gaya par Kafka send fail ho gaya, toh event PENDING reh jayega aur kabhi deliver nahi hoga. Solutions:
- **Simple:** Kafka send fail ho toh `next_retry_at = now()` set karo, aur retry poller PENDING events ko dobara Kafka par daal de.
- **Production-grade:** **Transactional Outbox pattern**. Event ke saath `outbox` table mein row insert karo (same transaction), phir ek relay process outbox se Kafka par publish kare.

Is project ke liye simple approach + README mein outbox ka mention kaafi hai. Time ho toh outbox implement karo, bonus points.

---

### Feature 4: Rate Limiting (Redis + Lua Token Bucket)

**Kyun Lua?** Token bucket mein "read tokens → refill calculate → decrement → write" ek atomic operation hona chahiye. Agar yeh 4 alag Redis calls hon, toh concurrent requests mein race condition aayegi. Redis Lua script ko atomically execute karta hai.

**Redis key:** `rl:{tenantId}` (Hash: `tokens`, `ts`)

**Lua script (`token_bucket.lua`):**
```lua
-- KEYS[1] = bucket key
-- ARGV[1] = capacity (burst)      e.g. 100
-- ARGV[2] = refill rate per sec   e.g. 100
-- ARGV[3] = now in milliseconds
-- ARGV[4] = tokens requested      e.g. 1

local capacity   = tonumber(ARGV[1])
local rate       = tonumber(ARGV[2])
local now        = tonumber(ARGV[3])
local requested  = tonumber(ARGV[4])

local data   = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])

if tokens == nil then
  tokens = capacity
  ts = now
end

-- refill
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

> Production tip: `now` ko app server se bhejne ke bajay Redis `TIME` command se lo, taaki multiple API servers ke clock skew se bacho.

**Input:** tenantId + tenant ki `rate_limit_per_sec`.
**Output:** `allowed (0/1)`, `remaining tokens`.
**Response headers:** `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `Retry-After`.

**Failure mode soch lo:** Redis down ho toh kya karoge? **Fail-open** (request allow) ya **fail-closed** (reject)? Apna decision README mein justify karo. Webhook ingestion ke liye usually fail-open + alert theek hai.

---

### Feature 5: Idempotency

**Do-layer approach:**
1. **Redis fast path:** `SET idem:{tenantId}:{key} {eventId} NX EX 86400`. Agar already exist kare toh duplicate hai.
2. **DB safety net:** `UNIQUE (tenant_id, idempotency_key)`. Redis flush ho jaye ya race ho, tab bhi DB duplicate nahi banne dega. `DuplicateKeyException` pakdo aur original event return karo.

**Input:** `Idempotency-Key` header.
**Output:** pehli baar `202 + eventId`; dobara wahi key par same `eventId`, koi naya Kafka message nahi.

**Edge case:** Same key, par alag payload aaye toh? Ya toh `422 Unprocessable` return karo (Stripe aisa karta hai) ya original return karo. Decide karke document karo.

---

### Feature 6: Kafka Setup

| Topic | Partitions | Key | Purpose |
|---|---|---|---|
| `events.incoming` | 12 (ya 6) | `tenantId` | Main delivery queue |
| `events.dlq` | 3 | `tenantId` | Permanently failed events |
| `events.retry.*` (agar Kafka retry approach lo) | 6 | `tenantId` | Delayed retries |

**Producer config:** `acks=all`, `enable.idempotence=true`, `linger.ms=5`, `batch.size=32768`, `compression.type=lz4`. (Throughput ke liye batching zaroori hai.)

**Partition key = tenantId kyun?** Ek tenant ke events ek partition mein order mein rahenge. **Trade-off:** Ek hot tenant ek partition ko garam kar sakta hai. Yeh discuss karne layak point hai.

**Consumer config:** `enable.auto.commit=false`, manual ack **delivery attempt record hone ke baad**. `max.poll.records` tune karo, `max.poll.interval.ms` itna rakho ki slow webhook (timeout 10s) ke baad bhi poll miss na ho.

---

### Feature 7: Worker Pool with Virtual Threads

**Concept:** Webhook delivery **I/O-bound** hai (network wait). Platform threads mein 1000 concurrent slow HTTP calls = 1000 OS threads = heavy. Virtual threads mein har delivery ek lightweight thread leti hai, blocking code simple likh sakte ho (reactive complexity nahi).

**Flow per message:**
```
Consumer poll() batch
  → har record ke liye: executor.submit(() -> deliver(record))   // Executors.newVirtualThreadPerTaskExecutor()
deliver(record):
  1. Event DB se load karo (ya message mein payload hai toh use karo); status check (already DELIVERED? skip → idempotent consumer)
  2. Tenant config load (cache)
  3. timestamp = now (epoch seconds)
  4. body = JSON string
  5. signature = HMAC_SHA256(secret, timestamp + "." + body)
  6. HTTP POST webhook_url
       Headers: Content-Type, X-Signature, X-Timestamp, X-Event-Id, X-Event-Type, X-Attempt
       Timeouts: connect 3s, request 10s
  7. Result handle (Feature 8)
  8. Attempt row insert + event status update
  9. Metrics record
Batch ke saare futures complete hone par offset commit.
```

**Important:** Concurrency **limit** lagao (`Semaphore`), warna ek slow tenant ke 10,000 events 10,000 hanging connections bana denge. Per-tenant semaphore ya bulkhead lagana excellent interview point hai.

**Redirects follow mat karo** (SSRF risk). **Response body truncate** karo (2KB).

**HMAC signature:**
```
signed_payload = timestamp + "." + rawBody
signature      = hex( HMAC_SHA256(secretKey, signed_payload) )
Header         = X-Signature: t=1732860000,v1=<signature>
```
Timestamp include karne se **replay attack** rukta hai. Receiver 5 minute se purana timestamp reject kare. Receiver ke liye **constant-time compare** use karna chahiye.

**Receiver verification example (README mein dalo):**
```java
String expected = hmacSha256Hex(secret, timestamp + "." + rawBody);
boolean ok = MessageDigest.isEqual(expected.getBytes(), received.getBytes());
```

---

### Feature 8: Result Handling, Retry & Backoff

**Success/failure classification:**
| Response | Action |
|---|---|
| `2xx` | `DELIVERED` |
| `408`, `429`, `5xx`, timeout, connection error | **Retryable** |
| `4xx` (400, 401, 404, 410 etc.) | Mostly **non-retryable**. Seedha FAILED/DLQ (ya limited retries). Apna policy decide karke document karo. |

**Backoff schedule:**
| Attempt | Delay before next try |
|---|---|
| 1 fail | 10 s |
| 2 fail | 1 min |
| 3 fail | 5 min |
| 4 fail | 30 min |
| 5 fail | **DLQ** |

Production mein **jitter** (±10-20%) add karo taaki thundering herd na ho (sab retries ek hi second mein na chalein).

**Approach A: Postgres `SKIP LOCKED` poller (recommended, tumhare schema ke saath fit)**
```sql
-- Har 1-2 second mein ek scheduler chalata hai
WITH due AS (
  SELECT id FROM events
  WHERE status IN ('PENDING','FAILED')
    AND next_retry_at <= now()
  ORDER BY next_retry_at
  LIMIT 500
  FOR UPDATE SKIP LOCKED
)
UPDATE events e
SET next_retry_at = NULL, updated_at = now()
FROM due WHERE e.id = due.id
RETURNING e.*;
```
Phir inhe `events.incoming` par dobara publish karo (ya direct deliver karo). `SKIP LOCKED` ki wajah se multiple scheduler instances bina ek-dusre ko block kiye kaam karte hain.

**Approach B: Kafka retry topics** (`retry-10s`, `retry-1m`, ...). Har topic ka consumer message ke timestamp ke hisaab se `pause()`/`sleep` karke delay enforce karta hai. Zyada Kafka-native, lekin complex.

| | Postgres SKIP LOCKED | Kafka retry topics |
|---|---|---|
| Complexity | Kam | Zyada |
| Delay precision | Poll interval tak | Pause/resume tricky |
| Visibility | SQL se easily query | Topic inspect karna padta hai |
| Scale | DB load badhta hai | Kafka par load |
| Fit | Tumhare `next_retry_at` column ke saath perfect | Extra topics |

**Meri salah:** Approach A implement karo, README mein B ka trade-off likho.

---

### Feature 9: DLQ & Manual Replay

**DLQ move (5th failure par):**
1. `events.status = 'DLQ'`.
2. Message `events.dlq` topic par publish karo (original payload + last error + attempt count).
3. Metric `dlq_events_total` increment.

**Replay endpoint:** `POST /api/v1/events/{eventId}/replay`

**Input:** path param `eventId` (tenant apne hi events replay kar sake, ownership check).
**Output (202):**
```json
{ "eventId": "a1b2...", "status": "PENDING", "message": "Replay queued" }
```
**Flow:**
1. Event load karo, `tenant_id` match check karo (warna 404).
2. Status sirf `DLQ`/`FAILED` ho tab allow (delivered event replay `409`; ya `?force=true`).
3. `attempt_count = 0` (ya replay counter alag rakho), `status = PENDING`, `next_retry_at = now()`.
4. Kafka `events.incoming` par publish.

**Bulk replay (bonus):** `POST /api/v1/events/replay?status=DLQ&from=...&to=...`

---

### Feature 10: Query & History APIs

| Endpoint | Output |
|---|---|
| `GET /api/v1/events?status=DLQ&page=0&size=20` | Paginated list (cursor pagination bonus) |
| `GET /api/v1/events/{id}` | Event + status + attempt_count |
| `GET /api/v1/events/{id}/attempts` | Delivery attempts timeline (status, latency, response snippet) |
| `GET /api/v1/stats` | Tenant ke liye totals: delivered, failed, DLQ, avg latency |

---

### Feature 11: Observability

**Metrics (Micrometer):**
| Metric | Type | Use |
|---|---|---|
| `events_ingested_total{tenant}` | Counter | Ingestion volume |
| `events_rate_limited_total` | Counter | 429 count |
| `delivery_attempts_total{result=success\|fail}` | Counter | Success rate |
| `delivery_latency_seconds` | Histogram/Timer (percentiles) | **p99 delivery latency** |
| `events_retry_total` | Counter | Retry pressure |
| `dlq_events_total` | Counter | DLQ growth |
| Kafka consumer lag | Gauge (`kafka_consumer_fetch_manager_records_lag`) | Backlog |
| HikariCP pool metrics | Auto | DB pool saturation |

**Grafana panels:** Ingestion RPS, Delivery success rate (%), p50/p95/p99 delivery latency, Kafka consumer lag, Retry count, DLQ size, 429 rate, JVM threads/heap.

> Tenant label (`{tenant}`) lagane se **high cardinality** ho sakti hai. Tenants kam hain toh theek, nahi toh avoid karo. Yeh bhi interview point hai.

**Logging:** JSON structured logs, har log mein `eventId`, `tenantId`, `attempt`, ek `traceId`.

---

## 9. Frontend (Admin Dashboard): Kya banana hai

**Scope chhota rakho: 4 pages.**

| Page | Content | API used |
|---|---|---|
| **Login** | API key / admin token input | local storage |
| **Dashboard** | Cards: Total, Delivered %, Failed, DLQ. Line chart: events/min. | `/stats` |
| **Events List** | Table, filters (status, date, type), pagination, search by event id | `GET /events` |
| **Event Detail** | Payload JSON viewer, status badge, **attempts timeline** (attempt #, HTTP status, latency, response), **Replay button** | `/events/{id}`, `/attempts`, `/replay` |
| **DLQ page** | DLQ events list, bulk select, "Replay selected" | `GET /events?status=DLQ` |
| **Tenant Settings** | webhook URL edit, rotate secret, rate limit view | tenant APIs |

**Frontend components:** `StatusBadge`, `EventsTable`, `AttemptsTimeline`, `JsonViewer`, `ReplayButton` (confirm modal + toast), `StatCard`, `LineChart`.

**Backend side pe frontend ke liye zaroori:** CORS config, consistent error format, pagination, ek `/stats` endpoint.

---

## 10. Step-by-Step Build Plan (6 Weeks)

### Week 0 (1-2 din): Preparation
- Webhooks, HMAC, Kafka basics, token bucket, virtual threads theory padho.
- Repo banao, `README` skeleton, `.gitignore`.

### Week 1: Foundation
- [ ] Spring Boot 3 + Java 21 project (Maven).
- [ ] `docker-compose.yml`: Postgres, Kafka (KRaft), Redis, Kafka UI.
- [ ] Flyway migration `V1__init.sql`.
- [ ] Tenant create API + key/secret generation + hashing.
- [ ] `ApiKeyAuthFilter`.
- [ ] `POST /events` basic (DB insert + 202). Abhi Kafka nahi.
- [ ] Global exception handler, validation, standard error JSON.
- **Done when:** Postman se tenant banta hai, key se event insert hota hai, galat key par 401.

### Week 2: Protection Layer
- [ ] Lua token bucket + `RedisTokenBucketLimiter`.
- [ ] Rate limit interceptor, 429 + headers.
- [ ] Idempotency (Redis + DB unique).
- [ ] Unit tests: limiter (burst, refill), idempotency.
- **Done when:** 200 req/sec bhejo toh ~100 pass, baaki 429. Same key dobara bhejo toh duplicate nahi.

### Week 3: Kafka + Delivery
- [ ] Producer (`events.incoming`), ingestion se connect.
- [ ] Consumer + Virtual Thread executor.
- [ ] HMAC signer + HTTP client (timeouts, no redirects).
- [ ] Attempts table writes, status update (DELIVERED).
- [ ] **Sample receiver** banao jo signature verify kare.
- [ ] SSRF validator.
- **Done when:** Event bhejo → receiver ko signed webhook mile → signature verify pass.

### Week 4: Reliability
- [ ] Failure classification + `BackoffPolicy` (with jitter).
- [ ] Retry scheduler (`SKIP LOCKED`).
- [ ] DLQ publish + status update.
- [ ] Replay API (+ bulk optional).
- [ ] Receiver ko randomly 500 dene do aur flow observe karo.
- **Done when:** Receiver down karo → retries 10s/1m/5m/30m dikhein → 5th par DLQ → replay se deliver ho jaye.
  (Testing ke liye backoff values config se chhoti kar do: 1s/2s/3s/4s.)

### Week 5: Testing + CI
- [ ] Testcontainers: `PostgreSQLContainer`, `KafkaContainer`, Redis `GenericContainer`.
- [ ] WireMock / MockWebServer se destination simulate.
- [ ] Integration tests (list neeche section 12).
- [ ] GitHub Actions workflow.
- **Done when:** `mvn verify` CI par green.

### Week 6: Proof & Polish
- [ ] Micrometer metrics + Prometheus + Grafana provisioned dashboard.
- [ ] k6 load test (ramping to 3,000+ RPS), report save karo.
- [ ] Bottleneck tuning (DB pool, batch, Kafka linger, JVM flags).
- [ ] Screenshots, architecture diagram, **crisp README**.
- [ ] (Optional) React dashboard.
- [ ] Demo video/GIF (2 min).

---

## 11. Testing Strategy

**Unit tests:** HMAC signer (known vectors), BackoffPolicy, token-bucket logic, SSRF validator, status transition rules.

**Integration tests (Testcontainers), yeh sab cover karo:**
1. Event ingest → Kafka message aaya → receiver ko webhook mila → `DELIVERED`.
2. Receiver 500 deta hai → retry hota hai → eventually success.
3. Receiver hamesha fail → 5 attempts → `DLQ` + `events.dlq` message.
4. DLQ event replay → delivered.
5. Duplicate `Idempotency-Key` → ek hi event.
6. Rate limit: burst ke baad `429`.
7. Invalid API key → `401`.
8. Tenant isolation: tenant A tenant B ka event nahi dekh/replay kar sakta.
9. Signature header valid hai (receiver mock verify kare).
10. Timeout scenario (WireMock fixed delay).
11. Consumer crash/restart ke baad event lose nahi hota.

**CI (`.github/workflows/ci.yml`):** checkout → setup-java 21 → cache Maven → `mvn -B verify` (Testcontainers GitHub runners par Docker ke saath chalte hain).

---

## 12. Load Test (k6)

```javascript
import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

export const options = {
  scenarios: {
    ramp: {
      executor: 'ramping-arrival-rate',
      startRate: 200, timeUnit: '1s',
      preAllocatedVUs: 500, maxVUs: 3000,
      stages: [
        { target: 1000, duration: '30s' },
        { target: 3000, duration: '1m' },
        { target: 3000, duration: '3m' },   // sustained
        { target: 0,    duration: '30s' },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(99)<200'],
  },
};

export default function () {
  const res = http.post('http://localhost:8080/api/v1/events',
    JSON.stringify({ eventType: 'load.test', payload: { n: Math.random() } }),
    { headers: { 'Content-Type': 'application/json',
                 'X-API-Key': __ENV.API_KEY,
                 'Idempotency-Key': uuidv4() } });
  check(res, { 'is 202': r => r.status === 202 });
}
```

> **Dhyan rakho:** 3,000 RPS test karne ke liye tenant ka `rate_limit_per_sec` bada karo, ya **multiple tenants** (10 tenants × 300 RPS) use karo. Warna rate limiter hi tumhe 100 RPS par rok dega. Yeh bhi ek achha point hai: "load test ke liye 20 tenants banaye".

**Report mein kya dikhao:** RPS achieved, p50/p95/p99, error rate, machine specs (CPU/RAM), Before/After tuning table.

**Tuning ideas agar RPS kam aaye:** Hikari pool size, JDBC batch/async insert, Kafka `linger.ms`/`batch.size`, tenant cache (har request par DB hit mat karo), Lettuce connection pooling, JVM heap/GC, Tomcat virtual threads enable.

---

## 13. Interview Perspective

### Tumhe confidently explain karna aana chahiye

**1. At-least-once vs exactly-once:** "Hum at-least-once dete hain. Exactly-once distributed systems mein practically possible nahi, isliye `X-Event-Id` + idempotency receiver ke liye."

**2. Dual-write / Outbox pattern:** DB + Kafka consistency kaise handle kiya.

**3. Kyun Lua script:** Atomicity, race condition, single round-trip.

**4. Token bucket vs leaky bucket vs fixed window vs sliding window:** Burst handling, boundary problem.

**5. Virtual threads kab achhe hain:** I/O-bound. CPU-bound ke liye nahi. Pinning issue (`synchronized` blocks) ka zikr karo.

**6. Kafka partitioning:** Key = tenantId, ordering vs hot partition trade-off, consumer group rebalance, offset commit strategy.

**7. Retry design:** Backoff + jitter, retryable vs non-retryable errors, retry storm, poison messages.

**8. Postgres `SKIP LOCKED` vs Kafka retry topics.**

**9. Security:** HMAC, replay attack (timestamp), constant-time compare, SSRF, API key hashing, secret rotation.

**10. Head-of-line blocking aur noisy neighbor:** Ek slow tenant sabko kaise block karta hai, aur bulkhead/per-tenant concurrency limit se kaise bacha.

**11. Idempotency:** Redis + DB unique, scope per tenant.

**12. Observability:** Kya measure kiya aur kyun (RED metrics), alert kab fire kare.

### Common interview sawal aur short jawab ka direction

| Sawal | Jawab ka core |
|---|---|
| Consumer delivery ke beech mein crash ho gaya toh? | Offset commit delivery ke baad hota hai, isliye message redeliver hoga. Delivery at-least-once hai, receiver idempotent ho. |
| Redis down ho gaya? | Rate limiter fail-open, idempotency DB constraint se bachi hai. |
| Ek tenant 1M events bhej de? | Rate limit ingestion par rokta hai. Delivery side par per-tenant concurrency cap. |
| Order guarantee hai? | Partition-level per tenant, lekin retries ke baad order toot sakta hai. Document karo. |
| Scale kaise karoge? | API stateless (horizontal), workers = partitions tak, Postgres read replicas/partitioning (events table time-based partitioning). |
| Events table bahut badi ho gayi? | Time-based partitioning + retention job (e.g. 30 din purane delete/archive). |
| Tum exactly-once kyun nahi dete? | Network failure ke baad pata nahi chalta ki receiver ne process kiya ya nahi. |

### Resume bullets (numbers apne real results se replace karo)
- Designed and built a multi-tenant webhook delivery engine in **Java 21 / Spring Boot** with Kafka, Redis and PostgreSQL, sustaining **3,000+ RPS** ingestion at p99 < **X ms**.
- Implemented per-tenant **token-bucket rate limiting** with atomic Redis Lua scripts and two-layer **idempotency** (Redis + DB unique constraint) to eliminate duplicate events.
- Built a worker pool on **Virtual Threads** for HMAC-SHA256 signed deliveries with exponential backoff, **DLQ**, and one-click replay, achieving **at-least-once** delivery guarantees.
- Added Prometheus/Grafana observability and **Testcontainers** integration tests running in GitHub Actions CI.

### README mein kya hona chahiye (ek recruiter 2 minute mein padhta hai)
1. Ek line mein project kya hai + problem.
2. **Architecture diagram.**
3. Features list.
4. Tech stack.
5. Quick start (`docker compose up`, 3-4 commands).
6. API examples (curl).
7. **Design decisions & trade-offs** (sabse important section).
8. **Load test results** (table + screenshot).
9. Grafana screenshots.
10. Failure scenarios jo handle kiye.
11. Limitations / future work (outbox, multi-region, circuit breaker).

---

## 14. Bonus Features (agar time bache, interview mein extra impression)

- **Circuit breaker per tenant URL:** Lagataar fail hone wale endpoint ko temporarily pause karo (Resilience4j).
- **Transactional Outbox pattern.**
- **Per-tenant concurrency limit / bulkhead.**
- **Secret rotation** with dual-signature grace period.
- **Event type subscriptions** (tenant sirf selected event types receive kare).
- **Multiple webhook endpoints per tenant.**
- **Time-partitioned `events` table** + retention job.
- **OpenAPI/Swagger docs.**
- **Distributed tracing (OpenTelemetry).**
- **Chaos test:** worker kill karke dikhao ki koi event lost nahi hua.

---

## 15. Common Galtiyan (avoid karo)

1. Rate limiter ko Java mein `synchronized`/in-memory banana (multiple instances mein kaam nahi karega).
2. `idempotency_key` ko globally unique rakhna.
3. API key plain-text store karna.
4. Webhook URL validate na karna (SSRF).
5. Offset delivery se pehle commit karna (event loss).
6. Retry mein jitter na lagana.
7. 4xx par bhi 5 baar retry karna.
8. Response body poora store karna (DB phoolega).
9. Load test mein sirf ek tenant use karna aur limiter se hi block ho jana.
10. Bina numbers/screenshots ke README likhna.
11. Code samjhe bina AI/tutorial se copy karna. Har component ka "kyun" tumhe pata hona chahiye.

---

## 16. Quick Request/Response Flow Summary

**Happy path:**
```
Client → API (auth ✓, rate ✓, idem ✓) → DB(PENDING) → Kafka → 202
Worker ← Kafka → sign → POST receiver → 200 → DB(DELIVERED) + attempt row
```

**Failure path:**
```
Worker → POST receiver → 500/timeout
  → attempt row + attempt_count=1, next_retry_at = now+10s
  → Scheduler picks (SKIP LOCKED) → re-publish → retry
  → ... 1m → 5m → 30m ...
  → attempt 5 fails → status=DLQ + events.dlq
  → Admin clicks Replay → PENDING → Kafka → delivered
```

---

## 17. Agle Steps

1. Repo + `docker-compose.yml` + Flyway schema se shuru karo (Week 1).
2. Har week ke end mein "Done when" checklist verify karo.
3. Har design decision ka ek chhota note `docs/decisions.md` mein likhte raho. Interview prep aur README dono mein kaam aayega.

Good luck. Pehle chhota end-to-end chalao, phir polish karo.
