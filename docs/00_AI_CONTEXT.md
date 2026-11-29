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
