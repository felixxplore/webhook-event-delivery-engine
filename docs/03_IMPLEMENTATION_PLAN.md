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
