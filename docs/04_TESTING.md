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
