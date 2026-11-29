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
