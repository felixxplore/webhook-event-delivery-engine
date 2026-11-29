# Design Decisions Log

Write one short entry per decision: **Context → Decision → Trade-off**. Interview + README material.

## 001: Idempotency key scoped per tenant
- Context: two tenants may send the same key.
- Decision: `UNIQUE (tenant_id, idempotency_key)`, not a global unique.
- Trade-off: slightly larger index; correct isolation.

## 002: `failed_events` as a view over `events`
- Context: spec lists a separate `failed_events` table.
- Decision: view `failed_events` = `events WHERE status = 'DLQ'`.
- Trade-off: no duplicated data or dual writes; table can be made physical later if needed.

## 003: Delivery guarantee
- Decision: at-least-once. Receivers must dedupe using `X-Event-Id`.

<!-- Add: retry approach (SKIP LOCKED vs Kafka retry topics), Redis-down policy (fail-open?), outbox vs simple retry, ... -->
