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
