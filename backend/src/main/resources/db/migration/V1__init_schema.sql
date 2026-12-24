-- 1. Main Events Table (Source of Truth)
CREATE TABLE events (
    event_id        UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) NOT NULL UNIQUE,
    event_type      VARCHAR(100) NOT NULL,         -- e.g., 'ORDER_CREATED', 'PAYMENT_FAILED'
    topic           VARCHAR(100) NOT NULL,         -- e.g., 'order-events', 'payment-events'
    source_service  VARCHAR(100) NOT NULL,
    payload         JSONB NOT NULL,
    status          VARCHAR(30) NOT NULL DEFAULT 'RECEIVED', -- RECEIVED, PUBLISHED, PROCESSED, FAILED, DLQ
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Transactional Outbox Table (DB -> Kafka Bridge)
CREATE TABLE outbox_events (
    outbox_id       UUID PRIMARY KEY,
    event_id        UUID NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
    topic           VARCHAR(100) NOT NULL,
    partition_key   VARCHAR(255) NOT NULL,         -- Usually event_id for ordering
    payload         JSONB NOT NULL,
    status          VARCHAR(30) NOT NULL DEFAULT 'PENDING',  -- PENDING, PUBLISHED, FAILED
    retry_count     INT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

-- 3. Processing Attempts (Retry & Audit Log per Consumer Group)
CREATE TABLE processing_attempts (
    attempt_id      UUID PRIMARY KEY,
    event_id        UUID NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
    consumer_group  VARCHAR(100) NOT NULL,         -- e.g., 'order-group', 'payment-group'
    attempt_number  INT NOT NULL,
    status          VARCHAR(30) NOT NULL,          -- SUCCESS, FAILED, RETRYING
    error_message   TEXT,
    next_retry_at   TIMESTAMPTZ,                   -- Exponential backoff timestamp
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Dead Letter Events (Exhausted Retries)
CREATE TABLE dead_letter_events (
    dlq_id          UUID PRIMARY KEY,
    event_id        UUID NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
    consumer_group  VARCHAR(100) NOT NULL,
    original_topic  VARCHAR(100) NOT NULL,
    payload         JSONB NOT NULL,
    failure_reason  TEXT NOT NULL,
    total_attempts  INT NOT NULL,
    status          VARCHAR(30) NOT NULL DEFAULT 'UNRESOLVED', -- UNRESOLVED, REPLAYED, IGNORED
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at     TIMESTAMPTZ
);

-- 5. Replay History (Admin Audit Trail)
CREATE TABLE replay_history (
    replay_id       UUID PRIMARY KEY,
    dlq_id          UUID NOT NULL REFERENCES dead_letter_events(dlq_id) ON DELETE CASCADE,
    event_id        UUID NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
    replayed_by     VARCHAR(100) NOT NULL,         -- Admin username / ID
    target_topic    VARCHAR(100) NOT NULL,
    replay_status   VARCHAR(30) NOT NULL,          -- INITIATED, SUCCEEDED, FAILED
    replayed_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ==========================================
-- PERFORMANCE INDEXES
-- ==========================================

-- Outbox Publisher ke fast polling ke liye Partial Index (sirf PENDING rows index hongi)
CREATE INDEX idx_outbox_pending 
    ON outbox_events (created_at) 
    WHERE status = 'PENDING';

-- Event Explorer & Dashboard filters ke liye
CREATE INDEX idx_events_status_created 
    ON events (status, created_at DESC);

CREATE INDEX idx_events_type 
    ON events (event_type);

-- Consumer retry lookup ke liye
CREATE INDEX idx_attempts_event_group 
    ON processing_attempts (event_id, consumer_group);

-- DLQ Dashboard par unresolved events jaldi dikhane ke liye
CREATE INDEX idx_dlq_unresolved 
    ON dead_letter_events (failed_at DESC) 
    WHERE status = 'UNRESOLVED';
