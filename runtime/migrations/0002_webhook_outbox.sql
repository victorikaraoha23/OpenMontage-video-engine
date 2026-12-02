CREATE TABLE IF NOT EXISTS openmontage_webhook_outbox (
    event_id UUID PRIMARY KEY,
    job_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    locked_until TIMESTAMPTZ,
    lock_token UUID,
    delivered_at TIMESTAMPTZ,
    dead_lettered_at TIMESTAMPTZ,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS openmontage_webhook_pending_idx
    ON openmontage_webhook_outbox (available_at, created_at)
    WHERE delivered_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX IF NOT EXISTS openmontage_webhook_job_idx
    ON openmontage_webhook_outbox (job_id, created_at DESC);
