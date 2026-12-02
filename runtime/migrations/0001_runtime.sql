CREATE TABLE IF NOT EXISTS openmontage_jobs (
    job_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    status TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision >= 1),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    record JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS openmontage_jobs_created_idx
    ON openmontage_jobs (created_at DESC);
CREATE INDEX IF NOT EXISTS openmontage_jobs_status_updated_idx
    ON openmontage_jobs (status, updated_at DESC);

CREATE TABLE IF NOT EXISTS openmontage_outbox (
    id BIGSERIAL PRIMARY KEY,
    event_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    locked_until TIMESTAMPTZ,
    lock_token UUID,
    delivered_at TIMESTAMPTZ,
    last_error TEXT,
    CONSTRAINT openmontage_outbox_event_aggregate_unique
        UNIQUE (event_type, aggregate_id)
);

CREATE INDEX IF NOT EXISTS openmontage_outbox_pending_idx
    ON openmontage_outbox (available_at, id)
    WHERE delivered_at IS NULL;
