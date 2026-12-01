CREATE TABLE IF NOT EXISTS openmontage_job_queue (
    job_id TEXT PRIMARY KEY REFERENCES openmontage_jobs(job_id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'ready'
        CHECK (status IN ('ready', 'processing', 'done', 'dead')),
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_until TIMESTAMPTZ,
    lock_token UUID,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK ((status = 'processing') = (lease_until IS NOT NULL AND lock_token IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS openmontage_job_queue_ready_idx
    ON openmontage_job_queue (available_at, created_at, job_id)
    WHERE status = 'ready';
CREATE INDEX IF NOT EXISTS openmontage_job_queue_expired_idx
    ON openmontage_job_queue (lease_until, job_id)
    WHERE status = 'processing';

-- Preserve any jobs submitted before this migration that are still queued.
INSERT INTO openmontage_job_queue (job_id, available_at)
SELECT job_id, NOW()
FROM openmontage_jobs
WHERE status = 'queued'
ON CONFLICT (job_id) DO NOTHING;
