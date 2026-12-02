CREATE TABLE IF NOT EXISTS openmontage_job_commands (
    command_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id TEXT NOT NULL REFERENCES openmontage_jobs(job_id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (action IN ('approve', 'reject', 'cancel')),
    note TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'completed')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_until TIMESTAMPTZ,
    lock_token UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    CHECK ((status = 'processing') = (lease_until IS NOT NULL AND lock_token IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS openmontage_job_commands_pending_idx
    ON openmontage_job_commands (job_id, available_at, created_at)
    WHERE status IN ('pending', 'processing');
CREATE UNIQUE INDEX IF NOT EXISTS openmontage_job_commands_one_pending_idx
    ON openmontage_job_commands (job_id)
    WHERE status IN ('pending', 'processing');
