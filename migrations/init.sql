-- Distributed Task Scheduler - Database Schema
-- PostgreSQL initialization script

-- Create custom ENUM type for job status
CREATE TYPE job_status AS ENUM (
    'PENDING',
    'RUNNING',
    'COMPLETED',
    'FAILED',
    'DEAD'
);

-- Main jobs table
CREATE TABLE IF NOT EXISTS jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key   VARCHAR(255) UNIQUE,
    job_type          VARCHAR(100) NOT NULL,
    payload           JSONB NOT NULL DEFAULT '{}',
    status            job_status NOT NULL DEFAULT 'PENDING',
    priority          INTEGER NOT NULL DEFAULT 0,
    retry_count       INTEGER NOT NULL DEFAULT 0,
    max_retries       INTEGER NOT NULL DEFAULT 3,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at        TIMESTAMPTZ,
    completed_at      TIMESTAMPTZ,
    error_message     TEXT,
    result            JSONB,
    worker_id         VARCHAR(255)
);

-- Index for fast status filtering (used in GET /jobs?status=...)
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);

-- Index for idempotency key lookups
CREATE INDEX IF NOT EXISTS idx_jobs_idempotency_key ON jobs(idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- Index for worker reaper: find stuck RUNNING jobs
CREATE INDEX IF NOT EXISTS idx_jobs_running_started ON jobs(started_at)
    WHERE status = 'RUNNING';

-- Index for created_at ordering (pagination)
CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs(created_at DESC);

-- Trigger to auto-update updated_at on every row update
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trigger_jobs_updated_at
    BEFORE UPDATE ON jobs
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
