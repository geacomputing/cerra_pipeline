-- Initialize the CERRA tables in an empty PostgreSQL database.
-- Marco Miani - The Cyprus Institute - 2026
BEGIN;

-- A date range identifies a block. Keep its current state and latest job ID here.
CREATE TABLE blocks (
    id bigserial PRIMARY KEY,
    start_date date NOT NULL,
    end_date date NOT NULL CHECK (end_date >= start_date),
    status text NOT NULL DEFAULT 'PENDING',
    attempts integer NOT NULL DEFAULT 0,
    started_at timestamptz,
    completed_at timestamptz,
    slurm_job_id bigint,
    error_message text,
    checkpoint text NOT NULL DEFAULT 'PENDING',
    dispatch_after timestamptz,
    hold_reason text,
    UNIQUE (start_date, end_date)
);

-- One row per CDS request within a block, including its local GRIB destination.
CREATE TABLE downloads (
    id bigserial PRIMARY KEY,
    block_id bigint NOT NULL REFERENCES blocks (id),
    product_type text NOT NULL,
    cds_request_id text,
    request_fingerprint text,
    retry_count integer NOT NULL DEFAULT 0,
    retry_at timestamptz,
    last_submission_at timestamptz,
    file_path text,
    file_size bigint,
    status text NOT NULL DEFAULT 'PENDING',
    UNIQUE (block_id, product_type)
);

-- Published files carry validation metadata and a checksum for safe cleanup.
CREATE TABLE outputs (
    id bigserial PRIMARY KEY,
    block_id bigint NOT NULL REFERENCES blocks (id),
    file_path text NOT NULL UNIQUE,
    file_size bigint NOT NULL,
    validated boolean NOT NULL DEFAULT false,
    checksum text
);

-- Stage history tracks attempts, timing, and Slurm job IDs separately from block state.
CREATE TABLE pipeline_events (
    id bigserial PRIMARY KEY,
    block_id bigint NOT NULL REFERENCES blocks (id),
    step text NOT NULL,
    status text NOT NULL CHECK (status IN ('STARTED', 'RUNNING', 'COMPLETED', 'FAILED')),
    variable text,
    progress numeric(5,2) CHECK (progress BETWEEN 0 AND 100),
    attempt integer NOT NULL DEFAULT 1,
    slurm_job_id bigint,
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    duration_seconds double precision,
    message text,
    error_message text
);

-- Support lookups by block and scans ordered by event start time.
CREATE INDEX idx_events_block ON pipeline_events (block_id);
CREATE INDEX idx_events_started ON pipeline_events (started_at);

COMMIT;
