"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

import json
import os
from pathlib import Path

import psycopg
from psycopg.rows import dict_row


BLOCK_TIMING = (Path(__file__).resolve().parents[2] / "pipeline_python/block_timing.sql").read_text()


def read_pipeline(settings):
    """Read a consistent snapshot using an explicitly read-only transaction."""
    variables = {"host": "PGHOST", "port": "PGPORT", "dbname": "PGDATABASE", "user": "PGUSER"}
    options = {
        key: os.environ.get(variable, settings.get(key))
        for key, variable in variables.items()
    }
    options = {key: value for key, value in options.items() if value is not None}
    timeout = int(os.environ.get("PGCONNECT_TIMEOUT", settings.get("connect_timeout", 5)))
    with psycopg.connect(**options, connect_timeout=timeout, row_factory=dict_row) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        conn.execute("SET LOCAL statement_timeout = '4s'")
        blocks = conn.execute(f"""
            SELECT id, start_date, end_date, end_date - start_date + 1 AS duration_days,
                   status, attempts, slurm_job_id,
                   started_at, completed_at, error_message,
                   checkpoint, dispatch_after, hold_reason,
                   b.status = 'COMPLETED' AND EXISTS (
                       SELECT 1 FROM pipeline_events e
                       WHERE e.block_id = b.id AND e.step = 'CLEANING'
                         AND e.status = 'COMPLETED'
                         AND e.message LIKE 'Offline archive and cleanup verified; SHA-256 %'
                   ) AS completed_offline,
                   timing.open_step_seconds, timing.stage_seconds, timing.failed_stage_seconds, timing.cds_failures
            FROM blocks b
            LEFT JOIN LATERAL (
                {BLOCK_TIMING}
            ) timing ON true
            ORDER BY b.start_date DESC, b.id DESC
        """).fetchall()
        outputs = conn.execute("""
            SELECT count(*) AS files, COALESCE(sum(o.file_size), 0)::bigint AS bytes,
                   COALESCE(sum(b.end_date - b.start_date + 1), 0) AS days
            FROM outputs o JOIN blocks b ON b.id = o.block_id
            WHERE o.validated
        """).fetchone()
        downloads = conn.execute("""
            SELECT count(*) FILTER (WHERE status = 'COMPLETED') AS retained_files,
                   COALESCE(sum(file_size) FILTER (WHERE status = 'COMPLETED'), 0)::bigint AS retained_bytes,
                   count(*) FILTER (WHERE status = 'DELETED') AS deleted_files
            FROM downloads
        """).fetchone()
        stages = conn.execute("""
            SELECT step, status, count(*) AS count,
                   avg(duration_seconds) AS average_seconds,
                   sum(CASE WHEN step='CDS_TRANSFER' THEN (message::jsonb->>'bytes')::bigint END)
                       AS transfer_bytes
            FROM pipeline_events GROUP BY step, status ORDER BY step, status
        """).fetchall()
        allocations = conn.execute("""
            SELECT DISTINCT block_id, slurm_job_id FROM pipeline_events
            WHERE step IN ('SLURM_SUBMITTED','SLURM_TIMEOUT') AND slurm_job_id IS NOT NULL
            UNION
            SELECT id, slurm_job_id FROM blocks WHERE slurm_job_id IS NOT NULL
            ORDER BY slurm_job_id DESC
        """).fetchall()
        requests = conn.execute("""
            SELECT d.block_id, d.product_type AS request_key, d.cds_request_id, d.status,
                   (to_jsonb(d)->>'retry_at')::timestamptz AS retry_at,
                   COALESCE((to_jsonb(d)->>'retry_count')::integer, 0) AS retry_count,
                   e.message AS latest_error
            FROM downloads d JOIN blocks b ON b.id=d.block_id
            LEFT JOIN LATERAL (
                SELECT message FROM pipeline_events
                WHERE block_id=d.block_id AND step='CDS_ERROR' AND variable=d.product_type
                ORDER BY id DESC LIMIT 1
            ) e ON true
            WHERE b.status <> 'COMPLETED'
            ORDER BY b.start_date DESC, d.id DESC
        """).fetchall()
        recovery = conn.execute("""
            SELECT block_id, step, status, slurm_job_id, started_at,
                   COALESCE(error_message, message) AS message
            FROM pipeline_events
            WHERE step IN ('RECONCILING','PREFLIGHT','SLURM_TIMEOUT')
            ORDER BY id DESC LIMIT 20
        """).fetchall()
    for request in requests:
        request['latest_error'] = cds_error(request['latest_error'])
    return dict(blocks=blocks, outputs=outputs, downloads=downloads, stages=stages,
                requests=requests, recovery=recovery, allocations=allocations)


def cds_error(message):
    if not message:
        return None
    try:
        details = json.loads(message)
    except ValueError:
        return None
    if not isinstance(details, dict):
        return None
    return {key: details.get(key) for key in
            ('description', 'operation', 'http_status', 'recovery_strategy', 'diagnostic')}
