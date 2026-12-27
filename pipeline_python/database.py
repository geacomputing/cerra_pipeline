"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Track CERRA blocks, processing attempts, and stage events in PostgreSQL.

import json
import os
from pathlib import Path

import psycopg

CONFIG = Path(__file__).resolve().parents[1] / "config.json"
DISPATCH_LOCK = -20261208
# Held for the entire worker run, including CDS polling and transfer.
WORKER_LOCK = -20261209


def connect():
    """Open a connection using JSON defaults and standard PostgreSQL overrides."""
    settings = json.loads(CONFIG.read_text())["database"]
    env_names = {
        "host": "PGHOST",
        "port": "PGPORT",
        "dbname": "PGDATABASE",
        "user": "PGUSER",
        "connect_timeout": "PGCONNECT_TIMEOUT",
    }
    # With no configured or environment user, libpq uses the current OS user.
    # Credentials are read by libpq from its usual sources, including .pgpass.
    options = {
        key: os.environ.get(env_name, settings.get(key))
        for key, env_name in env_names.items()
    }
    return psycopg.connect(**{key: value for key, value in options.items() if value is not None})


def close_interrupted_events(conn, block_id, reason):
    conn.execute("""
        UPDATE pipeline_events SET status='FAILED', completed_at=NOW(),
            duration_seconds=EXTRACT(EPOCH FROM NOW()-started_at), error_message=%s
        WHERE block_id=%s AND status IN ('STARTED', 'RUNNING')
    """, (reason, block_id))


def update_block_status(block_id, status, error_message=None):
    """Set a block status and its associated error message."""
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE blocks
                SET status = %s,
                    error_message = %s
                WHERE id = %s
            """, (status, error_message, block_id))


def start_step(block_id, step):
    """Update the block state and create a timestamped stage event."""
    # Keep the state transition and event insert in the same transaction.
    job_id = os.getenv("SLURM_JOB_ID")

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE blocks
                SET status = %s,
                    started_at = COALESCE(started_at, NOW()),
                    slurm_job_id = COALESCE(%s, slurm_job_id)
                WHERE id = %s
            """, (step, job_id, block_id))

            cur.execute("""
                INSERT INTO pipeline_events (
                    block_id, step, status, slurm_job_id, attempt
                )
                SELECT id, %s, 'STARTED', %s, GREATEST(attempts, 1)
                FROM blocks WHERE id = %s
                RETURNING id
            """, (step, job_id, block_id))

            return cur.fetchone()[0]


def complete_step(event_id):
    """Mark a stage successful and store its elapsed time."""
    # Derive duration from database timestamps so all workers use the same clock.
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE pipeline_events
                SET status = 'COMPLETED',
                    completed_at = NOW(),
                    progress = 100,
                    duration_seconds =
                        EXTRACT(EPOCH FROM NOW() - started_at)
                WHERE id = %s
            """, (event_id,))


def fail_step(event_id, error):
    """Record the failure and elapsed time on the stage and mark its block failed."""
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE pipeline_events
                SET status = 'FAILED',
                    completed_at = NOW(),
                    error_message = %s,
                    duration_seconds =
                        EXTRACT(EPOCH FROM NOW() - started_at)
                WHERE id = %s
                RETURNING block_id
            """, (str(error), event_id))

            # Use the event’s owning block ID to propagate the failure.
            block_id = cur.fetchone()[0]

            cur.execute("""
                UPDATE blocks
                SET status = 'FAILED',
                    error_message = %s
                WHERE id = %s
            """, (str(error), block_id))
