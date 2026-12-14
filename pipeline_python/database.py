"""Track CERRA blocks, processing attempts, and stage events in PostgreSQL.

Marco Miani - The Cyprus Institute - 2026
"""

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


def require_recovery_schema(conn):
    """Stop before changing workflow state if an existing installation needs migration."""
    try:
        conn.execute("""
            SELECT request_fingerprint, retry_count, retry_at, last_submission_at
            FROM downloads LIMIT 0
        """).close()
        conn.execute('SELECT checkpoint, dispatch_after, hold_reason FROM blocks LIMIT 0').close()
    except psycopg.errors.UndefinedColumn as exc:
        raise RuntimeError('Apply recovery.sql before running the recovery pipeline') from exc


def close_interrupted_events(conn, block_id, reason):
    conn.execute("""
        UPDATE pipeline_events SET status='FAILED', completed_at=NOW(),
            duration_seconds=EXTRACT(EPOCH FROM NOW()-started_at), error_message=%s
        WHERE block_id=%s AND status IN ('STARTED', 'RUNNING')
    """, (reason, block_id))


def test_connection():
    """Print the active database and role to verify connectivity."""
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(), current_user")
            print(cur.fetchone())

def register_block(start_date, end_date):
    """Insert an inclusive date block if it is not already registered."""
    # The date pair is unique, so reinitialization can reuse an existing row.
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO blocks (start_date, end_date)
                VALUES (%s, %s)
                ON CONFLICT (start_date, end_date) DO NOTHING
            """, (start_date, end_date))


def get_blocks():
    """Fetch the registered blocks and their workflow status."""
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT * FROM blocks
                ORDER BY start_date
            """)
            return cur.fetchall()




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


def log_event(block_id, step, status, message=None,
              variable=None, progress=None):

    """Insert a pipeline event with optional progress and job metadata."""
    job_id = os.getenv("SLURM_JOB_ID")

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO pipeline_events (
                    block_id, step, status, message,
                    variable, progress, slurm_job_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                RETURNING id
            """, (
                block_id, step, status, message,
                variable, progress, job_id
            ))
            return cur.fetchone()[0]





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





def start_block(block_id):
    """Start a download attempt and reset the block timing for that attempt."""
    # The status predicate gates the transition and the update increments attempts atomically.
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE blocks
                SET attempts = attempts + 1,
                    status = 'STARTING',
                    started_at = NOW(),
                    completed_at = NULL,
                    error_message = NULL,
                    slurm_job_id = COALESCE(%s, slurm_job_id)
                WHERE id = %s
                  AND status IN ('PENDING', 'FAILED')
                RETURNING attempts
            """, (os.getenv("SLURM_JOB_ID"), block_id))

            result = cur.fetchone()

            if result is None:
                raise RuntimeError("Block unavailable")

            return result[0]


def complete_block(block_id):
    """Mark the block completed and record its finish time."""
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE blocks
                SET status = 'COMPLETED',
                    completed_at = NOW(),
                    error_message = NULL
                WHERE id = %s
            """, (block_id,))



def get_next_block(max_attempts=3):
    """Fetch the newest pending or failed block below the attempt limit."""
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id, start_date, end_date, attempts
                FROM blocks
                WHERE status IN ('PENDING', 'FAILED')
                  AND attempts < %s
                ORDER BY start_date DESC, id DESC
                LIMIT 1
            """, (max_attempts,))

            return cur.fetchone()

# Show database connectivity and block status when run as a script.
if __name__ == "__main__":
    test_connection()
    print("Next block:", get_next_block())
    for block in get_blocks():
        print(block)
