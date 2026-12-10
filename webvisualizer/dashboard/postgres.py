import os

import psycopg
from psycopg.rows import dict_row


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
        blocks = conn.execute("""
            SELECT id, start_date, end_date, end_date - start_date + 1 AS duration_days,
                   status, attempts, slurm_job_id,
                   started_at, completed_at, error_message
            FROM blocks ORDER BY start_date DESC, id DESC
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
                   avg(duration_seconds) AS average_seconds
            FROM pipeline_events GROUP BY step, status ORDER BY step, status
        """).fetchall()
    return dict(blocks=blocks, outputs=outputs, downloads=downloads, stages=stages)
