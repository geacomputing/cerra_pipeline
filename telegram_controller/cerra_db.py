"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Read-only queries for the CERRA schema. Import the pipeline's connection settings.

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys

from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline_python"))
from database import CONFIG, connect

BLOCK_TIMING = (ROOT / "pipeline_python/block_timing.sql").read_text()
DOWNLOAD_NAME = re.compile(r"(?:[a-z][a-z0-9_]{0,100}|\d{1,18})(?:\.grib)?\Z")
ARCHIVE_NAME = re.compile(r"cerra_\d{8}_\d{8}\.nc\Z")
UPLOAD_LIMIT = 49_000_000


class UserError(ValueError):
    """An error safe to return to the authorized user."""


def configuration():
    return json.loads(CONFIG.read_text())


@contextmanager
def reader():
    with connect() as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        connection.execute("SET LOCAL statement_timeout = '4s'")
        with connection.cursor(row_factory=dict_row) as cursor:
            yield cursor


def snapshot(*, include_stages=False):
    with reader() as cursor:
        blocks = cursor.execute(f"""
            SELECT b.id, b.start_date, b.end_date, b.status, b.checkpoint,
                   b.slurm_job_id, b.hold_reason, timing.*,
                   b.attempts AS submissions,
                   GREATEST(b.dispatch_after, d.retry_at) AS eligible_at,
                   e.step, e.status AS event_status, e.started_at AS event_at
            FROM blocks b
            LEFT JOIN LATERAL ({BLOCK_TIMING}) timing ON true
            LEFT JOIN LATERAL (
                SELECT max(retry_at) AS retry_at FROM downloads WHERE block_id=b.id
            ) d ON true
            LEFT JOIN LATERAL (
                SELECT step, status, started_at FROM pipeline_events
                WHERE block_id=b.id ORDER BY started_at DESC, id DESC LIMIT 1
            ) e ON true
            ORDER BY b.start_date DESC, b.id DESC
        """).fetchall()
        outputs = cursor.execute("""
            SELECT count(*) AS files, COALESCE(sum(o.file_size), 0) AS bytes
            FROM outputs o JOIN blocks b ON b.id=o.block_id
            WHERE o.validated AND b.status='COMPLETED'
        """).fetchone()
        stages = []
        if include_stages:
            stages = cursor.execute("""
                SELECT step, status, count(*) AS samples, avg(duration_seconds) AS seconds
                FROM pipeline_events
                WHERE step NOT IN ('SLURM_SUBMITTED', 'WALLTIME_WORKLOAD', 'RECONCILING')
                GROUP BY step, status ORDER BY step, status
            """).fetchall()
    return blocks, outputs, stages


DOWNLOAD_FIELDS = """
    SELECT d.id, d.block_id, d.product_type, d.status, d.file_size, d.retry_count, d.retry_at, d.cds_request_id
    FROM downloads d
"""


def downloads():
    with reader() as cursor:
        return cursor.execute(DOWNLOAD_FIELDS + """
            ORDER BY COALESCE(d.last_submission_at, '-infinity') DESC, d.id DESC LIMIT 12
        """).fetchall()


def download(name):
    if not DOWNLOAD_NAME.fullmatch(name):
        raise UserError("Use a download ID, product key, or GRIB basename.")
    key = name.removesuffix(".grib")
    with reader() as cursor:
        matches = cursor.execute(DOWNLOAD_FIELDS + """
            WHERE d.id::text=%s OR d.product_type=%s ORDER BY d.id DESC LIMIT 2
        """, (key, key)).fetchall()
        if len(matches) != 1:
            raise UserError("Download not found or ambiguous. Use the ID from /downloads.")
        row = matches[0]
        kind = re.sub(r"_\d{8}_\d{8}$", "", row["product_type"]).upper()
        events = cursor.execute("""
            SELECT step, status, started_at, variable, message
            FROM pipeline_events
            WHERE block_id=%s AND (
                variable=%s OR step=%s)
            ORDER BY started_at DESC, id DESC LIMIT 15
        """, (row["block_id"], row["product_type"], f"DOWNLOADING_{kind}")).fetchall()
    return row, events


def errors():
    with reader() as cursor:
        return cursor.execute("""
            SELECT block_id, step, status, started_at, variable, message
            FROM pipeline_events WHERE status='FAILED'
            ORDER BY started_at DESC, id DESC LIMIT 15
        """).fetchall()


def output_path(config):
    return ROOT / config["paths"]["root"] / config["paths"]["output"]


@contextmanager
def completed_file(name):
    if not ARCHIVE_NAME.fullmatch(name):
        raise UserError("Use a completed CERRA NetCDF basename, such as cerra_20260801_20260831.nc.")
    directory = output_path(configuration()).resolve()
    with reader() as cursor:
        entry = cursor.execute("""
            SELECT o.file_size, o.checksum FROM outputs o JOIN blocks b ON b.id=o.block_id
            WHERE o.file_path=%s AND o.validated AND b.status='COMPLETED'
        """, (str(directory / name),)).fetchone()
    if entry is None:
        raise UserError("No completed, validated output with that name.")
    if entry["file_size"] > UPLOAD_LIMIT:
        raise UserError("This archive exceeds the Telegram upload limit. Retrieve it from CERRA storage.")
    # Pin the configured directory and reject symlinks and special files.
    directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
        except OSError:
            raise UserError("The completed file is unavailable.") from None
        with os.fdopen(fd, "rb") as stream:
            metadata = os.fstat(stream.fileno())
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_size != entry["file_size"]:
                raise UserError("The archive does not match its stored size.")
            if not entry["checksum"] or hashlib.file_digest(stream, "sha256").hexdigest() != entry["checksum"]:
                raise UserError("The archive does not match its stored checksum.")
            stream.seek(0)
            yield stream
    finally:
        os.close(directory_fd)


def download_page(page, limit):
    with reader() as cursor:
        count = cursor.execute("SELECT count(*) AS n FROM downloads").fetchone()["n"]
        pages = max(1, (count + limit - 1) // limit)
        page = min(page, pages)
        rows = cursor.execute(DOWNLOAD_FIELDS + """
            ORDER BY (d.status='COMPLETED'), d.block_id DESC, d.id DESC
            LIMIT %s OFFSET %s
        """, (limit, (page - 1) * limit)).fetchall()
    return rows, page, pages
