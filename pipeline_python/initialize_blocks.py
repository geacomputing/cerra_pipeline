"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Generate and register inclusive CERRA date blocks from the pipeline configuration.

import json
import argparse
from pathlib import Path
from datetime import date, timedelta
from dateutil.relativedelta import relativedelta

from database import DISPATCH_LOCK, WORKER_LOCK, connect

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config.json"


def generate_blocks(config):
    """Yield date ranges capped at the configured end of the period."""
    period = config["period"]

    # Convert the JSON dates before performing calendar arithmetic.
    start = date.fromisoformat(period["start_date"])
    end = date.fromisoformat(period["end_date"])
    size = period["block_size"]
    unit = period["block_unit"]

    # Reject invalid sizes and unsupported calendar units before generating ranges.
    if size <= 0 or start > end:
        raise ValueError("Invalid period configuration")

    if unit not in ("days", "weeks", "months"):
        raise ValueError(f"Invalid block unit: {unit}")

    # Convert an exclusive end date to the inclusive convention used by the database.
    if not period["end_date_inclusive"]:
        end -= timedelta(days=1)

    # Use calendar intervals so month-sized blocks follow actual month boundaries.
    delta = relativedelta(**{unit: size})

    while start <= end:
        anchor = start.replace(day=1) if unit == 'months' else start
        next_start = anchor + delta
        # The next block starts on the day after this inclusive end.
        block_end = min(next_start - timedelta(days=1), end)

        yield start, block_end

        start = next_start


def register(config):
    """Enqueue new dates without replacing existing work."""
    with connect() as db:
        for lock in (DISPATCH_LOCK, WORKER_LOCK):
            if not db.execute('SELECT pg_try_advisory_xact_lock(%s::bigint)', (lock,)).fetchone()[0]:
                raise RuntimeError('Dispatcher or worker is active')
        for start, end in generate_blocks(config):
            overlap = db.execute("""SELECT start_date, end_date FROM blocks
                WHERE start_date<=%s AND end_date>=%s""", (end, start)).fetchall()
            if overlap == [(start, end)]:
                continue
            if overlap:
                raise ValueError(f'Overlapping queued dates: {overlap}')
            db.execute('INSERT INTO blocks(start_date,end_date) VALUES (%s,%s)', (start, end))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    config = json.loads(CONFIG_PATH.read_text())
    if parser.parse_args().apply:
        register(config)
    else:
        for start, end in generate_blocks(config):
            print(start, end)
