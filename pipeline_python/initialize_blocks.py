"""Generate and register inclusive CERRA date blocks from the pipeline configuration.

Marco Miani - The Cyprus Institute - 2026
"""

import json
import argparse
from pathlib import Path
from datetime import date, timedelta
from dateutil.relativedelta import relativedelta

from database import DISPATCH_LOCK, WORKER_LOCK, connect
from download_cerra import download_folder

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


def uncovered(start, end, reserved):
    """Subtract preserved inclusive ranges from one calendar block."""
    for left, right in reserved:
        if right < start:
            continue
        if left > end:
            break
        if start < left:
            yield start, left - timedelta(days=1)
        start = max(start, right + timedelta(days=1))
        if start > end:
            return
    yield start, end


def register_plan(conn, config, *, migrate=False, apply=False):
    """Replace only pristine pending rows and fill gaps around preserved work."""
    for key in (DISPATCH_LOCK, WORKER_LOCK):
        if not conn.execute('SELECT pg_try_advisory_xact_lock(%s::bigint)', (key,)).fetchone()[0]:
            raise RuntimeError('Dispatcher or worker is active')
    conn.execute('LOCK TABLE blocks IN SHARE ROW EXCLUSIVE MODE')
    existing = conn.execute("""
        SELECT b.id, start_date, end_date,
               status='PENDING' AND attempts=0 AND started_at IS NULL AND slurm_job_id IS NULL
                 AND NOT EXISTS (SELECT 1 FROM downloads WHERE block_id=b.id)
                 AND NOT EXISTS (SELECT 1 FROM outputs WHERE block_id=b.id)
                 AND NOT EXISTS (SELECT 1 FROM pipeline_events WHERE block_id=b.id)
        FROM blocks b ORDER BY start_date, end_date
    """).fetchall()
    root = (CONFIG_PATH.parent / config['paths']['root']).resolve()
    desired = list(generate_blocks(config))
    retained, replaceable = [], {}
    for block_id, start, end, pristine in existing:
        staged = root / config['paths']['temporary'] / f'block_{block_id:06d}'
        archive = root / config['paths']['output'] / f'cerra_{start:%Y%m%d}_{end:%Y%m%d}.nc'
        within_plan = desired and desired[0][0] <= start <= end <= desired[-1][1]
        has_files = any(p.exists() or p.is_symlink() for p in (archive, archive.with_suffix('.part.nc')))
        for directory in (staged, download_folder(config, block_id)):
            has_files |= directory.is_symlink() or (directory.exists() and any(directory.iterdir()))
        if migrate and within_plan and pristine and not has_files:
            replaceable[start, end] = block_id
        else:
            retained.append((start, end))
    if any(end >= next_start for (_, end), (next_start, _) in zip(retained, retained[1:])):
        raise ValueError('Preserved blocks overlap; resolve existing coverage before migration')
    gaps = [gap for start, end in desired for gap in uncovered(start, end, retained)]
    stale = [(dates, block_id) for dates, block_id in replaceable.items() if dates not in gaps]
    for dates, block_id in stale:
        print(f'Replace pristine block {block_id} {dates[0]} -> {dates[1]}')
        if apply:
            conn.execute('DELETE FROM blocks WHERE id=%s', (block_id,))
    for start, end in gaps:
        if (start, end) not in replaceable:
            print(f'Register {start} -> {end}')
            if apply:
                conn.execute('INSERT INTO blocks (start_date, end_date) VALUES (%s, %s)', (start, end))
    print(f'{len(retained)} preserved blocks, {len(stale)} replaced, {len(gaps)} planned gaps')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--migrate-pending', action='store_true',
                        help='Replace pristine weekly blocks after preserving tracked work')
    args = parser.parse_args()
    config = json.loads(CONFIG_PATH.read_text())
    if args.apply or args.migrate_pending:
        with connect() as conn:
            register_plan(conn, config, migrate=args.migrate_pending, apply=args.apply)
    else:
        for i, (start, end) in enumerate(generate_blocks(config), 1):
            print(f'Block {i:04d} {start} -> {end}')


if __name__ == '__main__':
    main()
