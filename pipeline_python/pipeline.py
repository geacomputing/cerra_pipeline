"""Run the CERRA stages for a block and resume from a recorded checkpoint.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import json
from pathlib import Path

from psycopg import OperationalError

from database import connect, log_event
from download_cerra import download_block, get_block
from process_cerra import interpolate_block
from merge_cerra import merge_block
from validate_cerra import validate_block
from cleanup_cerra import cleanup_block
from walltime import workload_signature

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'


def run_pipeline(block_id, config, dry_run=False):
    # Session-level lock protects against another pipeline.py for the same block.
    # Standalone scripts do not acquire this lock.
    """Lock the block and preview or run its remaining stages in order."""
    with connect() as lock_conn:
        if not lock_conn.execute('SELECT pg_try_advisory_lock(%s::bigint)', (block_id,)).fetchone()[0]:
            raise RuntimeError(f'Block {block_id} already locked')
        # End the transaction while retaining the session-level advisory lock.
        lock_conn.commit()
        status = get_block(block_id)[2]
        # Map persisted checkpoints to offsets in the ordered stage plan.
        stages = {
            'PENDING': 0, 'DOWNLOADED': 1,
            'INTERPOLATED': 2, 'MERGED': 3, 'VALIDATED': 4,
            'COMPLETED': 5,
        }
        if status == 'FAILED':
            # Never restart blindly: cleanup may already have removed GRIBs.
            raise RuntimeError('FAILED block requires reconciliation before retry')
        if status not in stages:
            raise RuntimeError(f'Block {block_id} is in active or unknown state: {status}')
        # Tag full runs so future estimates can match their worker and data settings.
        if status == 'PENDING' and not dry_run:
            log_event(block_id, 'WALLTIME_WORKLOAD', 'COMPLETED', workload_signature(config))
        # Each recorded checkpoint indexes the first stage that still needs to run.
        plan = [
            ('Download', lambda: download_block(block_id, config), 'DOWNLOADED'),
            ('Interpolate', lambda: interpolate_block(config, block_id), 'INTERPOLATED'),
            ('Merge', lambda: merge_block(block_id, config), 'MERGED'),
            ('Validate', lambda: validate_block(block_id, config), 'VALIDATED'),
            ('Cleanup', lambda: cleanup_block(block_id, config), 'COMPLETED'),
        ]
        # Verify each recorded transition before proceeding to the next stage.
        for name, action, expected in plan[stages[status]:]:
            print(f'Block {block_id}: {name} -> {expected}', flush=True)
            if not dry_run:
                # Verify the original lock session still exists before each stage.
                lock_conn.execute("SELECT 1").close()
                lock_conn.commit()
                action()
                actual = get_block(block_id)[2]
                if actual != expected:
                    raise RuntimeError(f'Expected {expected}, found {actual}')
        if not dry_run:
            print(f'Final state: {get_block(block_id)[2]}', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--block-id', type=int, required=True)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    try:
        run_pipeline(args.block_id, json.loads(CONFIG.read_text()), args.dry_run)
    except OperationalError as exc:
        raise SystemExit(
            "PostgreSQL operation failed. Check that the configured server is running and reachable.\n"
            f"{exc}"
        ) from exc
