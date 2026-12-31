"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Process one queued month. The timer retries unfinished work indefinitely.

import argparse
import json
import os

from database import CONFIG, WORKER_LOCK, close_interrupted_events, connect
from download_cerra import download_block
from process_cerra import crop_block
from merge_cerra import merge_block
from validate_cerra import verify_block, archive_block
from cleanup_cerra import cleanup_block
from memory_monitor import MemoryMonitor, REPORT_NAME


def run_pipeline(block_id, config):
    with connect() as db:
        db.autocommit = True
        if not db.execute('SELECT pg_try_advisory_lock(%s::bigint)', (WORKER_LOCK,)).fetchone()[0]:
            raise RuntimeError('Another worker holds the queue')
        status, job, start, end = db.execute('SELECT status, slurm_job_id, start_date, end_date FROM blocks WHERE id=%s',
                                 (block_id,)).fetchone()
        if status in ('COMPLETED', 'BLOCKED'):
            return
        if os.getenv('SLURM_JOB_ID') and str(job) != os.environ['SLURM_JOB_ID']:
            raise RuntimeError('Stale Slurm allocation')
        close_interrupted_events(db, block_id, 'Previous worker stopped')
        root = (CONFIG.parent / config['paths']['root']).resolve()
        report = root / config['paths']['logs'] / REPORT_NAME
        with MemoryMonitor(report, config, block_id, os.getenv('SLURM_JOB_ID'), start, end):
            try:
                if status not in ('VALIDATED', 'CLEANING'):
                    reference = download_block(block_id, config)
                    crop_block(config, block_id)
                    merge_block(block_id, config)
                    verify_block(block_id, config, reference)
                    archive_block(block_id, config)
                cleanup_block(block_id, config)
            except Exception as exc:
                db.execute("""UPDATE blocks SET status='PENDING', error_message=%s,
                           dispatch_after=now()+%s*interval '1 second' WHERE id=%s""",
                           (str(exc)[:1000], config['execution']['retry_delay_seconds'], block_id))
                raise


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--block-id', required=True, type=int)
    run_pipeline(parser.parse_args().block_id, json.loads(CONFIG.read_text()))
