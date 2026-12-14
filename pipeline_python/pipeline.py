"""Run the CERRA stages sequentially from the strongest verified checkpoint."""

import argparse
import json
import os

from psycopg import OperationalError

from cds_policy import CDSFailure, load_policy, validate_requests
from database import CONFIG, WORKER_LOCK, close_interrupted_events, connect, log_event, require_recovery_schema
from download_cerra import download_block, get_block, requests
from process_cerra import generate_grid, interpolate_block
from merge_cerra import merge_block, validate_temporal_settings
from validate_cerra import archive_block, verify_block
from cleanup_cerra import cleanup_block, clear_download_workspace
from recovery import CHECKPOINTS, cds_candidates, reconcile
from walltime import workload_signature


def hold_block(conn, config, block_id, reason):
    status = 'BLOCKED' if config['execution'].get('stop_on_failure', True) else 'PENDING'
    conn.execute("""
        UPDATE blocks SET status=%s, hold_reason=%s, error_message=%s WHERE id=%s
    """, (status, reason, reason, block_id))
    conn.execute("""
        INSERT INTO pipeline_events (block_id, step, status, error_message, slurm_job_id)
        SELECT id, 'PREFLIGHT', 'FAILED', %s, slurm_job_id FROM blocks WHERE id=%s
    """, (reason, block_id))
    conn.commit()


def run_pipeline(block_id, config, dry_run=False, *, download_only=False):
    with connect() as lock_conn:
        # Blocking acquisition allows a just-submitted worker to wait for dispatch to commit.
        require_recovery_schema(lock_conn)
        lock_conn.execute('SELECT pg_advisory_lock(%s::bigint)', (WORKER_LOCK,))
        lock_conn.commit()
        start, end, status, attempts = get_block(block_id)
        if status == 'COMPLETED':
            reconcile(lock_conn, config, block_id, start, end, status)
            return
        if status == 'BLOCKED':
            raise RuntimeError(f'Block {block_id} requires intervention')
        job_id = os.getenv('SLURM_JOB_ID')
        if not dry_run:
            close_interrupted_events(lock_conn, block_id, 'Worker interrupted before checkpoint')
        recorded, hold_reason, recorded_job = lock_conn.execute("""
            SELECT checkpoint, hold_reason, slurm_job_id FROM blocks WHERE id=%s
        """, (block_id,)).fetchone()
        if hold_reason:
            raise RuntimeError(f'Block {block_id} is held: {hold_reason}')
        counted = job_id is not None and int(job_id) == recorded_job
        try:
            validate_temporal_settings(config)
            generate_grid(config)
            if lock_conn.execute("""
                SELECT 1 FROM blocks WHERE id<>%s AND start_date<=%s AND end_date>=%s LIMIT 1
            """, (block_id, end, start)).fetchone():
                raise ValueError(f'Block {block_id} overlaps another registered block')
            checkpoint, missing = reconcile(lock_conn, config, block_id, start, end, status,
                                            apply=not dry_run)
            progressed = CHECKPOINTS.index(checkpoint) > CHECKPOINTS.index(recorded)
            if checkpoint != 'VALIDATED' and not progressed and (
                attempts + (not counted) > config['execution']['max_attempts']
            ):
                raise ValueError(f'Maximum worker attempts reached ({attempts})')
            if missing:
                dataset = config['cds']['dataset']
                validate_requests(dataset, list(requests(config, start, end)), load_policy())
                for key, _, state, deadline, _, _ in cds_candidates(lock_conn, block_id, dataset, missing):
                    if state == 'TERMINAL':
                        raise ValueError(f'{key}: terminal CDS failure')
                    if deadline:
                        raise CDSFailure(f'{key}: CDS retry deferred until {deadline}', 75, retry=True)
        except ValueError as exc:
            if not dry_run:
                hold_block(lock_conn, config, block_id, str(exc))
            raise
        clean_download = bool(missing) and not config['execution'].get('retain_failed_block_files', True)
        index = CHECKPOINTS.index(checkpoint)
        if download_only and index > 0:
            return
        if not dry_run:
            # Dispatch counts Slurm submissions, including failures before Python starts.
            if progressed:
                lock_conn.execute('UPDATE blocks SET attempts=%s WHERE id=%s', (int(counted), block_id))
            if job_id is None:
                lock_conn.execute('UPDATE blocks SET attempts=attempts+1 WHERE id=%s', (block_id,))
            else:
                lock_conn.execute('''
                    UPDATE blocks SET attempts=attempts+1, slurm_job_id=%s
                    WHERE id=%s AND slurm_job_id IS DISTINCT FROM %s
                ''', (int(job_id), block_id, int(job_id)))
            if clean_download:
                clear_download_workspace(block_id, config, start, end)
                lock_conn.execute("""
                    UPDATE downloads SET file_size=NULL,
                        status=CASE WHEN status IN ('COMPLETED', 'DELETED') THEN 'PENDING' ELSE status END
                    WHERE block_id=%s
                """, (block_id,))
            lock_conn.execute("""
                UPDATE blocks SET started_at=NOW(), completed_at=NULL, error_message=NULL, checkpoint=%s WHERE id=%s
            """, (checkpoint, block_id))
            lock_conn.commit()
            log_event(block_id, 'WALLTIME_WORKLOAD', 'COMPLETED', workload_signature(config))
        plan = [
            ('Download', lambda: download_block(block_id, config, missing_keys={key for key, _ in missing})),
            ('Interpolate', lambda: interpolate_block(config, block_id)),
            ('Merge and deaccumulate', lambda: merge_block(block_id, config)),
            ('Validate', lambda: verify_block(block_id, config)),
            ('Archive', lambda: archive_block(block_id, config)),
            ('Verify archive and clean', lambda: cleanup_block(block_id, config)),
        ]
        for stage, (name, action) in enumerate(plan[index:1 if download_only else None], index + 1):
            expected = CHECKPOINTS[stage]
            print(f'Block {block_id}: {name} -> {expected}', flush=True)
            if dry_run:
                continue
            lock_conn.execute('SELECT 1').close()
            lock_conn.commit()
            try:
                action()
            except CDSFailure as exc:
                if exc.retry:
                    # CDS has its own persistent attempt budget and next eligible time.
                    lock_conn.execute('UPDATE blocks SET attempts=GREATEST(0,attempts-1) WHERE id=%s',
                                      (block_id,))
                    lock_conn.commit()
                else:
                    terminal = lock_conn.execute(
                        "SELECT 1 FROM downloads WHERE block_id=%s AND status='TERMINAL' LIMIT 1",
                        (block_id,),
                    ).fetchone()
                    if terminal:
                        hold_block(lock_conn, config, block_id, str(exc))
                raise
            actual = get_block(block_id)[2]
            if actual != expected:
                raise RuntimeError(f'Expected {expected}, found {actual}')
            lock_conn.execute('UPDATE blocks SET checkpoint=%s, attempts=0 WHERE id=%s',
                              (expected, block_id))
            lock_conn.commit()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--block-id', type=int, required=True)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    try:
        run_pipeline(args.block_id, json.loads(CONFIG.read_text()), args.dry_run)
    except CDSFailure as exc:
        print(exc, flush=True)
        raise SystemExit(exc.exit_code) from None
    except OperationalError as exc:
        raise SystemExit(f'PostgreSQL operation failed: {exc}') from exc
