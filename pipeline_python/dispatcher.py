"""Check Slurm health and submit the next eligible CERRA block.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import getpass
import json
import shlex
import subprocess
from collections import Counter
from pathlib import Path

from psycopg import OperationalError

from database import DISPATCH_LOCK, WORKER_LOCK, close_interrupted_events, connect, require_recovery_schema
from walltime import estimate_walltime

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'
JOB_NAME = 'cerra_pipeline'
ACTIVE = {'PENDING', 'RUNNING', 'CONFIGURING', 'COMPLETING', 'SUSPENDED', 'RESIZING',
          'REQUEUED', 'REQUEUE_FED', 'REQUEUE_HOLD', 'SIGNALING', 'STAGE_OUT', 'STOPPED'}


def check_slurm_health(partition):
    """Raise an error if the controller or requested partition cannot schedule jobs."""
    # Ask Slurm whether a controller can respond before inspecting the requested partition.
    controller = subprocess.check_output(
        ['scontrol', 'ping'], text=True, timeout=15
    ).strip()
    print(controller)
    if not any(line.endswith(' is UP') for line in controller.splitlines()):
        raise RuntimeError('No Slurm controller reported UP')

    # Request one row per node so the summary can distinguish healthy and unavailable nodes.
    nodes = subprocess.check_output(
        ['sinfo', '-h', '-N', '-p', partition, '-o', '%a|%T|%N'],
        text=True,
        timeout=15,
    )
    states = Counter()
    for row in nodes.splitlines():
        availability, state, _ = row.split('|')
        if availability == 'up':
            states[state] += 1
    if not states:
        raise RuntimeError(f'Slurm partition {partition} is unavailable or has no nodes')

    summary = ', '.join(f'{state}={count}' for state, count in sorted(states.items()))
    print(f'Slurm partition {partition}: {summary}')
    # Busy, healthy nodes can still run queued jobs. A powered-down idle node
    # can also be eligible if Slurm resumes it on demand.
    if states.keys().isdisjoint({'idle', 'idle~', 'mixed', 'allocated', 'completing'}):
        raise RuntimeError(f'No schedulable nodes reported in Slurm partition {partition}')


def previous_job_state(job_id):
    """Read the allocation state, excluding batch and individual step states."""
    if job_id is None:
        return None
    rows = subprocess.check_output(
        ['sacct', '-n', '-X', '-P', '-j', str(job_id), '--format=JobIDRaw,State'],
        text=True, timeout=15,
    )
    for row in rows.splitlines():
        ident, state = row.split('|')
        if ident == str(job_id):
            return state.split()[0].rstrip('+')
    return None


def dispatch(config, dry_run=False):
    """Preview or submit the next eligible block under the dispatcher lock."""
    root = (CONFIG.parent / config['paths']['root']).resolve()
    slurm = config['slurm']
    stop_on_failure = config['execution'].get('stop_on_failure', True)
    if slurm['parallel_blocks'] != 1:
        raise RuntimeError('Only sequential execution is supported')
    with connect() as conn:
        if not conn.execute('SELECT pg_try_advisory_lock(%s::bigint)', (DISPATCH_LOCK,)).fetchone()[0]:
            print('Another dispatcher is active')
            return
        queue = subprocess.check_output(
            ['squeue', '-h', '-u', getpass.getuser(), '-n', JOB_NAME, '-o', '%i %T'],
            text=True, timeout=15,
        ).strip()
        if queue:
            print('Submission skipped. Existing CERRA jobs (ID and Slurm state):\n' + queue)
            return
        if not conn.execute('SELECT pg_try_advisory_lock(%s::bigint)', (WORKER_LOCK,)).fetchone()[0]:
            print('Another CERRA worker is active')
            return
        require_recovery_schema(conn)
        if not stop_on_failure and not dry_run:
            conn.execute("""
                UPDATE blocks SET status='PENDING',
                    hold_reason=COALESCE(hold_reason, error_message, 'Block requires intervention')
                WHERE status='BLOCKED'
            """)
        blocks = conn.execute("""
            SELECT b.id, b.start_date, b.end_date, b.slurm_job_id, b.checkpoint, b.attempts, b.status,
                   COALESCE(b.hold_reason, CASE WHEN b.status='BLOCKED'
                       THEN COALESCE(b.error_message, 'Block requires intervention') END),
                   GREATEST(b.dispatch_after, cds.retry_at) AS eligible_at,
                   GREATEST(b.dispatch_after, cds.retry_at) > NOW() AS waiting
            FROM blocks b
            LEFT JOIN LATERAL (
                SELECT max(retry_at) AS retry_at FROM downloads WHERE block_id=b.id
            ) cds ON true
            WHERE b.status <> 'COMPLETED'
            ORDER BY b.start_date DESC, b.id DESC
        """).fetchall()
        if not blocks:
            print('All blocks completed')
            return
        for block_id, start, end, job_id, checkpoint, attempts, status, hold_reason, eligible_at, waiting in blocks:
            if hold_reason or waiting:
                if hold_reason:
                    print(f'Block {block_id} held: {hold_reason}')
                else:
                    print(f'Block {block_id}: retry deferred until {eligible_at}')
                if stop_on_failure:
                    return
                continue
            prior_state = previous_job_state(job_id)
            if prior_state in ACTIVE:
                print(f'Slurm job {job_id} is {prior_state}')
                return
            if attempts >= config['execution']['max_attempts'] and checkpoint != 'VALIDATED':
                reason = f'Maximum worker attempts reached ({attempts})'
                if not dry_run:
                    conn.execute("""
                        UPDATE blocks SET status=%s, hold_reason=%s, error_message=%s WHERE id=%s
                    """, ('BLOCKED' if stop_on_failure else 'PENDING', reason, reason, block_id))
                print(f'Block {block_id} held: {reason}')
                if stop_on_failure:
                    return
                continue
            if not dry_run:
                close_interrupted_events(conn, block_id, 'Previous Slurm allocation ended')
                if prior_state == 'TIMEOUT':
                    conn.execute("""
                        INSERT INTO pipeline_events (block_id, step, status, slurm_job_id, message)
                        SELECT %s, 'SLURM_TIMEOUT', 'FAILED', %s, %s WHERE NOT EXISTS (
                            SELECT 1 FROM pipeline_events
                            WHERE block_id=%s AND step='SLURM_TIMEOUT' AND slurm_job_id=%s
                        )
                    """, (block_id, job_id, status, block_id, job_id))
            break
        else:
            print('No unfinished block is eligible for dispatch')
            return
        # Apply the same preflight to previews and actual submissions.
        try:
            check_slurm_health(slurm['partition'])
        except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as exc:
            raise RuntimeError(f'Slurm preflight failed: {exc}') from exc
        # Never submit the old download-only batch script.
        script = CONFIG.parent / 'pipeline.slurm'
        logs = root / config['paths']['logs']
        walltime, basis = estimate_walltime(conn, config, start, end, checkpoint, block_id=block_id)
        print(f'Slurm wall time: {walltime} ({basis})', flush=True)
        cmd = [
            'sbatch', '--parsable', '--no-requeue', '--job-name=' + JOB_NAME,
            '--account=' + slurm['account'], '--partition=' + slurm['partition'],
            '--cpus-per-task=' + str(slurm['cpus_per_task']),
            '--mem=' + slurm['memory'], '--time=' + walltime,
            '--output=' + str(logs / 'cerra_%j.out'),
            '--error=' + str(logs / 'cerra_%j.err'),
            str(script), str(block_id), slurm['conda_environment'],
        ]
        print(f'Block {block_id}: {checkpoint}', flush=True)
        print(shlex.join(cmd), flush=True)
        if dry_run:
            return
        if not script.is_file() or 'pipeline_python/pipeline.py' not in script.read_text():
            raise RuntimeError('pipeline.slurm must invoke the full pipeline first')
        # Parse the job ID before associating the submission with its database block.
        # Slurm opens output files before executing the batch script.
        logs.mkdir(parents=True, exist_ok=True)
        job = subprocess.check_output(cmd, cwd=CONFIG.parent, text=True, timeout=60).strip().split(';')[0]
        if not job.isdigit():
            raise RuntimeError(f'Unexpected sbatch response: {job}')
        print(f'Submitted job {job}', flush=True)
        conn.execute("""
            UPDATE blocks SET slurm_job_id=%s, attempts=attempts+1,
                dispatch_after=NOW() + %s * interval '1 second'
            WHERE id=%s
        """, (int(job), config['execution']['retry_delay_seconds'], block_id))
        conn.execute("""
            INSERT INTO pipeline_events (block_id, step, status, slurm_job_id, message, variable)
            VALUES (%s, 'SLURM_SUBMITTED', 'COMPLETED', %s, %s, %s)
        """, (block_id, int(job), walltime, checkpoint))
        conn.commit()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true', help='Actually submit a job; default is dry-run')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    if args.apply and args.dry_run:
        parser.error('Choose --apply or --dry-run')
    try:
        dispatch(json.loads(CONFIG.read_text()), dry_run=not args.apply)
    except OperationalError as exc:
        raise SystemExit(
            "PostgreSQL operation failed. Check that the configured server is running and reachable.\n"
            f"{exc}"
        ) from exc
