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

from database import connect
from walltime import estimate_walltime

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'
JOB_NAME = 'cerra_pipeline'
# Use a negative advisory lock key distinct from the positive block IDs.
LOCK = -20261208
READY = {'PENDING', 'DOWNLOADED', 'INTERPOLATED', 'MERGED', 'VALIDATED'}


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


def dispatch(config, dry_run=False):
    """Preview or submit the newest unfinished block under a dispatcher lock."""
    root = (CONFIG.parent / config['paths']['root']).resolve()
    slurm = config['slurm']
    if slurm['parallel_blocks'] != 1:
        raise RuntimeError('Only sequential execution is supported')
    # Hold the session lock across queue inspection, preflight, and submission.
    with connect() as conn:
        if not conn.execute('SELECT pg_try_advisory_lock(%s::bigint)', (LOCK,)).fetchone()[0]:
            print('Another dispatcher is active')
            return
        conn.commit()
        # Fail closed if Slurm cannot be queried. Include pending jobs.
        queue = subprocess.check_output(['squeue', '-h', '-u', getpass.getuser(), '-n', JOB_NAME, '-o', '%i %T'], text=True).strip()
        if queue:
            print('CERRA job already queued or active:\n' + queue)
            return
        # Process the newest unfinished block first and work backward through the dates.
        block = conn.execute("""
            SELECT id, status, attempts, start_date, end_date
            FROM blocks WHERE status <> 'COMPLETED'
            ORDER BY start_date DESC, id DESC LIMIT 1
        """).fetchone()
        if block is None:
            print('All blocks completed')
            return
        block_id, status, attempts, start, end = block
        if status not in READY or (status == 'PENDING' and attempts >= config['execution']['max_attempts']):
            print(f'BLOCKED: block {block_id}, status={status}, attempts={attempts}; manual reconciliation required')
            return
        # Apply the same preflight to previews and actual submissions.
        try:
            check_slurm_health(slurm['partition'])
        except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as exc:
            raise SystemExit(f'Slurm preflight failed: {exc}') from exc
        # Never submit the old download-only batch script.
        script = CONFIG.parent / 'pipeline.slurm'
        logs = root / config['paths']['logs']
        walltime, basis = estimate_walltime(conn, config, start, end, status)
        print(f'Slurm wall time: {walltime} ({basis})', flush=True)
        cmd = [
            'sbatch', '--parsable', '--job-name=' + JOB_NAME,
            '--account=' + slurm['account'], '--partition=' + slurm['partition'],
            '--cpus-per-task=' + str(slurm['cpus_per_task']),
            '--mem=' + slurm['memory'], '--time=' + walltime,
            '--output=' + str(logs / 'cerra_%j.out'),
            '--error=' + str(logs / 'cerra_%j.err'),
            str(script), str(block_id), slurm['conda_environment'],
        ]
        print(f'Block {block_id}: {status}', flush=True)
        print(shlex.join(cmd), flush=True)
        if dry_run:
            return
        if not script.is_file() or 'pipeline_python/pipeline.py' not in script.read_text():
            raise RuntimeError('pipeline.slurm must invoke the full pipeline first')
        # Parse the job ID before associating the submission with its database block.
        # Slurm opens output files before executing the batch script.
        logs.mkdir(parents=True, exist_ok=True)
        job = subprocess.check_output(cmd, cwd=CONFIG.parent, text=True).strip().split(';')[0]
        if not job.isdigit():
            raise RuntimeError(f'Unexpected sbatch response: {job}')
        print(f'Submitted job {job}', flush=True)
        conn.execute('UPDATE blocks SET slurm_job_id=%s WHERE id=%s', (int(job), block_id))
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
