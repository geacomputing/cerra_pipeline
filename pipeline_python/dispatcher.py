"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# One timer tick submits at most one eligible month.

import argparse
import getpass
import json
import shlex
import subprocess

from database import CONFIG, DISPATCH_LOCK, WORKER_LOCK, connect


def dispatch(config, dry_run=True):
    root = CONFIG.parent
    slurm = config['slurm']
    with connect() as db:
        if not db.execute('SELECT pg_try_advisory_xact_lock(%s::bigint)', (DISPATCH_LOCK,)).fetchone()[0]:
            return
        if subprocess.check_output(['squeue', '-h', '-u', getpass.getuser(), '-n', 'cerra_pipeline'],
                                   text=True, timeout=15).strip():
            print('CERRA job already queued or running')
            return
        if not db.execute('SELECT pg_try_advisory_xact_lock(%s::bigint)', (WORKER_LOCK,)).fetchone()[0]:
            return
        # A killed job may have left a stage name instead of PENDING.
        row = db.execute("""
            SELECT id, start_date, end_date FROM blocks
            WHERE status NOT IN ('COMPLETED','BLOCKED')
              AND (dispatch_after IS NULL OR dispatch_after <= now())
            ORDER BY attempts, start_date LIMIT 1 FOR UPDATE
        """).fetchone()
        if not row:
            print('No eligible month')
            return
        ident, start, end = row
        logs = root / config['paths']['logs']
        cmd = ['sbatch', '--parsable', '--no-requeue', '--job-name=cerra_pipeline',
               '--account='+slurm['account'], '--partition='+slurm['partition'],
               '--cpus-per-task='+str(slurm['cpus_per_task']), '--mem='+slurm['memory'],
               '--time='+slurm['time'], '--output='+str(logs/'cerra_%j.out'),
               '--error='+str(logs/'cerra_%j.err'), str(root/'pipeline.slurm'),
               str(ident), slurm['conda_environment']]
        print(start, end, shlex.join(cmd))
        if dry_run:
            return
        logs.mkdir(exist_ok=True, parents=True)
        job = int(subprocess.check_output(cmd, cwd=root, text=True, timeout=60).strip().split(';')[0])
        db.execute("""UPDATE blocks SET slurm_job_id=%s, attempts=attempts+1,
                   dispatch_after=now()+%s*interval '1 second' WHERE id=%s""",
                   (job, config['execution']['retry_delay_seconds'], ident))
        db.execute("""INSERT INTO pipeline_events (block_id,step,status,slurm_job_id,message)
                      VALUES (%s,'SLURM_SUBMITTED','COMPLETED',%s,%s)""",
                   (ident, job, slurm['time']))
        print('Submitted', job)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--apply', action='store_true')
    group.add_argument('--dry-run', action='store_true')
    dispatch(json.loads(CONFIG.read_text()), dry_run=not parser.parse_args().apply)
