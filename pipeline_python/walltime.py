"""Estimate Slurm wall time from comparable completed CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

import hashlib
import json
import math
import os

from cds_policy import fields
from download_cerra import requests
from database import CONFIG, connect


def workload_signature(config):
    """Identify the data and worker settings that affect run time."""
    # Exclude scheduling controls so changing a time limit preserves comparable history.
    workload = {key: config[key] for key in ('domain', 'cds', 'processing', 'paths')}
    workload['worker'] = {
        key: config['slurm'][key]
        for key in ('partition', 'cpus_per_task', 'memory', 'conda_environment')
    }
    workload['cdo_module'] = os.getenv('CERRA_CDO_MODULE', 'CDO/2.0.6-gompi-2022a')
    workload['delete_grib'] = config['execution']['delete_grib_after_validation']
    return hashlib.sha256(json.dumps(workload, sort_keys=True).encode()).hexdigest()


def request_size(config, start, end):
    """Count CDS requests and expected GRIB messages over an inclusive date range."""
    payloads = [payload for _, _, payload in requests(config, start, end)]
    return len(payloads), sum(map(fields, payloads))


STAGES = {
    'PENDING': (0, 1, 2, 3, 4, 5),
    'DOWNLOADED': (1, 2, 3, 4, 5),
    'INTERPOLATED': (2, 3, 4, 5),
    'MERGED': (3, 4, 5),
    'VERIFIED': (4, 5),
    'VALIDATED': (5,),
}


def seconds_in(limit):
    hours, minutes, seconds = map(int, limit.split(':'))
    return hours * 3600 + minutes * 60 + seconds


def timeout_stage(status, submitted_checkpoint):
    if status.startswith('DOWNLOADING_') or status in ('STARTING', 'VALIDATING_GRIB'):
        return 0
    active = {'INTERPOLATING': 1, 'MERGING': 2, 'VALIDATING_NETCDF': 3, 'ARCHIVING': 4, 'CLEANING': 5}
    return active.get(status, STAGES.get(status, STAGES.get(submitted_checkpoint, (0,)))[0])


def estimate_walltime(conn, config, start, end, status, *, block_id=None):
    """Estimate remaining stage durations from matching runs and recorded timeouts."""
    slurm = config['slurm']
    initial = slurm['time']
    if not slurm.get('adaptive_time', False):
        return initial, 'fixed setting'
    remaining = STAGES.get(status)
    if not remaining:
        return initial, 'no verified processing checkpoint'
    policy = slurm.get('walltime_policy', {})
    minimum = policy.get('minimum_samples', 3)
    margin = policy.get('safety_multiplier', 1.30)
    startup = policy.get('startup_seconds', 900)
    shares = (0.50, 0.25, 0.15, 0.05, 0.03, 0.02)

    # A sampled run must have reached completion using the matching scientific
    # and worker configuration. Stage durations exclude queue and restart delays.
    samples = conn.execute("""
        WITH runs AS (
            SELECT b.id, b.start_date, b.end_date, b.slurm_job_id
            FROM blocks b
            WHERE b.status='COMPLETED' AND EXISTS (
                SELECT 1 FROM pipeline_events workload WHERE workload.block_id=b.id
                AND workload.step='WALLTIME_WORKLOAD' AND workload.message=%s
                AND workload.slurm_job_id IS NOT DISTINCT FROM b.slurm_job_id
            )
            ORDER BY b.completed_at DESC LIMIT 10
        )
        SELECT r.start_date, r.end_date,
            SUM(e.duration_seconds) FILTER (WHERE e.step LIKE 'DOWNLOADING_%%' OR e.step='VALIDATING_GRIB'),
            SUM(e.duration_seconds) FILTER (WHERE e.step='INTERPOLATING'),
            SUM(e.duration_seconds) FILTER (WHERE e.step='MERGING'),
            SUM(e.duration_seconds) FILTER (WHERE e.step='VALIDATING_NETCDF'),
            SUM(e.duration_seconds) FILTER (WHERE e.step='ARCHIVING'),
            SUM(e.duration_seconds) FILTER (WHERE e.step='CLEANING'),
            COUNT(*) FILTER (WHERE e.step LIKE 'DOWNLOADING_%%'),
            COUNT(*) FILTER (WHERE e.step='INTERPOLATING')
        FROM runs r JOIN pipeline_events e ON e.block_id=r.id
            AND e.slurm_job_id IS NOT DISTINCT FROM r.slurm_job_id
        WHERE e.status='COMPLETED'
        GROUP BY r.id, r.start_date, r.end_date
    """, (workload_signature(config),)).fetchall()

    request_count, message_count = request_size(config, start, end)
    days = (end - start).days + 1
    estimates = [[] for _ in shares]
    for sample_start, sample_end, *timings, downloads, remaps in samples:
        old_requests, old_messages = request_size(config, sample_start, sample_end)
        day_scale = days / ((sample_end - sample_start).days + 1)
        scales = (max(request_count / old_requests, message_count / old_messages),
                  message_count / old_messages, day_scale, day_scale, day_scale, day_scale)
        # Reused downloads and remaps do not have a full set of timing events.
        # Apply the sample to an I/O stage only if that run timed every input.
        timings[0] = timings[0] if downloads == old_requests else None
        timings[1] = timings[1] if remaps == old_requests else None
        for stage, (duration, scale) in enumerate(zip(timings, scales)):
            if duration and duration > 0:
                estimates[stage].append(duration * scale)

    learned = sum(len(estimates[stage]) >= minimum for stage in remaining)
    if not learned and status == 'PENDING':
        seconds = seconds_in(initial)
        basis = 'configured cold-start limit'
    else:
        seconds = startup + sum(
            max(estimates[stage]) * margin if len(estimates[stage]) >= minimum
            else seconds_in(initial) * shares[stage] for stage in remaining
        )
        basis = f'{learned}/{len(remaining)} remaining stages with at least {minimum} samples'

    if block_id is not None:
        timed_out = conn.execute("""
            SELECT submitted.message, timed_out.message, submitted.variable FROM pipeline_events timed_out
            JOIN pipeline_events submitted ON submitted.block_id=timed_out.block_id
                AND submitted.slurm_job_id=timed_out.slurm_job_id
            WHERE timed_out.block_id=%s AND timed_out.step='SLURM_TIMEOUT'
                AND submitted.step='SLURM_SUBMITTED'
                AND COALESCE(timed_out.message, '') NOT LIKE 'COMPLETED'
            ORDER BY timed_out.id DESC LIMIT 1
        """, (block_id,)).fetchone()
        if timed_out and timeout_stage(timed_out[1], timed_out[2]) in remaining:
            timeout_floor = seconds_in(timed_out[0]) * policy.get('timeout_multiplier', 1.5)
            if seconds < timeout_floor:
                seconds = timeout_floor
                basis += ', increased after Slurm timeout'
    rounding = 15 * 60
    seconds = math.ceil(seconds / rounding) * rounding
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return f'{hours:02d}:{minutes:02d}:{seconds:02d}', basis


def main():
    """Print the live wall-time estimate for the newest unfinished block."""
    config = json.loads(CONFIG.read_text())
    with connect() as conn:
        # This preview reads PostgreSQL only. It also works while Slurm is down.
        conn.execute('SET TRANSACTION READ ONLY')
        block = conn.execute("""
            SELECT id, start_date, end_date, status
            FROM blocks WHERE status <> 'COMPLETED'
            ORDER BY start_date DESC, id DESC LIMIT 1
        """).fetchone()
        if block is None:
            print('No unfinished blocks')
            return
        block_id, start, end, status = block
        limit, basis = estimate_walltime(conn, config, start, end, status, block_id=block_id)
        print(f'Block {block_id} ({start} to {end}): {limit} ({basis})')


if __name__ == '__main__':
    main()
