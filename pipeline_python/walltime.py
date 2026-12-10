"""Estimate Slurm wall time from comparable completed CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

import hashlib
import json
import math
import os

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
    messages = sum(
        len(payload['variable']) * len(payload['day']) * len(payload['time'])
        * len(payload.get('leadtime_hour', [0]))
        for payload in payloads
    )
    return len(payloads), messages


def estimate_walltime(conn, config, start, end, status):
    """Return a Slurm time limit and a short explanation for the dispatch log."""
    initial = config['slurm']['time']
    if not config['slurm'].get('adaptive_time', False):
        return initial, 'fixed setting'
    if status != 'PENDING':
        return initial, 'configured fallback for a resumed block'

    # Prefer matching full runs. Older blocks without a workload tag can
    # still provide elapsed times until matching history becomes available.
    samples = conn.execute("""
        WITH history AS (
            SELECT b.id, b.start_date, b.end_date, b.completed_at, b.slurm_job_id,
                   EXTRACT(EPOCH FROM b.completed_at - b.started_at)::double precision AS elapsed,
                   EXISTS (
                       SELECT 1 FROM pipeline_events AS run
                       WHERE run.block_id = b.id AND run.step = 'WALLTIME_WORKLOAD'
                   ) AS tagged,
                   EXISTS (
                       SELECT 1 FROM pipeline_events AS run
                       WHERE run.block_id = b.id AND run.step = 'WALLTIME_WORKLOAD'
                         AND run.slurm_job_id IS NOT DISTINCT FROM b.slurm_job_id
                         AND run.message = %s AND b.attempts = 1
                   ) AS matches
            FROM blocks AS b
            WHERE b.status = 'COMPLETED' AND b.completed_at > b.started_at
        )
        SELECT h.start_date, h.end_date, h.elapsed, (
            SELECT SUM(download.duration_seconds) FROM pipeline_events AS download
            WHERE download.block_id = h.id AND download.status = 'COMPLETED'
              AND download.slurm_job_id IS NOT DISTINCT FROM h.slurm_job_id
              AND download.step IN ('DOWNLOADING_ANALYSIS', 'DOWNLOADING_FORECAST',
                                    'DOWNLOADING_PREVIOUS_FORECAST')
          )
        FROM history AS h
        WHERE h.matches OR (NOT h.tagged AND NOT EXISTS (SELECT 1 FROM history WHERE matches))
        ORDER BY h.completed_at DESC
        LIMIT 5
    """, (workload_signature(config),)).fetchall()
    if not samples:
        return initial, 'no comparable completed blocks'

    request_count, message_count = request_size(config, start, end)
    days = (end - start).days + 1
    estimates = []
    for sample_start, sample_end, elapsed, download in samples:
        # Reconstruct the workload from dates so older rows need no size column.
        old_requests, old_messages = request_size(config, sample_start, sample_end)
        old_days = (sample_end - sample_start).days + 1
        # A shorter block can still make the same number of CDS requests.
        download_scale = max(request_count / old_requests, message_count / old_messages)
        if download is None or not 0 < download <= elapsed:
            # Use the larger scaling factor when only the total duration is available.
            estimates.append(elapsed * max(download_scale, days / old_days))
        else:
            remaining = elapsed - download
            estimates.append(download * download_scale + remaining * days / old_days)

    # Cover runtime variability and startup, then round up to a 15-minute boundary.
    seconds = math.ceil((max(estimates) * 1.30 + 15 * 60) / (15 * 60)) * (15 * 60)
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return f'{hours:02d}:{minutes:02d}:{seconds:02d}', f'{len(samples)} comparable completed block(s)'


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
        limit, basis = estimate_walltime(conn, config, start, end, status)
        print(f'Block {block_id} ({start} to {end}): {limit} ({basis})')


if __name__ == '__main__':
    main()
