"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Build CDS requests and stage validated GRIB downloads for a CERRA block.

import calendar
import time
from datetime import date, timedelta
from pathlib import Path

from cds_policy import fingerprint, validate_requests
from cds_transfer import metadata_path, preserve_unverified, transfer_asset
from database import connect, start_step, complete_step, fail_step, update_block_status

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'


def selections(start, end):
    """Yield inclusive date slices confined to one calendar month each."""
    # Start a new CDS request when the range crosses into a different month.
    while start <= end:
        last = min(end, date(start.year, start.month, calendar.monthrange(start.year, start.month)[1]))
        yield start, last
        start = last + timedelta(days=1)


def get_block(block_id):
    """Fetch the dates, status, and attempt count for a registered block."""
    with connect() as conn:
        row = conn.execute('SELECT start_date, end_date, status, attempts FROM blocks WHERE id=%s', (block_id,)).fetchone()
    if row is None:
        raise ValueError(f'Unknown block {block_id}')
    return row


def requests(config, start, end):
    """Yield the product kind, download key, and CDS payload for each request."""
    cds = config['cds']
    state = list(cds['state_variables'])
    flux = list(cds['accumulated_variables'])
    previous = start - timedelta(days=1)
    groups = []
    # The previous 21:00 cycle supplies the leads needed for the midnight accumulation.
    if cds['download_previous_day_forecast']:
        groups.append(('previous_forecast', previous, previous))
    groups.extend((kind, a, b) for kind in ('analysis', 'forecast') for a, b in selections(start, end))
    # Request state fields for analyses and both field groups for in-block forecasts.
    for kind, a, b in groups:
        forecast = kind != 'analysis'
        req = dict(variable=flux if kind == 'previous_forecast' else state + flux if forecast else state,
                   level_type='surface_or_atmosphere', data_type=[cds['data_type']],
                   year=[str(a.year)], month=[f'{a.month:02}'],
                   day=[f'{d:02}' for d in range(a.day, b.day+1)],
                   time=[cds['previous_day_forecast_hour']] if kind == 'previous_forecast' else cds['analysis_hours_utc'],
                   data_format=cds['format'], product_type='forecast' if forecast else 'analysis')
        if forecast:
            req['leadtime_hour'] = [str(x) for x in cds['forecast_lead_hours']]
        key = f'{kind}_{a:%Y%m%d}_{b:%Y%m%d}'
        yield kind, key, req


def download_folder(config, block_id):
    root = (CONFIG.parent / config['paths']['root']).resolve()
    return root / config['paths']['grib'] / f'block_{block_id:06d}'


def prepare_download(block_id, dataset, key, payload, target):
    identity = fingerprint(dataset, payload)
    with connect() as conn:
        row = conn.execute("""
            INSERT INTO downloads (block_id, product_type, file_path, request_fingerprint)
            VALUES (%s,%s,%s,%s) ON CONFLICT (block_id,product_type) DO UPDATE SET
                file_path=EXCLUDED.file_path,
                request_fingerprint=COALESCE(downloads.request_fingerprint, EXCLUDED.request_fingerprint)
            RETURNING request_fingerprint
        """, (block_id, key, str(target), identity)).fetchone()
        if row[0] != identity:
            raise ValueError(f'{key}: configured request differs from the tracked CDS request')


def record_complete(block_id, key, target):
    with connect() as conn:
        conn.execute("""
            UPDATE downloads SET status='COMPLETED', file_size=%s, retry_count=0, retry_at=NULL
            WHERE block_id=%s AND product_type=%s
        """, (target.stat().st_size, block_id, key))


def retrieve(dataset, req, partial, block_id, key, config):
    """Reuse the accepted request and resume verified bytes across Slurm jobs."""
    from cdsapi.api import get_url_key_verify
    from ecmwf.datastores import Client

    limits = config['cds_limits']['local']
    url, token, verify = get_url_key_verify(None, None, None)
    client = Client(url=url, key=token, verify=verify, cleanup=False, maximum_tries=1,
                    timeout=limits['network_timeout_seconds'])
    with connect() as db:
        request_id = db.execute('SELECT cds_request_id FROM downloads WHERE block_id=%s AND product_type=%s',
                                (block_id, key)).fetchone()[0]
        if request_id:
            remote = client.get_remote(request_id)
        else:
            elapsed = db.execute('SELECT extract(epoch from now()-max(last_submission_at)) FROM downloads').fetchone()[0]
            if elapsed is not None:
                time.sleep(max(0, limits['min_submission_interval_seconds']-float(elapsed)))
            remote = client.submit(dataset, req)
            db.execute("""UPDATE downloads SET cds_request_id=%s, last_submission_at=now(),
                       status='DOWNLOADING' WHERE block_id=%s AND product_type=%s""",
                       (remote.request_id, block_id, key))
    while not remote.results_ready:
        time.sleep(limits['poll_interval_seconds'])
    result = remote.get_results()
    cap = config['cds_limits']['official']['max_download_bytes']
    if cap and result.content_length > cap:
        raise ValueError('CDS result exceeds configured size')
    transfer_asset(result, remote.request_id, partial, {}, bounded=key.startswith('previous_forecast_'),
                   timeout=limits['network_timeout_seconds'],
                   minimum_free=config['execution']['minimum_free_space_gb'] * 10**9)


def download_block(block_id, config):
    from merge_cerra import validate_temporal_settings, verify_grib

    from scientific_checks import Reference
    reference = Reference()
    start, end, _, _ = get_block(block_id)
    folder = download_folder(config, block_id)
    folder.mkdir(parents=True, exist_ok=True)
    plan = list(requests(config, start, end))
    dataset = config['cds']['dataset']
    validate_temporal_settings(config)
    validate_requests(dataset, plan, config['cds_limits'])
    for kind, key, req in plan:
        target = folder / (key + '.grib')
        partial = target.with_suffix('.grib.part')
        prepare_download(block_id, dataset, key, req, target)
        before = partial.stat().st_size if partial.exists() else 0
        event = start_step(block_id, 'DOWNLOADING_' + kind.upper())
        try:
            if not target.exists():
                retrieve(dataset, req, partial, block_id, key, config)
            complete_step(event)
            event = start_step(block_id, 'VALIDATING_GRIB')
            source = target if target.exists() else partial
            try:
                verify_grib(source, req, config, reference)
            except ValueError:
                preserve_unverified(source)
                raise
            if source == partial:
                partial.replace(target)
                reference.relocate(partial, target)
                metadata_path(partial).unlink(missing_ok=True)
            record_complete(block_id, key, target)
            complete_step(event)
        except Exception as exc:
            fail_step(event, exc)
            # Keep the remote job while bytes are arriving. Renew stalled jobs.
            advanced = partial.exists() and partial.stat().st_size > before
            with connect() as db:
                db.execute("""UPDATE downloads SET retry_count=CASE WHEN %s THEN 0 ELSE retry_count+1 END, status='PENDING',
                           cds_request_id=CASE WHEN NOT %s AND mod(retry_count+1,3)=0 THEN NULL ELSE cds_request_id END
                           WHERE block_id=%s AND product_type=%s""", (advanced, advanced, block_id, key))
            raise
    update_block_status(block_id, 'DOWNLOADED')
    return reference
