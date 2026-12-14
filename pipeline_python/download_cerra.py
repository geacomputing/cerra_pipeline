"""Build CDS requests and stage validated GRIB downloads for a CERRA block.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import calendar
import json
from datetime import date, timedelta
from pathlib import Path

from cds_policy import error_code, fingerprint, load_policy, validate_requests
from cds_recovery import CDSConfigurationError, client_for, persist_failure, retrieve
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


def download_block(block_id, config, dry_run=False, *, missing_keys=None):
    """Download only missing GRIBs; publish each after verifying its full inventory."""
    from merge_cerra import GRIBInventoryError, validate_temporal_settings, verify_grib

    start, end, _, _ = get_block(block_id)
    out = download_folder(config, block_id)
    plan = list(requests(config, start, end))
    policy = load_policy()
    dataset = config['cds']['dataset']
    validate_temporal_settings(config)
    validate_requests(dataset, plan, policy)
    if dry_run:
        for _, key, req in plan:
            print(key, json.dumps(req, indent=2))
        return
    if missing_keys is None:
        from pipeline import run_pipeline
        return run_pipeline(block_id, config, download_only=True)
    out.mkdir(parents=True, exist_ok=True)
    client = None
    for kind, key, req in plan:
        if key not in missing_keys:
            continue
        target = out / (key + '.grib')
        partial = target.with_suffix('.grib.part')
        prepare_download(block_id, dataset, key, req, target)
        event = start_step(block_id, 'DOWNLOADING_' + kind.upper())
        try:
            # Reconciliation has already tried both files and found neither reusable.
            target.unlink(missing_ok=True)
            partial.unlink(missing_ok=True)
            if client is None:
                try:
                    client = client_for(policy)
                except Exception as exc:
                    code = 'credentials' if isinstance(exc, CDSConfigurationError) else error_code(exc)
                    raise persist_failure(block_id, key, policy, code, 'configure', exc) from None
            retrieve(client, block_id, key, dataset, req, partial, policy,
                     config['execution']['minimum_free_space_gb'] * 10**9)
            complete_step(event)
            event = start_step(block_id, 'VALIDATING_GRIB')
            try:
                verify_grib(partial, req, config)
            except GRIBInventoryError as exc:
                raise persist_failure(block_id, key, policy, 'inventory', 'verify', exc,
                                      diagnostic=str(exc)) from None
            except (ValueError, EOFError, OSError) as exc:
                raise persist_failure(block_id, key, policy, 'transfer', 'verify', exc) from None
            partial.replace(target)
            record_complete(block_id, key, target)
            complete_step(event)
        except Exception as exc:
            fail_step(event, exc)
            raise
    update_block_status(block_id, 'DOWNLOADED')


def main():
    """Parse the block ID and run the download stage from the command line."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--block-id', type=int, required=True)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    with CONFIG.open() as f:
        config = json.load(f)
    download_block(args.block_id, config, args.dry_run)


if __name__ == '__main__':
    main()
