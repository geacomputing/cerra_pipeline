"""Build CDS requests and stage validated GRIB downloads for a CERRA block.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import calendar
import json
import shutil
from datetime import date, timedelta
from pathlib import Path

from database import connect, start_block, start_step, complete_step, fail_step, update_block_status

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
                   level_type='surface_or_atmosphere', data_type=cds['data_type'],
                   year=str(a.year), month=f'{a.month:02}',
                   day=[f'{d:02}' for d in range(a.day, b.day+1)],
                   time=[cds['previous_day_forecast_hour']] if kind == 'previous_forecast' else cds['analysis_hours_utc'],
                   data_format=cds['format'], product_type='forecast' if forecast else 'analysis')
        if forecast:
            req['leadtime_hour'] = [str(x) for x in cds['forecast_lead_hours']]
        key = f'{kind}_{a:%Y%m%d}_{b:%Y%m%d}'
        yield kind, key, req


def record(block_id, key, path, status, request_id=None, size=None):
    """Insert or update the metadata for one block download."""
    with connect() as conn:
        conn.execute('''INSERT INTO downloads (block_id, product_type, file_path, status, cds_request_id, file_size)
            VALUES (%s,%s,%s,%s,%s,%s)
            ON CONFLICT (block_id,product_type) DO UPDATE SET
            file_path=EXCLUDED.file_path, status=EXCLUDED.status,
            cds_request_id=COALESCE(EXCLUDED.cds_request_id,downloads.cds_request_id), file_size=EXCLUDED.file_size''',
            (block_id,key,str(path),status,request_id,size))


def validate(path, expected):
    """Read all GRIB messages and require the expected message count."""
    import eccodes as ec
    # Iterate over decoded GRIB headers so unreadable files fail the check.
    count = 0
    with path.open('rb') as f:
        while (g := ec.codes_grib_new_from_file(f)) is not None:
            try:
                count += 1
            finally:
                ec.codes_release(g)
    if count != expected:
        raise ValueError(f'{path}: expected {expected} GRIB messages, found {count}')


def download_block(block_id, config, dry_run=False):
    """Preview the CDS requests or download and validate the GRIBs for a block."""
    start, end, status, attempts = get_block(block_id)
    out = (CONFIG.parent / config['paths']['root']).resolve() / config['paths']['grib'] / f'block_{block_id:06d}'
    plan = list(requests(config, start, end))
    if dry_run:
        for kind, key, req in plan:
            print(key, json.dumps(req, indent=2))
        return
    # Check the attempt limit before creating a client or starting a recorded attempt.
    if attempts >= config['execution']['max_attempts']:
        raise RuntimeError('Maximum attempts reached')
    import cdsapi
    out.mkdir(parents=True, exist_ok=True)
    client = cdsapi.Client()
    start_block(block_id)
    event = None
    try:
        for kind, key, req in plan:
            target = out / (key + '.grib')
            partial = target.with_suffix('.grib.part')
            # Calculate the inventory size from the request’s variables, dates, cycles, and leads.
            expected = len(req['variable'])*len(req['day'])*len(req['time'])*len(req.get('leadtime_hour',[0]))
            event = start_step(block_id, 'DOWNLOADING_' + kind.upper())
            try:
                # Reuse a complete local download only if it passes the same inventory check.
                if target.exists() and config['execution']['resume']:
                    try:
                        validate(target, expected)
                    except Exception:
                        pass
                    else:
                        record(block_id,key,target,'COMPLETED',size=target.stat().st_size)
                        complete_step(event)
                        event = None
                        continue
                # Check free space before downloading to the temporary path.
                if shutil.disk_usage(out).free < config['execution']['minimum_free_space_gb'] * 10**9:
                    raise RuntimeError('Insufficient free disk space')
                record(block_id,key,target,'DOWNLOADING')
                partial.unlink(missing_ok=True)
                # Track the CDS request ID when the client exposes it.
                result = client.retrieve(config['cds']['dataset'], req)
                reply = getattr(result, 'reply', None)
                request_id = reply.get('request_id') if isinstance(reply, dict) else None
                record(block_id,key,target,'DOWNLOADING',request_id)
                result.download(str(partial))
                complete_step(event)
                event = None
                event = start_step(block_id,'VALIDATING_GRIB')
                validate(partial, expected)
                # Promote the partial file only after checking its GRIB message count.
                partial.replace(target)
                record(block_id,key,target,'COMPLETED',request_id,target.stat().st_size)
                complete_step(event)
                event = None
            except Exception:
                record(block_id,key,target,'FAILED')
                raise
        update_block_status(block_id,'DOWNLOADED')
    # Record failures against the active event when one has already been opened.
    except Exception as exc:
        if event is not None:
            fail_step(event,exc)
        else:
            update_block_status(block_id,'FAILED',str(exc))
        raise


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
