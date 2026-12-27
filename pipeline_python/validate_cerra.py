"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Validate hourly CERRA NetCDF data and publish it with a checksum.

import argparse
import hashlib
import json
import os
import shutil
from pathlib import Path
import numpy as np
import xarray as xr
from cerra_stress import OUTPUT_NAMES, PROVENANCE, check_hourly_stress
from native_grid import check_grid
from database import connect, start_step, fail_step

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'
# Broad bounds in the pipeline's native output units.
PHYSICAL_BOUNDS = {'t2m': (150, 360), 'skt': (150, 380), 'sp': (25000, 115000),
                   'si10': (-1e-5, 150), 'wdir10': (0, 360), 'r2': (-1, 150)}


UNITS = {
    'si10': 'm s**-1', 'wdir10': 'Degree true', 't2m': 'K', 'skt': 'K',
    'r2': '%', 'sp': 'Pa', 'ewss': 'N m-2', 'nsss': 'N m-2',
    'tp': 'kg m-2 s-1', 'eva': 'kg m-2 s-1',
    **dict.fromkeys(('ssr', 'ssrd', 'str', 'strd', 'sshf', 'slhf'), 'W m-2'),
}


def inspect_file(path, config, start, end):
    """Check the time axis, grid, and variable data, then return a SHA-256 digest."""
    p = config['processing']; cds = config['cds']
    expected = set(cds['state_variables'].values()) | set(cds['accumulated_variables'].values())
    # Use the next midnight as the exclusive bound to include the final day.
    times = np.arange(np.datetime64(start, 'h'), np.datetime64(end, 'h') + np.timedelta64(24, 'h'), np.timedelta64(p['output_frequency_hours'], 'h'))
    # Check configured variables, coordinates, and hourly timestamps in the NetCDF file.
    with xr.open_dataset(path, engine='netcdf4', decode_coords='all') as ds:
        check_hourly_stress(ds, path, config)
        if set(ds.data_vars) != expected or expected != set(UNITS):
            raise ValueError(f'Variable mismatch: {set(ds.data_vars) ^ expected}')
        if not np.array_equal(ds.time.values, times):
            raise ValueError('Incorrect or duplicate timestamps')
        check_grid(ds, config)
        for name in sorted(expected):
            a = ds[name]
            # Require the configured numeric type and the three expected dimensions.
            if a.attrs.get('units') != UNITS[name]:
                raise ValueError(f'Unexpected units for {name}')
            if a.dims != ('time','y','x') or a.dtype != np.dtype(p['output_dtype']):
                raise ValueError(f'Unexpected dimensions or dtype: {name}')
            for i in range(0, len(times), 24):
                values = a.isel(time=slice(i,i+24)).values
                if not np.isfinite(values).all():
                    raise ValueError(f'Nonfinite data: {name}')
                if name in PHYSICAL_BOUNDS:
                    lo, hi = PHYSICAL_BOUNDS[name]
                    if ((values < lo) | (values > hi)).any():
                        raise ValueError(f'Implausible {name} outside [{lo}, {hi}]')
    return checksum(path)


def checksum(path):
    """Hash a file in bounded memory."""
    # Hash the file in chunks after the scientific and structural checks pass.
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(8*1024*1024), b''):
            h.update(chunk)
    return h.hexdigest()


def output_paths(config, block_id, start, end):
    root = (CONFIG.parent / config['paths']['root']).resolve()
    staged = root / config['paths']['temporary'] / f'block_{block_id:06d}' / 'hourly.nc'
    archive = root / config['paths']['output'] / f'cerra_{start:%Y%m%d}_{end:%Y%m%d}.nc'
    return staged, archive


def validation_signature(config):
    scientific_settings = [config[name] for name in ('cds', 'domain', 'processing')]
    if OUTPUT_NAMES.intersection(config['cds']['accumulated_variables'].values()):
        scientific_settings.append(PROVENANCE)
    return hashlib.sha256(json.dumps(scientific_settings, sort_keys=True).encode()).hexdigest()


def check_archived_stress(path, config):
    """Check grid and stress metadata even when reusing an existing checksum."""
    with xr.open_dataset(path, engine='netcdf4', decode_times=False, decode_coords='all') as ds:
        check_grid(ds, config)
        check_hourly_stress(ds, path, config)


def validated_digest(conn, block_id, config):
    row = conn.execute("""
        SELECT message FROM pipeline_events
        WHERE block_id=%s AND step='VALIDATING_NETCDF' AND status='COMPLETED'
          AND variable=%s AND message IS NOT NULL
        ORDER BY id DESC LIMIT 1
    """, (block_id, validation_signature(config))).fetchone()
    return row[0] if row else None


def verify_block(block_id, config, reference=None):
    """Checkpoint scientific validation before the archive copy begins."""
    with connect() as conn:
        start, end, status = conn.execute('SELECT start_date,end_date,status FROM blocks WHERE id=%s',
                                          (block_id,)).fetchone()
    if status != 'MERGED':
        raise RuntimeError(f'Block {block_id} is {status}')
    source, _ = output_paths(config, block_id, start, end)
    event = start_step(block_id, 'VALIDATING_NETCDF')
    try:
        from datetime import datetime
        from scientific_checks import Reference, check_direction
        if reference is None:
            from download_cerra import requests, download_folder
            from merge_cerra import verify_grib
            reference = Reference()
            for _, key, req in requests(config, start, end):
                verify_grib(download_folder(config, block_id)/(key+'.grib'), req, config, reference)
        digest = inspect_file(source, config, start, end)
        with xr.open_dataset(source, decode_coords='all') as ds:
            reference.check(ds, datetime.combine(start, datetime.min.time()), config)
            check_direction(ds)
        with connect() as conn:
            conn.execute("""
                UPDATE pipeline_events SET status='COMPLETED', completed_at=NOW(),
                    progress=100, duration_seconds=EXTRACT(EPOCH FROM NOW()-started_at),
                    message=%s, variable=%s
                WHERE id=%s
            """, (digest, validation_signature(config), event))
            conn.execute("UPDATE blocks SET status='VERIFIED',error_message=NULL WHERE id=%s", (block_id,))
    except Exception as exc:
        fail_step(event, exc)
        raise


def archive_block(block_id, config):
    """Publish a checked copy of an already validated staging file."""
    with connect() as conn:
        start, end, status = conn.execute('SELECT start_date,end_date,status FROM blocks WHERE id=%s',
                                          (block_id,)).fetchone()
        digest = validated_digest(conn, block_id, config)
        owner = conn.execute('SELECT block_id FROM outputs WHERE file_path=%s',
                             (str(output_paths(config, block_id, start, end)[1]),)).fetchone()
    if status != 'VERIFIED' or digest is None or (owner and owner[0] != block_id):
        raise RuntimeError(f'Block {block_id} is not ready to archive')
    source, target = output_paths(config, block_id, start, end)
    print(f'{source} -> {target}', flush=True)
    event = start_step(block_id, 'ARCHIVING')
    partial = target.with_suffix('.part.nc')
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        if not partial.is_file() or checksum(partial) != digest:
            partial.unlink(missing_ok=True)
            shutil.copyfile(source, partial)
        if checksum(partial) != digest:
            raise ValueError('Copy checksum mismatch')
        # Keep the previous inode until PostgreSQL commits the replacement.
        # Both paths live on the archive filesystem. No second large copy.
        previous = target.with_name('.'+target.name+'.previous')
        if target.is_symlink() or previous.is_symlink():
            raise ValueError('Unsafe archive path')
        if target.exists() and not previous.exists():
            os.link(target, previous)
        os.replace(partial, target)
        try:
            with connect() as conn:
                record_output(conn, block_id, target, digest, event)
        except Exception:
            if previous.exists():
                os.replace(previous, target)
            raise
        previous.unlink(missing_ok=True)
        print(f'VALIDATED: {target}\nSHA256: {digest}', flush=True)
    except Exception as exc:
        partial.unlink(missing_ok=True)
        fail_step(event, exc)
        raise


def validate_block(block_id, config, dry_run=False):
    """Keep the standalone validate-and-publish entry point."""
    with connect() as conn:
        row = conn.execute('SELECT start_date,end_date,status FROM blocks WHERE id=%s', (block_id,)).fetchone()
    if not row or row[2] not in ('MERGED', 'VERIFIED', 'VALIDATED'):
        raise RuntimeError(f'Block not ready: {row}')
    start, end, status = row
    if dry_run:
        source, target = output_paths(config, block_id, start, end)
        print(f'{source} -> {target}', flush=True)
    elif status == 'VALIDATED':
        check_archived_stress(output_paths(config, block_id, start, end)[1], config)
    else:
        if status == 'MERGED':
            verify_block(block_id, config)
        archive_block(block_id, config)


def record_output(conn, block_id, target, digest, event=None):
    """Commit a verified publication and its block checkpoint together."""
    row = conn.execute('INSERT INTO outputs (block_id,file_path,file_size,validated,checksum) VALUES (%s,%s,%s,TRUE,%s) ON CONFLICT (file_path) DO UPDATE SET file_size=EXCLUDED.file_size,validated=TRUE,checksum=EXCLUDED.checksum WHERE outputs.block_id=EXCLUDED.block_id RETURNING id',(block_id,str(target),target.stat().st_size,digest)).fetchone()
    if row is None:
        raise RuntimeError('Output belongs to another block')
    if event is not None:
        conn.execute("UPDATE pipeline_events SET status='COMPLETED',completed_at=NOW(),progress=100,duration_seconds=EXTRACT(EPOCH FROM NOW()-started_at) WHERE id=%s",(event,))
    conn.execute("UPDATE blocks SET status='VALIDATED',error_message=NULL WHERE id=%s",(block_id,))


if __name__ == '__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--block-id',type=int,required=True)
    parser.add_argument('--dry-run',action='store_true')
    args=parser.parse_args()
    validate_block(args.block_id,json.loads(CONFIG.read_text()),args.dry_run)
