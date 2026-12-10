"""Validate hourly CERRA NetCDF data and publish it with a checksum.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import hashlib
import json
import os
import shutil
from pathlib import Path
import numpy as np
import xarray as xr
from database import connect, start_step, fail_step

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'


def inspect_file(path, config, start, end):
    """Check the time axis, grid, and variable data, then return a SHA-256 digest."""
    d = config['domain']; p = config['processing']; cds = config['cds']
    expected = set(cds['state_variables'].values()) | set(cds['accumulated_variables'].values())
    # Use the next midnight as the exclusive bound to include the final day.
    times = np.arange(np.datetime64(start, 'h'), np.datetime64(end, 'h') + np.timedelta64(24, 'h'), np.timedelta64(p['output_frequency_hours'], 'h'))
    # Check configured variables, coordinates, and hourly timestamps in the NetCDF file.
    with xr.open_dataset(path, engine='netcdf4') as ds:
        if set(ds.data_vars) != expected:
            raise ValueError(f'Variable mismatch: {set(ds.data_vars) ^ expected}')
        if not np.array_equal(ds.time.values, times):
            raise ValueError('Incorrect or duplicate timestamps')
        for name, lo, hi in [('lon', d['west'], d['east']), ('lat', d['south'], d['north'])]:
            n = round((hi-lo)/d['resolution_degrees']) + 1
            axis = np.linspace(lo, hi, n)
            if ds[name].dims != (name,) or ds[name].shape != axis.shape or not np.allclose(ds[name].values, axis, atol=1e-5, rtol=0):
                raise ValueError(f'Incorrect {name} axis')
        for name in sorted(expected):
            a = ds[name]
            # Require the configured numeric type and the three expected dimensions.
            if set(a.dims) != {'time','lat','lon'} or a.dtype != np.dtype(p['output_dtype']):
                raise ValueError(f'Unexpected dimensions or dtype: {name}')
            missing = total = 0
            for i in range(0, len(times), 24):
                values = a.isel(time=slice(i,i+24)).values
                if np.isinf(values).any():
                    raise ValueError(f'Infinite data: {name}')
                # Put time first so coverage can be checked for each hourly field independently.
                values = np.moveaxis(values, a.get_axis_num('time'), 0)
                if not np.isfinite(values).reshape(values.shape[0], -1).any(axis=1).all():
                    raise ValueError(f'Empty hourly field: {name}')
                missing += np.isnan(values).sum(); total += values.size
            print(f'{name}: missing={missing/total:.2%}', flush=True)
    # Hash the file in chunks after the scientific and structural checks pass.
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(8*1024*1024), b''):
            h.update(chunk)
    return h.hexdigest()


def validate_block(block_id, config, dry_run=False):
    """Verify the merged file, publish a checked copy, and record its metadata."""
    root = (CONFIG.parent / config['paths']['root']).resolve()
    with connect() as conn:
        block = conn.execute('SELECT start_date,end_date,status FROM blocks WHERE id=%s',(block_id,)).fetchone()
    if not block or block[2] not in ('MERGED','VALIDATED'):
        raise RuntimeError(f'Block not ready: {block}')
    start,end,_ = block
    # Use the staging file as input and derive the published filename from the inclusive dates.
    source = root / config['paths']['temporary'] / f'block_{block_id:06d}' / 'hourly.nc'
    target = root / config['paths']['output'] / f'cerra_{start:%Y%m%d}_{end:%Y%m%d}.nc'
    print(f'{source} -> {target}', flush=True)
    if dry_run:
        return
    event = start_step(block_id,'VALIDATING_NETCDF')
    partial = target.with_suffix('.part.nc')
    try:
        # Validate source contents and verify the copied file before publishing it.
        digest = inspect_file(source,config,start,end)
        target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(source,partial)
        if inspect_file(partial,config,start,end) != digest:
            raise ValueError('Copy checksum mismatch')
        # Publish only after verifying that the copied file matches the validated source.
        os.replace(partial,target)
        # Record the output checksum and validation checkpoint in one database transaction.
        with connect() as conn:
            row = conn.execute('INSERT INTO outputs (block_id,file_path,file_size,validated,checksum) VALUES (%s,%s,%s,TRUE,%s) ON CONFLICT (file_path) DO UPDATE SET file_size=EXCLUDED.file_size,validated=TRUE,checksum=EXCLUDED.checksum WHERE outputs.block_id=EXCLUDED.block_id RETURNING id',(block_id,str(target),target.stat().st_size,digest)).fetchone()
            if row is None:
                raise RuntimeError('Output belongs to another block')
            conn.execute("UPDATE pipeline_events SET status='COMPLETED',completed_at=NOW(),progress=100,duration_seconds=EXTRACT(EPOCH FROM NOW()-started_at) WHERE id=%s",(event,))
            conn.execute("UPDATE blocks SET status='VALIDATED',error_message=NULL WHERE id=%s",(block_id,))
        print(f'VALIDATED: {target}\nSHA256: {digest}',flush=True)
    except Exception as exc:
        partial.unlink(missing_ok=True)
        fail_step(event,exc)
        raise


if __name__ == '__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--block-id',type=int,required=True)
    parser.add_argument('--dry-run',action='store_true')
    args=parser.parse_args()
    validate_block(args.block_id,json.loads(CONFIG.read_text()),args.dry_run)
