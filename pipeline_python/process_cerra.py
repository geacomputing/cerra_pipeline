"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Crop downloaded CERRA data on the native Lambert grid.

import argparse
import json
import subprocess
import os
from native_grid import attach_grid, bounds, check_grid, crop, source_grid
from pathlib import Path

from cerra_stress import PARAMETERS, require_stress_provenance, rotate_crop

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'


def open_remap(path):
    """Open a CDO crop with chronological times and no singleton height axes."""
    import xarray as xr

    source = xr.open_dataset(path, decode_coords='all')
    try:
        ds = source
        height_axes = [name for name, coord in ds.coords.items()
                       if coord.dims == (name,) and coord.size == 1
                       and coord.attrs.get('standard_name') == 'height']
        if height_axes:
            ds = ds.squeeze(height_axes, drop=True)
        # CDO can preserve the input's forecast cycle order across the crop.
        if 'time' in ds.indexes and not ds.indexes['time'].is_monotonic_increasing:
            ds = ds.sortby('time')
        if ds is not source:
            ds.set_close(source.close)
        return ds
    except Exception:
        source.close()
        raise


def verify_remap(path, config, payload):
    """Check cropped coordinates and time inventory, and read every data chunk."""
    import numpy as np
    from merge_cerra import request_inventory, valid_times

    inventory = request_inventory(payload, config)
    names = {name for name, _, _ in inventory}
    with open_remap(path) as ds:
        if names.intersection(PARAMETERS.values()):
            require_stress_provenance(ds.attrs, path)
        if set(ds.data_vars) != names or 'time' not in ds.coords:
            raise ValueError(f'Unexpected cropped inventory: {path}')
        if not np.array_equal(ds.time.values, valid_times(inventory)):
            raise ValueError(f'Unexpected cropped times: {path}')
        check_grid(ds, config)
        for name in sorted(names):
            data = ds[name]
            if set(data.dims) != {'time', 'y', 'x'}:
                raise ValueError(f'Unexpected cropped dimensions for {name}: {path}')
            for i in range(0, ds.sizes['time'], 24):
                values = data.isel(time=slice(i, i + 24)).values
                if np.isinf(values).any():
                    raise ValueError(f'Infinite cropped data for {name}: {path}')
                if not np.isfinite(values).any(axis=(data.get_axis_num('y'), data.get_axis_num('x'))).all():
                    raise ValueError(f'Empty cropped field for {name}: {path}')


def crop_block(config, block_id, dry_run=False):
    """Crop a block’s GRIB files and check the resulting native grid."""
    from database import connect, start_step, complete_step, fail_step, update_block_status
    from download_cerra import requests
    from merge_cerra import request_inventory
    root = (CONFIG.parent / config['paths']['root']).resolve()
    domain = bounds(config)
    target_dir = root / config['paths']['temporary'] / f'block_{block_id:06d}'
    # Load the block state and its tracked input files before invoking CDO.
    with connect() as conn:
        block = conn.execute('SELECT start_date,end_date,status FROM blocks WHERE id=%s', (block_id,)).fetchone()
        rows = conn.execute('SELECT product_type,file_path,status FROM downloads WHERE block_id=%s ORDER BY product_type', (block_id,)).fetchall()
    if block is None:
        raise ValueError(f'Unknown block {block_id}')
    # Rebuild the expected request keys to detect missing completed inputs.
    expected = {key: payload for _, key, payload in requests(config, block[0], block[1])}
    if block[2] not in ('DOWNLOADED', 'INTERPOLATED'):
        raise RuntimeError(f'Block not ready: {block[2]}')
    # Use the CPU allocation exposed by Slurm when running as a batch job.
    threads = str(os.getenv('SLURM_CPUS_PER_TASK', config['slurm']['cpus_per_task']))
    base = ['cdo','-O','-P',threads,'-f','nc4']
    def run(*args):
        """Run CDO with the configured output options."""
        cmd = base + list(map(str,args))
        print(' '.join(cmd), flush=True)
        if not dry_run:
            subprocess.run(cmd, check=True)
    if not dry_run:
        target_dir.mkdir(parents=True, exist_ok=True)
    sources = {key: filename for key, filename, status in rows if status == 'COMPLETED'}
    for key, payload in expected.items():
        output = target_dir / f'{key}.nc'
        partial = target_dir / f'{key}.part.nc'
        has_stress = any(name in PARAMETERS.values() for name, _, _ in request_inventory(payload, config))
        if key not in sources:
            raise RuntimeError(f'Missing completed download: {key}')
        source = Path(sources[key])
        event = None if dry_run else start_step(block_id, 'INTERPOLATING')
        try:
            geometry = source_grid(source)
            operator, _ = crop(geometry, domain)
            # One time axis for every variable. Never merge by record position.
            run(operator, source, partial)
            if not dry_run:
                attach_grid(partial, geometry, domain)
                if has_stress:
                    rotate_crop(partial, json.loads(geometry))
                verify_remap(partial, config, payload)
                partial.replace(output)
                complete_step(event)
        except Exception as exc:
            if event is not None:
                fail_step(event, exc)
            raise
    if not dry_run:
        update_block_status(block_id, 'INTERPOLATED')


def main():
    """Parse the block ID and run the cropping stage from the command line."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--block-id', type=int)
    args = parser.parse_args()
    config = json.loads(CONFIG.read_text())
    if args.block_id is not None:
        crop_block(config, args.block_id, args.dry_run)
        return
    print('Domain (west, east, south, north)', bounds(config))


if __name__ == '__main__':
    main()
