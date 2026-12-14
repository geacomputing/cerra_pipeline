"""Remap downloaded CERRA data to the configured latitude–longitude grid.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import json
import subprocess
import os
from decimal import Decimal
from pathlib import Path

from cerra_stress import PARAMETERS, PROVENANCE, require_stress_provenance, write_rotated_stress

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'


def generate_grid(config):
    """Build the CDO grid description from the configured bounds and spacing."""
    # Use decimal arithmetic to check alignment without binary rounding error.
    domain = config['domain']
    west, east, south, north, res = (
        Decimal(str(domain[key])) for key in
        ('west', 'east', 'south', 'north', 'resolution_degrees')
    )
    if not all(x.is_finite() for x in (west, east, south, north, res)):
        raise ValueError('Non-finite grid parameters')
    if not (-180 <= west < east <= 360 and -90 <= south < north <= 90 and res > 0):
        raise ValueError('Invalid domain or resolution')
    nx, ny = (east-west)/res, (north-south)/res
    if nx != nx.to_integral_value() or ny != ny.to_integral_value():
        raise ValueError('Bounding box is not aligned with resolution')
    # Add one point per axis to include both configured endpoints.
    return '\n'.join([
        'gridtype = lonlat',
        f'xsize = {int(nx)+1}', f'ysize = {int(ny)+1}',
        f'xfirst = {west}', f'xinc = {res}',
        f'yfirst = {south}', f'yinc = {res}', ''
    ])


def open_remap(path):
    """Open a CDO remap with chronological times and no singleton height axes."""
    import xarray as xr

    source = xr.open_dataset(path, decode_coords='all')
    try:
        ds = source
        height_axes = [name for name, coord in ds.coords.items()
                       if coord.dims == (name,) and coord.size == 1
                       and coord.attrs.get('standard_name') == 'height']
        if height_axes:
            ds = ds.squeeze(height_axes, drop=True)
        # CDO can preserve the input's forecast cycle order across the remap.
        if 'time' in ds.indexes and not ds.indexes['time'].is_monotonic_increasing:
            ds = ds.sortby('time')
        if ds is not source:
            ds.set_close(source.close)
        return ds
    except Exception:
        source.close()
        raise


def verify_remap(path, config, payload):
    """Check remapped coordinates and time inventory, and read every data chunk."""
    import numpy as np
    from merge_cerra import grib_names, request_inventory, valid_times

    inventory = request_inventory(payload, config)
    names = {name for name, _, _ in inventory}
    wind_name = grib_names(config).get('10m_wind_direction')
    if wind_name in names:
        names.remove(wind_name)
        names.update(('wind_sin', 'wind_cos'))
    with open_remap(path) as ds:
        if names.intersection(PARAMETERS.values()):
            require_stress_provenance(ds.attrs, path)
        if set(ds.data_vars) != names or 'time' not in ds.coords:
            raise ValueError(f'Unexpected remapped inventory: {path}')
        if not np.array_equal(ds.time.values, valid_times(inventory)):
            raise ValueError(f'Unexpected remapped times: {path}')
        d = config['domain']
        for name, lo, hi in [('lon', d['west'], d['east']), ('lat', d['south'], d['north'])]:
            axis = np.linspace(lo, hi, round((hi-lo)/d['resolution_degrees'])+1)
            if name not in ds.coords or ds[name].shape != axis.shape or not np.allclose(
                    ds[name].values, axis, rtol=0, atol=1e-5):
                raise ValueError(f'Unexpected {name} grid: {path}')
        for name in sorted(names):
            data = ds[name]
            if set(data.dims) != {'time', 'lat', 'lon'}:
                raise ValueError(f'Unexpected remapped dimensions for {name}: {path}')
            for i in range(0, ds.sizes['time'], 24):
                values = data.isel(time=slice(i, i + 24)).values
                if np.isinf(values).any():
                    raise ValueError(f'Infinite remapped data for {name}: {path}')
                if not np.isfinite(values).any(axis=(data.get_axis_num('lat'), data.get_axis_num('lon'))).all():
                    raise ValueError(f'Empty remapped field for {name}: {path}')


def interpolate_block(config, block_id, dry_run=False):
    """Remap a block’s GRIB files and check the resulting target grid."""
    from database import connect, start_step, complete_step, fail_step, update_block_status
    from download_cerra import requests
    from merge_cerra import grib_names, request_inventory
    root = (CONFIG.parent / config['paths']['root']).resolve()
    grid = root / 'grid.txt'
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
    if config['processing']['interpolation'] != 'linear':
        raise ValueError('Only linear interpolation implemented')
    circular = config['processing']['circular_variables']
    if circular != ['wdir10']:
        raise ValueError('Unsupported circular variable configuration')
    wind_name = grib_names(config)['10m_wind_direction']
    wind_expression = ('wind_sin=sin(wdir10*0.017453292519943295);'
                       'wind_cos=cos(wdir10*0.017453292519943295);')
    # Use the CPU allocation exposed by Slurm when running as a batch job.
    threads = str(os.getenv('SLURM_CPUS_PER_TASK', config['slurm']['cpus_per_task']))
    base = ['cdo','-O','-P',threads,'-f','nc4']
    def run(*args):
        """Run CDO with the configured output options."""
        cmd = base + list(map(str,args))
        print(' '.join(cmd), flush=True)
        if not dry_run:
            subprocess.run(cmd, check=True)
    # Materialize the target grid only when processing is enabled.
    if not dry_run:
        target_dir.mkdir(parents=True, exist_ok=True)
        grid.write_text(generate_grid(config))
    sources = {key: filename for key, filename, status in rows if status == 'COMPLETED'}
    for key, payload in expected.items():
        output = target_dir / f'{key}.nc'
        partial = target_dir / f'{key}.part.nc'
        ordinary = target_dir / f'{key}.ordinary.nc'
        wind = target_dir / f'{key}.wind.nc'
        stress_grib = target_dir / f'{key}.stress.grib'
        stress = target_dir / f'{key}.stress.nc'
        inventory = request_inventory(payload, config)
        stress_names = set(PARAMETERS.values())
        stress_pairs = {(cycle, lead) for name, cycle, lead in inventory if name in stress_names}
        has_wind = any(name == wind_name for name, _, _ in inventory)
        intermediates = (ordinary, wind, stress_grib, stress)
        if not dry_run:
            for candidate in (output, partial):
                if candidate.is_file():
                    try:
                        verify_remap(candidate, config, payload)
                    except (ValueError, KeyError, OSError):
                        continue
                    if candidate == partial:
                        candidate.replace(output)
                    break
            else:
                candidate = None
            for orphan in (partial, *intermediates):
                orphan.unlink(missing_ok=True)
            if candidate is not None:
                continue
            output.unlink(missing_ok=True)
        if key not in sources:
            if dry_run:
                continue
            raise RuntimeError(f'Missing completed download: {key}')
        source = Path(sources[key])
        event = None if dry_run else start_step(block_id,'INTERPOLATING')
        try:
            exclude = sorted(stress_names) if stress_pairs else []
            if has_wind:
                exclude.append(wind_name)
            if not exclude:
                run(f'remapbil,{grid}', source, partial)
            else:
                parts = [ordinary]
                if stress_pairs and not dry_run:
                    write_rotated_stress(source, stress_grib, stress_pairs)
                run(f'remapbil,{grid}', f'-delname,{",".join(exclude)}', source, ordinary)
                if has_wind:
                    # Preserve circular direction as two independently remapped components.
                    run(f'remapbil,{grid}', f'-expr,{wind_expression}',
                        f'-chname,{wind_name},wdir10', f'-selname,{wind_name}', source, wind)
                    parts.append(wind)
                if stress_pairs:
                    run(f'remapbil,{grid}', stress_grib, stress)
                    parts.append(stress)
                run('merge', *parts, partial)
            if not dry_run:
                if stress_pairs:
                    from netCDF4 import Dataset

                    with Dataset(partial, 'r+') as ds:
                        ds.setncatts(PROVENANCE)
                verify_remap(partial, config, payload)
                # Publish the intermediate remap after it passes the grid check.
                partial.replace(output)
                complete_step(event)
        except Exception as exc:
            if event is not None:
                fail_step(event,exc)
            raise
        finally:
            if not dry_run:
                for intermediate in intermediates:
                    intermediate.unlink(missing_ok=True)
    if not dry_run:
        update_block_status(block_id,'INTERPOLATED')


def main():
    """Parse the block ID and run the remapping stage from the command line."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--block-id', type=int)
    args = parser.parse_args()
    config = json.loads(CONFIG.read_text())
    if args.block_id is not None:
        interpolate_block(config, args.block_id, args.dry_run)
        return
    grid = generate_grid(config)
    print(grid, end='')
    if not args.dry_run:
        path = (CONFIG.parent / config['paths']['root']).resolve() / 'grid.txt'
        path.write_text(grid)
        print(f'Grid written to {path}')


if __name__ == '__main__':
    main()
