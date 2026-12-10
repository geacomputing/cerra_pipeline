"""Remap downloaded CERRA data to the configured latitude–longitude grid.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import json
import subprocess
import os
from decimal import Decimal
from pathlib import Path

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


def interpolate_block(config, block_id, dry_run=False):
    """Remap a block’s GRIB files and check the resulting target grid."""
    from database import connect, start_step, complete_step, fail_step, update_block_status
    from download_cerra import requests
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
    expected = {key for _,key,_ in requests(config, block[0], block[1])}
    if block[2] not in ('DOWNLOADED', 'INTERPOLATED'):
        raise RuntimeError(f'Block not ready: {block[2]}')
    if {r[0] for r in rows if r[2]=='COMPLETED'} != expected:
        raise RuntimeError('Missing completed downloads')
    if config['processing']['interpolation'] != 'linear':
        raise ValueError('Only linear interpolation implemented')
    circular = config['processing']['circular_variables']
    if circular != ['wdir10']:
        raise ValueError('Unsupported circular variable configuration')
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
    for key, filename, status in rows:
        if status != 'COMPLETED':
            continue
        source = Path(filename)
        if not source.is_file():
            raise FileNotFoundError(source)
        event = None if dry_run else start_step(block_id,'INTERPOLATING')
        try:
            output = target_dir / f'{key}.nc'
            partial = target_dir / f'{key}.part.nc'
            # The previous-cycle file contains accumulated fields and needs only ordinary remapping.
            if key.startswith('previous_forecast_'):
                run(f'remapbil,{grid}',source,partial)
            else:
                # Preserve circular direction as two independently remapped components.
                ordinary = target_dir / f'{key}.ordinary.nc'
                wind = target_dir / f'{key}.wind.nc'
                run(f'remapbil,{grid}','-delname,wdir10',source,ordinary)
                run(f'remapbil,{grid}', '-expr=wind_sin=sin(wdir10*0.017453292519943295);wind_cos=cos(wdir10*0.017453292519943295);','-selname,wdir10',source,wind)
                run('merge',ordinary,wind,partial)
            if not dry_run:
                import xarray as xr
                import numpy as np
                with xr.open_dataset(partial) as ds:
                    d = config['domain']
                    for name, lo, hi in [('lon',d['west'],d['east']),('lat',d['south'],d['north'])]:
                        # Verify that CDO produced the intended coordinate values.
                        expected_axis = np.linspace(lo,hi,round((hi-lo)/d['resolution_degrees'])+1)
                        if name not in ds.coords or not np.allclose(ds[name].values,expected_axis,rtol=0,atol=1e-5):
                            raise ValueError(f'Unexpected {name} grid')
                    if not key.startswith('previous_forecast_') and not {'wind_sin','wind_cos'}.issubset(ds.data_vars):
                        raise ValueError('Missing circular wind components')
                # Publish the intermediate remap after it passes the grid check.
                partial.replace(output)
                if not key.startswith('previous_forecast_'):
                    ordinary.unlink(missing_ok=True)
                    wind.unlink(missing_ok=True)
                complete_step(event)
        except Exception as exc:
            if event is not None:
                fail_step(event,exc)
            raise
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
