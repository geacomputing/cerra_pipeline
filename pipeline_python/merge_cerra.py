"""Assemble remapped CERRA analyses and forecasts into hourly NetCDF data.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import json
from pathlib import Path
import numpy as np
import xarray as xr
from database import connect, start_step, complete_step, fail_step, update_block_status
from download_cerra import requests

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'


def verify_grib(path, req, config):
    """Check the GRIB inventory and return its sorted unique valid times."""
    import eccodes as ec
    from datetime import datetime, timedelta
    # Translate CDS names into the short names expected in decoded GRIB messages.
    flux = set(config['cds']['accumulated_variables'].values())
    expected = {config['cds']['state_variables'].get(v, config['cds']['accumulated_variables'].get(v)) for v in req['variable']}
    seen = set()
    with open(path, 'rb') as f:
        while (g := ec.codes_grib_new_from_file(f)) is not None:
            try:
                name = ec.codes_get(g, 'shortName')
                ref = datetime.strptime(f"{ec.codes_get(g,'dataDate'):08d}{ec.codes_get(g,'dataTime'):04d}", '%Y%m%d%H%M')
                lead = int(ec.codes_get(g,'endStep'))
                valid = datetime.strptime(f"{ec.codes_get(g,'validityDate'):08d}{ec.codes_get(g,'validityTime'):04d}", '%Y%m%d%H%M')
                # Check that each valid time matches the forecast cycle plus its lead in hours.
                if valid != ref + timedelta(hours=lead):
                    raise ValueError(f'Unexpected lead units: {path}')
                # The rate calculation assumes each accumulation starts at the forecast origin.
                if name in flux and (ec.codes_get(g,'stepType') != 'accum' or int(ec.codes_get(g,'startStep')) != 0):
                    raise ValueError(f'{name}: not cumulative from forecast origin')
                key = (name, ref, lead)
                if key in seen:
                    raise ValueError(f'Duplicate GRIB message: {key}')
                seen.add(key)
            finally:
                ec.codes_release(g)
    # Compare the observed inventory with every variable, cycle, and lead requested.
    refs = [datetime.strptime(f"{req['year']}{req['month']}{day}{hour}", '%Y%m%d%H:%M') for day in req['day'] for hour in req['time']]
    wanted = {(name, ref, int(lead)) for name in expected for ref in refs for lead in req.get('leadtime_hour',[0])}
    if seen != wanted:
        raise ValueError(f'GRIB metadata mismatch: missing {list(wanted-seen)[:5]}, unexpected {list(seen-wanted)[:5]}')
    return np.array(sorted({np.datetime64(ref + timedelta(hours=lead),'ns') for _,ref,lead in seen}))


def checked_concat(arrays):
    """Join datasets on matching grids and reject duplicate timestamps."""
    # Require exact agreement on non-time dimensions before combining files.
    a = xr.concat(arrays, dim='time', join='exact').sortby('time')
    if not a.get_index('time').is_unique:
        raise ValueError('Duplicate timestamps')
    return a


def merge_block(block_id, config, dry_run=False):
    """Combine hourly state fields and accumulation rates for a block."""
    p = config['processing']; cds = config['cds']; root = (CONFIG.parent / config['paths']['root']).resolve()
    # The hourly merge below assumes three-hour analysis cycles and fixed lead coverage.
    if (cds['forecast_lead_hours'] != [1,2,3] or p['state_forecast_lead_hours'] != [1,2] or cds['analysis_hours_utc'] != [f'{h:02d}:00' for h in range(0,24,3)] or cds['previous_day_forecast_hour'] != '21:00' or not cds['download_previous_day_forecast'] or not p['prefer_analysis'] or not p['deaccumulate'] or not p['convert_accumulations_to_hourly_rates'] or p['accumulation_interval_seconds'] != 3600 or p['output_frequency_hours'] != 1 or p['flux_timestamp'] != 'interval_end'):
        raise ValueError('Unsupported temporal configuration')
    with connect() as conn:
        block = conn.execute('SELECT start_date,end_date,status FROM blocks WHERE id=%s',(block_id,)).fetchone()
        rows = conn.execute('SELECT product_type,file_path,status FROM downloads WHERE block_id=%s',(block_id,)).fetchall()
    if not block or block[2] not in ('INTERPOLATED','MERGED'):
        raise RuntimeError(f'Block not ready: {block}')
    paths = {k:Path(f) for k,f,s in rows if s=='COMPLETED'}
    plan = list(requests(config,block[0],block[1]))
    tmp = root / config['paths']['temporary'] / f'block_{block_id:06d}'
    target = tmp / 'hourly.nc'
    for kind,key,req in plan:
        if not paths[key].is_file() or not (tmp / f'{key}.nc').is_file():
            raise FileNotFoundError(key)
        print(kind, key, flush=True)
    if dry_run:
        return
    event = start_step(block_id,'MERGING')
    opened = []
    try:
        # Keep the previous forecast separate until assembling the accumulation series.
        groups = {'analysis':[], 'forecast':[], 'previous_forecast':[]}
        for kind,key,req in plan:
            times = verify_grib(paths[key],req,config)
            ds = xr.open_dataset(tmp / f'{key}.nc'); opened.append(ds)
            # Cross-check the remapped NetCDF time axis against the original GRIB metadata.
            if not np.array_equal(ds.time.values.astype('datetime64[ns]'),times):
                raise ValueError(f'CDO time axis differs from GRIB: {key}')
            groups[kind].append(ds)
        state = list(cds['state_variables'].values()); flux = list(cds['accumulated_variables'].values())
        names = [v for v in state if v!='wdir10'] + ['wind_sin','wind_cos']
        an = checked_concat([ds[names] for ds in groups['analysis']])
        fc = checked_concat([ds[names] for ds in groups['forecast']])
        # Use the analyses at cycle times and forecasts at the intervening hours.
        fc = fc.isel(time=np.flatnonzero(fc.time.dt.hour.values % 3 != 0))
        result = checked_concat([an,fc])
        # Recover degrees from the two remapped components and mask near-zero vector magnitudes.
        result['wdir10'] = (np.rad2deg(np.arctan2(result.wind_sin,result.wind_cos)) % 360).where(np.hypot(result.wind_sin,result.wind_cos)>1e-8)
        result.wdir10.attrs['units']='degree'
        result = result.drop_vars(['wind_sin','wind_cos'])
        # Include the preceding cycle to compute the first interval ending at midnight.
        acc = checked_concat([ds[flux] for ds in groups['previous_forecast']+groups['forecast']])
        for v in flux:
            a = acc[v]
            # At lead 1 the cumulative amount starts at zero; otherwise subtract previous lead.
            rate = xr.where(a.time.dt.hour % 3 == 1,a,a-a.shift(time=1))/p['accumulation_interval_seconds']
            rate.attrs = dict(a.attrs)
            units = {'tp':'m s-1','eva':'m s-1','ewss':'N m-2','nsss':'N m-2'}
            native = a.attrs.get('units','')
            if v in ('tp','eva'):
                if native in ('kg m-2','kg m**-2','kg/m^2'): units[v]='kg m-2 s-1'
                elif native not in ('m','m of water equivalent'): raise ValueError(f'Unexpected units for {v}: {native}')
            rate.attrs.update(units=units.get(v,'W m-2'),time_convention='end of hourly accumulation interval')
            result[v] = rate.sel(time=result.time)
        # Build the full hourly grid through the last day’s 23:00 UTC timestamp.
        expected = np.arange(np.datetime64(block[0],'h'),np.datetime64(block[1],'h')+np.timedelta64(24,'h'),np.timedelta64(1,'h'))
        if not np.array_equal(result.time.values,expected): raise ValueError('Incomplete hourly axis')
        if set(result.data_vars)!=set(state+flux): raise ValueError('Unexpected output variables')
        # Write an intermediate file and reopen it before making it available for publication.
        partial = target.with_suffix('.part.nc')
        result.to_netcdf(partial,engine='netcdf4',format=p['output_format'],encoding={v:{'dtype':p['output_dtype'],'zlib':True,'complevel':p['compression_level']} for v in result.data_vars})
        with xr.open_dataset(partial) as check:
            if not np.array_equal(check.time.values,expected) or set(check.data_vars)!=set(state+flux): raise ValueError('Intermediate output validation failed')
        partial.replace(target)
        complete_step(event); update_block_status(block_id,'MERGED')
        print(target)
    except Exception as exc:
        fail_step(event,exc); raise
    finally:
        for ds in opened: ds.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser(); parser.add_argument('--block-id',type=int,required=True); parser.add_argument('--dry-run',action='store_true'); args=parser.parse_args()
    merge_block(args.block_id,json.loads(CONFIG.read_text()),args.dry_run)

