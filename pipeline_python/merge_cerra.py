"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Assemble cropped CERRA analyses and forecasts into hourly NetCDF data.

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path
import numpy as np
import xarray as xr
from cerra_stress import HOURLY_METADATA, PARAMETERS, PROVENANCE, require_stress_provenance
from database import connect, start_step, complete_step, fail_step, update_block_status
from download_cerra import requests
from process_cerra import open_remap
from native_grid import check_grid
from field_metadata import UNITS, STATE_TIME, FLUX_TIME, native_unit

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'


class GRIBInventoryError(ValueError):
    """The delivered GRIB fields differ from the request."""


# Native CERRA short names for CDS request variables with different output names.
CERRA_GRIB_NAMES = {
    '10m_wind_direction': '10wdir',
    '10m_wind_speed': '10si',
    '2m_relative_humidity': '2r',
    '2m_temperature': '2t',
    'momentum_flux_at_the_surface_u_component': 'tisemf',
    'momentum_flux_at_the_surface_v_component': 'tisnmf',
}


def grib_names(config):
    outputs = {**config['cds']['state_variables'], **config['cds']['accumulated_variables']}
    return {variable: CERRA_GRIB_NAMES.get(variable, name) for variable, name in outputs.items()}


def request_inventory(req, config):
    names = grib_names(config)
    refs = [datetime.strptime(f"{req['year'][0]}{req['month'][0]}{day}{hour}", '%Y%m%d%H:%M')
            for day in req['day'] for hour in req['time']]
    return {(names[name], ref, int(lead)) for name in req['variable']
            for ref in refs for lead in req.get('leadtime_hour', [0])}


def valid_times(inventory):
    return np.array(sorted({np.datetime64(ref + timedelta(hours=lead), 'ns')
                            for _, ref, lead in inventory}))


def verify_grib(path, req, config, reference=None):
    """Check the GRIB inventory and return its sorted unique valid times."""
    import eccodes as ec
    # Translate CDS names into the short names expected in decoded GRIB messages.
    flux = {grib_names(config)[variable] for variable in config['cds']['accumulated_variables']}
    outputs = {grib_names(config)[variable]: output for variable, output in
               {**config['cds']['state_variables'], **config['cds']['accumulated_variables']}.items()}
    if reference is not None:
        reference.begin(path, config)
    seen = set()
    try:
        with open(path, 'rb') as f:
            end = 0
            while (g := ec.codes_grib_new_from_file(f)) is not None:
                try:
                    if ec.codes_get_message_offset(g) != end:
                        raise ValueError(f'Unexpected bytes between GRIB messages: {path}')
                    end += ec.codes_get_message_size(g)
                    name = ec.codes_get(g, 'shortName')
                    ref = datetime.strptime(f"{ec.codes_get(g,'dataDate'):08d}{ec.codes_get(g,'dataTime'):04d}", '%Y%m%d%H%M')
                    lead = int(ec.codes_get(g, 'endStep'))
                    valid = datetime.strptime(f"{ec.codes_get(g,'validityDate'):08d}{ec.codes_get(g,'validityTime'):04d}", '%Y%m%d%H%M')
                    context = f'{path}: {name}, cycle {ref:%Y-%m-%d %H:%M} UTC, lead +{lead} h'
                    if valid != ref + timedelta(hours=lead):
                        raise ValueError(f'{context}: unexpected lead units')
                    if name in flux and (ec.codes_get(g, 'stepType') != 'accum' or int(ec.codes_get(g, 'startStep')) != 0):
                        raise ValueError(f'{context}: not cumulative from forecast origin')
                    key = (name, ref, lead)
                    if name in outputs:
                        native_unit(outputs[name], ec.codes_get(g, 'units'))
                    if key in seen:
                        raise GRIBInventoryError(f'{context}: duplicate GRIB message')
                    if name in PARAMETERS.values():
                        if (ec.codes_get(g, 'uvRelativeToGrid') != 1 or
                                ec.codes_get(g, 'paramId') not in PARAMETERS or
                                ec.codes_get(g, 'scanningMode') != 64):
                            raise ValueError(f'{context}: unsupported stress basis or scan')
                    values = ec.codes_get_values(g)
                    if reference is not None:
                        reference.capture(ec, g, key, values)
                    seen.add(key)
                finally:
                    ec.codes_release(g)
            if end != path.stat().st_size:
                raise ValueError(f'Unexpected trailing bytes: {path}')
    except ec.GribInternalError as exc:
        raise ValueError(f'Corrupt GRIB {path}: {exc}') from exc
    wanted = request_inventory(req, config)
    if seen != wanted:
        raise GRIBInventoryError(f'{path}: GRIB metadata mismatch: missing {sorted(wanted-seen)[:5]}, unexpected {sorted(seen-wanted)[:5]}')
    return valid_times(seen)


def canonical_wind_direction(direction):
    """Wrap only the observed GRIB packing overshoot, preserving all other checks."""
    # The source uses a 2**-7 degree step. Half a step is the rounding bound.
    # An angle just above 360 is equivalent to the same angle minus one turn.
    overshoot = (direction > 360) & (direction <= 360 + 2**-8)
    return direction.where(~overshoot, direction - 360)


def checked_concat(arrays):
    """Join datasets on matching grids and reject duplicate timestamps."""
    # Require exact agreement on non-time dimensions before combining files.
    a = xr.concat(arrays, dim='time', join='exact', coords='minimal', compat='equals').sortby('time')
    if not a.get_index('time').is_unique:
        raise ValueError('Duplicate timestamps')
    return a


def validate_temporal_settings(config):
    """Require the cycles and accumulation convention implemented by the hourly merge."""
    p = config['processing']
    cds = config['cds']
    if cds['dataset'] != 'reanalysis-cerra-single-levels':
        raise ValueError('Stress convention is specific to CERRA single levels')
    if (cds['forecast_lead_hours'] != [1, 2, 3]
            or p['state_forecast_lead_hours'] != [1, 2]
            or cds['analysis_hours_utc'] != [f'{h:02d}:00' for h in range(0, 24, 3)]
            or cds['previous_day_forecast_hour'] != '21:00'
            or not cds['download_previous_day_forecast'] or not p['prefer_analysis']
            or not p['deaccumulate'] or not p['convert_accumulations_to_hourly_rates']
            or p['accumulation_interval_seconds'] != 3600 or p['output_frequency_hours'] != 1
            or p['flux_timestamp'] != 'interval_end'):
        raise ValueError('Unsupported temporal configuration')


def merge_block(block_id, config, dry_run=False):
    """Combine hourly state fields and accumulation rates for a block."""
    p = config['processing']; cds = config['cds']; root = (CONFIG.parent / config['paths']['root']).resolve()
    validate_temporal_settings(config)
    with connect() as conn:
        block = conn.execute('SELECT start_date,end_date,status FROM blocks WHERE id=%s',(block_id,)).fetchone()
    if not block or block[2] not in ('INTERPOLATED','MERGED'):
        raise RuntimeError(f'Block not ready: {block}')
    plan = list(requests(config,block[0],block[1]))
    tmp = root / config['paths']['temporary'] / f'block_{block_id:06d}'
    target = tmp / 'hourly.nc'
    for kind,key,req in plan:
        if not (tmp / f'{key}.nc').is_file():
            raise FileNotFoundError(key)
        print(kind, key, flush=True)
    if dry_run:
        return
    event = start_step(block_id,'MERGING')
    opened = []
    native_names = grib_names(config)
    configured_names = {**cds['state_variables'], **cds['accumulated_variables']}
    output_names = {native_names[variable]: name for variable, name in configured_names.items()
                    if native_names[variable] != name}
    try:
        # Keep the previous forecast separate until assembling the accumulation series.
        groups = {'analysis':[], 'forecast':[], 'previous_forecast':[]}
        for kind,key,req in plan:
            inventory = request_inventory(req, config)
            times = valid_times(inventory)
            ds = open_remap(tmp / f'{key}.nc'); opened.append(ds)
            mapping = check_grid(ds, config)
            if ds.attrs['source_grid'] != opened[0].attrs['source_grid']:
                raise ValueError('Different native grids across products')
            stress_names = {name for name, _, _ in inventory} & set(PARAMETERS.values())
            if stress_names:
                require_stress_provenance(ds.attrs, tmp / f'{key}.nc')
                if not stress_names.issubset(ds.data_vars):
                    raise ValueError(f'{key}: missing cropped stress components')
            # Cross-check each cropped time axis against its original request.
            if not np.array_equal(ds.time.values.astype('datetime64[ns]'),times):
                raise ValueError(f'CDO time axis differs from GRIB: {key}')
            # Keep the existing output aliases.
            renamed = ds.rename({native: output for native, output in output_names.items()
                                 if native in ds})
            for name in renamed.data_vars:
                native_unit(name, renamed[name].attrs.get('units'))
            groups[kind].append(renamed)
        state = list(cds['state_variables'].values()); flux = list(cds['accumulated_variables'].values())
        names = state
        an = checked_concat([ds[names] for ds in groups['analysis']])
        fc = checked_concat([ds[names] for ds in groups['forecast']])
        # Use the analyses at cycle times and forecasts at the intervening hours.
        fc = fc.isel(time=np.flatnonzero(fc.time.dt.hour.values % 3 != 0))
        result = checked_concat([an,fc])
        if 'wdir10' in result:
            result['wdir10'] = canonical_wind_direction(result['wdir10'])
        # Include the preceding cycle to compute the first interval ending at midnight.
        acc = checked_concat([ds[flux] for ds in groups['previous_forecast']+groups['forecast']])
        for v in flux:
            a = acc[v]
            # At lead 1 the cumulative amount starts at zero; otherwise subtract previous lead.
            rate = xr.where(a.time.dt.hour % 3 == 1,a,a-a.shift(time=1))/p['accumulation_interval_seconds']
            rate.attrs = dict(a.attrs)
            rate.attrs.update(units=UNITS[v], **FLUX_TIME)
            if v in HOURLY_METADATA:
                # Replace GRIB accumulation and grid-basis metadata with hourly stress metadata.
                rate.attrs = dict(HOURLY_METADATA[v])
            result[v] = rate.sel(time=result.time)
        for v in state:
            result[v].attrs.update(STATE_TIME)
        if HOURLY_METADATA.keys() & set(flux):
            result.attrs.update(PROVENANCE)
        # Build the full hourly grid through the last day’s 23:00 UTC timestamp.
        expected = np.arange(np.datetime64(block[0],'h'),np.datetime64(block[1],'h')+np.timedelta64(24,'h'),np.timedelta64(1,'h'))
        if not np.array_equal(result.time.values,expected): raise ValueError('Incomplete hourly axis')
        if set(result.data_vars)!=set(state+flux): raise ValueError('Unexpected output variables')
        # Write an intermediate file and reopen it before making it available for publication.
        partial = target.with_suffix('.part.nc')
        result.attrs['source_grid'] = opened[0].attrs['source_grid']
        result.time.attrs['timezone'] = 'UTC'
        for field in result.data_vars.values():
            field.encoding.pop('grid_mapping', None)
            field.attrs['grid_mapping'] = mapping
        result.to_netcdf(partial,engine='netcdf4',format=p['output_format'],encoding={v:{'dtype':p['output_dtype'],'zlib':True,'complevel':p['compression_level']} for v in result.data_vars})
        with xr.open_dataset(partial, decode_coords='all') as check:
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

