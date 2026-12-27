"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Rectangular slices of CERRA's native Lambert grid.

from functools import lru_cache
import json

import numpy as np
from pyproj import Proj


def bounds(config):
    w, e, s, n = (float(config['domain'][k]) for k in ('west', 'east', 'south', 'north'))
    if not (-180 <= w < e <= 360 and -90 <= s < n <= 90):
        raise ValueError('Invalid domain')
    return w, e, s, n


def source_grid(path):
    import eccodes as ec

    with path.open('rb') as stream:
        msg = ec.codes_grib_new_from_file(stream)
        if msg is None:
            raise ValueError(f'Empty GRIB: {path}')
        try:
            if ec.codes_get(msg, 'gridType') != 'lambert' or ec.codes_get(msg, 'scanningMode') != 64:
                raise ValueError(f'Expected CERRA Lambert grid in increasing x/y order: {path}')
            keys = ('Nx', 'Ny', 'DxInMetres', 'DyInMetres', 'longitudeOfFirstGridPointInDegrees',
                    'latitudeOfFirstGridPointInDegrees', 'LoVInDegrees', 'LaDInDegrees',
                    'Latin1InDegrees', 'Latin2InDegrees', 'radius')
            return json.dumps({k: ec.codes_get(msg, k) for k in keys})
        finally:
            ec.codes_release(msg)


@lru_cache(maxsize=4)
def crop(geometry, domain):
    g = json.loads(geometry)
    proj = Proj(proj='lcc', lon_0=g['LoVInDegrees'], lat_0=g['LaDInDegrees'],
                lat_1=g['Latin1InDegrees'], lat_2=g['Latin2InDegrees'], R=g['radius'])
    x0, y0 = proj(g['longitudeOfFirstGridPointInDegrees'], g['latitudeOfFirstGridPointInDegrees'])
    x = x0 + np.arange(g['Nx']) * g['DxInMetres']
    y = y0 + np.arange(g['Ny']) * g['DyInMetres']
    lon, lat = proj(*np.meshgrid(x, y), inverse=True)
    w, e, s, n = domain
    rows, cols = np.nonzero(((lon - w) % 360 <= e - w) & (lat >= s) & (lat <= n))
    if not rows.size:
        raise ValueError('Domain contains no CERRA grid points')
    i, j = slice(cols.min(), cols.max()+1), slice(rows.min(), rows.max()+1)
    operator = f'selindexbox,{i.start+1},{i.stop},{j.start+1},{j.stop}'
    return operator, {'x': x[i], 'y': y[j], 'lon': lon[j, i].copy(), 'lat': lat[j, i].copy()}


def attach_grid(path, geometry, domain):
    """CDO resets projected axes to zero on selection. Restore absolute metres."""
    from netCDF4 import Dataset

    _, coords = crop(geometry, domain)
    with Dataset(path, 'r+') as ds:
        ds.source_grid = geometry
        for axis in ('x', 'y'):
            ds[axis][:] = coords[axis]
        for name, standard, units in [('lon', 'longitude', 'degrees_east'),
                                      ('lat', 'latitude', 'degrees_north')]:
            var = ds.variables.get(name) or ds.createVariable(name, 'f8', ('y', 'x'))
            var.standard_name, var.units = standard, units
            var[:] = coords[name]
        for var in ds.variables.values():
            if 'time' in var.dimensions and 'x' in var.dimensions:
                var.coordinates = 'lat lon'


def check_grid(ds, config):
    if 'source_grid' not in ds.attrs:
        raise ValueError('Missing native CERRA grid')
    geometry = ds.attrs['source_grid']
    _, coords = crop(geometry, bounds(config))
    for name, values in coords.items():
        dims = (name,) if values.ndim == 1 else ('y', 'x')
        if name not in ds.coords or ds[name].dims != dims or not np.array_equal(ds[name], values):
            raise ValueError(f'Incorrect {name} axis')
    mappings = {v.encoding.get('grid_mapping') for v in ds.data_vars.values()}
    if len(mappings) != 1 or next(iter(mappings)) not in ds.coords:
        raise ValueError('Missing native grid mapping')
    mapping = mappings.pop()
    attrs = ds[mapping].attrs
    g = json.loads(geometry)
    if (attrs.get('grid_mapping_name') != 'lambert_conformal_conic'
            or attrs.get('earth_radius') != g['radius']
            or attrs.get('longitude_of_central_meridian') != g['LoVInDegrees']
            or attrs.get('latitude_of_projection_origin') != g['LaDInDegrees']
            or not np.all(np.asarray(attrs.get('standard_parallel')) ==
                          [g['Latin1InDegrees'], g['Latin2InDegrees']])):
        raise ValueError('Incorrect Lambert projection')
    return mapping
