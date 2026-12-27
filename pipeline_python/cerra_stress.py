"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Rotate CERRA's accumulated surface momentum flux on the native GRIB grid.

import numpy as np


PARAMETERS = {235017: 'tisemf', 235018: 'tisnmf'}
OUTPUT_NAMES = {'ewss', 'nsss'}
PROVENANCE = {
    'stress_vector_basis': 'geographic_east_north',
    'stress_processing_version': '2',
    'stress_native_order': 'tisnmf=x,tisemf=y',
}
HOURLY_METADATA = {
    name: {
        'long_name': f'Geographic {direction} surface stress',
        'units': 'N m-2',
        'cell_methods': 'time: mean (interval: 1 hour)',
        'time_convention': 'average over the hour ending at the timestamp (UTC)',
        'comment': 'CERRA prescribed total surface momentum flux',
    }
    for name, direction in [('ewss', 'eastward'), ('nsss', 'northward')]
}


def require_stress_provenance(attrs, path):
    if any(attrs.get(key) != value for key, value in PROVENANCE.items()):
        raise ValueError(f'{path}: legacy or unknown CERRA stress processing; reprocess from GRIB')


def check_hourly_stress(dataset, path, config):
    """Verify stress metadata on hourly staging files and published archives."""
    names = OUTPUT_NAMES.intersection(config['cds']['accumulated_variables'].values())
    if names:
        require_stress_provenance(dataset.attrs, path)
    for name in sorted(names):
        if name not in dataset or any(dataset[name].attrs.get(key) != value
                                      for key, value in HOURLY_METADATA[name].items()):
            raise ValueError(f'{path}: missing or incorrect hourly stress metadata for {name}')


def rotate_crop(path, geometry):
    """CERRA single levels only. Exchange native components before rotation."""
    from netCDF4 import Dataset

    if geometry['Latin1InDegrees'] != geometry['Latin2InDegrees']:
        raise ValueError('Unexpected CERRA Lambert projection')
    with Dataset(path, 'r+') as ds:
        if 'stress_processing_version' in ds.ncattrs():
            raise ValueError('Refusing to rotate a processed crop twice')
        angle = np.sin(np.radians(geometry['Latin1InDegrees'])) * np.radians(
            (ds['lon'][:] - geometry['LoVInDegrees'] + 180) % 360 - 180)
        east, north = ds['tisemf'], ds['tisnmf']
        if east.dimensions != north.dimensions or east.dimensions != ('time','y','x'):
            raise ValueError('Stress grid mismatch')
        for i in range(0, len(east), 24):
            part = slice(i, min(i+24, len(east)))
            # The observed CERRA component labels are reversed relative to wind.
            x, y = north[part].astype(float), east[part].astype(float)
            east[part] = x*np.cos(angle) + y*np.sin(angle)
            north[part] = y*np.cos(angle) - x*np.sin(angle)
        ds.setncatts(PROVENANCE)
