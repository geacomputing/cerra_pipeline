"""Rotate CERRA's accumulated surface momentum flux on the native GRIB grid."""

from datetime import datetime, timedelta

import numpy as np


PARAMETERS = {235017: 'tisemf', 235018: 'tisnmf'}
OUTPUT_NAMES = {'ewss', 'nsss'}
PROVENANCE = {
    'stress_vector_basis': 'geographic_east_north',
    'stress_processing_version': '1',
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


def timestamp(ec, message, date_key, time_key):
    date = ec.codes_get_long(message, date_key)
    time = ec.codes_get_long(message, time_key)
    return datetime.strptime(f'{date:08d}{time:04d}', '%Y%m%d%H%M')


def lambert_rotation(ec, message):
    def get(key):
        if not ec.codes_is_defined(message, key) or ec.codes_is_missing(message, key):
            raise ValueError(f'missing Lambert metadata: {key}')
        return ec.codes_get(message, key)

    if get('gridType') != 'lambert' or get('projectionCentreFlag') & 64:
        raise ValueError('grid-relative stress requires a single Lambert conformal cone')
    if get('shapeOfTheEarth') not in (0, 1, 6, 8):
        raise ValueError('grid-relative CERRA stress requires a spherical Lambert grid')
    # Keep both the coordinates and the values in ecCodes scan order. With
    # regular scanning the i/j signs and consecutive-axis flag therefore act
    # identically on both arrays. They do not change the increasing X/Y basis.
    if get('alternativeRowScanning'):
        raise ValueError('alternating GRIB scan rows are unsupported for stress rotation')
    first, second = np.deg2rad([get('Latin1InDegrees'), get('Latin2InDegrees')])
    central_lon = get('LoVInDegrees')
    if max(abs(first), abs(second)) >= np.pi / 2:
        raise ValueError('invalid Lambert standard parallels')
    if np.isclose(first, second, rtol=0, atol=1e-12):
        cone = np.sin(first)
    else:
        cone = np.log(np.cos(first) / np.cos(second)) / np.log(
            np.tan(np.pi / 4 + second / 2) / np.tan(np.pi / 4 + first / 2))
    if not np.isfinite(cone) or cone == 0:
        raise ValueError('invalid Lambert cone constant')
    lon = ec.codes_get_array(message, 'longitudes')
    if not np.isfinite(lon).all():
        raise ValueError('invalid native grid longitudes')
    # East of the central meridian on a northern cone, increasing native X
    # points south of east. Geographic components are R(-convergence) @ (X,Y).
    angle = cone * np.deg2rad((lon - central_lon + 180) % 360 - 180)
    return np.cos(angle), np.sin(angle)


def write_rotated_stress(source, destination, expected_pairs):
    """Write only stress messages, keeping the scalar GRIB input intact for CDO."""
    import eccodes as ec

    pairs = {}
    with source.open('rb') as stream:
        # Index file offsets so even component-major files need only one pair
        # of decoded stress arrays in memory at a time.
        while (message := ec.codes_grib_new_from_file(stream)) is not None:
            try:
                param = ec.codes_get_long(message, 'paramId')
                if param not in PARAMETERS:
                    continue
                cycle = timestamp(ec, message, 'dataDate', 'dataTime')
                lead = ec.codes_get_long(message, 'endStep')
                context = f'{source}: stress cycle {cycle:%Y-%m-%d %H:%M} UTC, lead +{lead} h'
                offsets = pairs.setdefault((cycle, lead), {})
                if param in offsets:
                    raise ValueError(f'{context}: duplicate {PARAMETERS[param]}')
                offsets[param] = ec.codes_get_message_offset(message)
            finally:
                ec.codes_release(message)

        # Check the request as well as the file, including pairs missing both components.
        for cycle, lead in sorted(pairs.keys() | expected_pairs):
            context = f'{source}: stress cycle {cycle:%Y-%m-%d %H:%M} UTC, lead +{lead} h'
            missing = PARAMETERS.keys() - pairs.get((cycle, lead), {}).keys()
            if missing:
                raise ValueError(f'{context}: missing {", ".join(PARAMETERS[p] for p in sorted(missing))}')
            if (cycle, lead) not in expected_pairs:
                raise ValueError(f'{context}: unexpected stress pair')

        previous_grid = None
        with destination.open('wb') as output:
            for (cycle, lead), offsets in sorted(pairs.items()):
                context = f'{source}: stress cycle {cycle:%Y-%m-%d %H:%M} UTC, lead +{lead} h'
                handles = []
                try:
                    for param in PARAMETERS:
                        stream.seek(offsets[param])
                        handle = ec.codes_grib_new_from_file(stream)
                        if handle is None:
                            raise ValueError(f'could not read {PARAMETERS[param]}')
                        handles.append(handle)
                    x_handle, y_handle = handles
                    grids, bases = [], []
                    for handle in handles:
                        valid = timestamp(ec, handle, 'validityDate', 'validityTime')
                        if (ec.codes_get(handle, 'stepType') != 'accum'
                                or ec.codes_get_long(handle, 'startStep') != 0
                                or valid != cycle + timedelta(hours=lead)):
                            raise ValueError('expected accumulation from the cycle origin to the stated hourly lead')
                        if (not ec.codes_is_defined(handle, 'uvRelativeToGrid')
                                or ec.codes_is_missing(handle, 'uvRelativeToGrid')
                                or ec.codes_get_long(handle, 'resolutionAndComponentFlags') == 255):
                            raise ValueError('missing stress vector basis (uvRelativeToGrid)')
                        basis = ec.codes_get_long(handle, 'uvRelativeToGrid')
                        if basis not in (0, 1):
                            raise ValueError(f'unsupported uvRelativeToGrid={basis}')
                        bases.append(basis)
                        # GRIB2 section 3 includes the projection, native grid,
                        # scan layout and resolution/component flags.
                        grids.append(ec.codes_get(handle, 'md5Section3'))
                    if bases[0] != bases[1]:
                        raise ValueError('stress components disagree on uvRelativeToGrid')
                    if grids[0] != grids[1]:
                        raise ValueError('stress components have different native grid definitions')
                    if bases[0] == 1:
                        if grids[0] != previous_grid:
                            cos_angle, sin_angle = lambert_rotation(ec, x_handle)
                            previous_grid = grids[0]
                        x, y = (ec.codes_get_values(handle) for handle in handles)
                        valid = np.isfinite(x) & np.isfinite(y)
                        for handle in handles:
                            if ec.codes_get_long(handle, 'bitmapPresent'):
                                valid &= ec.codes_get_array(handle, 'bitmap').astype(bool)
                        east = x[valid] * cos_angle[valid] + y[valid] * sin_angle[valid]
                        north = -x[valid] * sin_angle[valid] + y[valid] * cos_angle[valid]
                        for handle, component in zip(handles, (east, north)):
                            values = np.full(valid.shape, -1e30)
                            values[valid] = component
                            ec.codes_set(handle, 'uvRelativeToGrid', 0)
                            ec.codes_set(handle, 'packingType', 'grid_ieee')
                            ec.codes_set(handle, 'precision', 1)
                            ec.codes_set(handle, 'missingValue', -1e30)
                            ec.codes_set(handle, 'bitmapPresent', int(not valid.all()))
                            ec.codes_set_values(handle, values)
                    for handle in handles:
                        ec.codes_write(handle, output)
                except (ValueError, ec.GribInternalError) as exc:
                    raise ValueError(f'{context}: {exc}') from exc
                finally:
                    for handle in handles:
                        ec.codes_release(handle)
