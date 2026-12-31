"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Independent, time-keyed raw observations and a Mediterranean direction check.

from contextlib import ExitStack
from datetime import datetime, timedelta
from pathlib import Path
import numpy as np
from native_grid import bounds, crop, source_grid


class Reference:
    """Index raw GRIB messages; compare the entire crop with bounded memory.

    Keep byte offsets, not decoded fields. Reopen the original files before
    publication and read at most one day of output per variable at a time.
    """

    def __init__(self):
        self.data = {}
        self.geometry = None
        self.files = {}
        self.grid = None

    @staticmethod
    def _identity(path):
        stat = path.stat()
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns

    def begin(self, path, config):
        path = Path(path)
        geometry = source_grid(path)
        if self.geometry and self.geometry != geometry:
            raise ValueError('Different source grids across requests')
        self.geometry = geometry
        operator, coords = crop(geometry, bounds(config))
        left, right, bottom, top = map(int, operator.split(',')[1:])
        self.rows = slice(bottom-1, top)
        self.cols = slice(left-1, right)
        self.coords = coords
        self.path = path
        self.files[path] = self._identity(path)

    def relocate(self, old, new):
        """A validated .part GRIB becomes its final name without changing bytes."""
        old, new = Path(old), Path(new)
        if self.files[old] != self._identity(new):
            raise ValueError(f'Raw GRIB changed during rename: {new}')
        self.files[new] = self.files.pop(old)
        self.data = {key: (new if path == old else path, offset)
                     for key, (path, offset) in self.data.items()}

    def capture(self, ec, g, key, values):
        grid = ec.codes_get(g, 'md5Section3')
        if self.grid is None:
            self.grid = grid
            self.shape = (ec.codes_get(g, 'Ny'), ec.codes_get(g, 'Nx'))
            # Infer local X direction independently from neighboring GRIB points.
            lat, lon = [ec.codes_get_array(g, k).reshape(self.shape) for k in ('latitudes','longitudes')]
            r, c = self.rows, self.cols
            for name, a in [('lat', lat), ('lon', lon)]:
                # Compare longitude modulo 360 to allow equivalent encodings.
                delta = a[r,c] - self.coords[name]
                if name == 'lon':
                    delta = (delta + 180) % 360 - 180
                np.testing.assert_allclose(delta, 0, atol=1e-5, rtol=0)
            p, l = np.radians([lat[r,c], lon[r,c]])
            columns = np.arange(c.start, c.stop)
            def xyz(j):
                a, b = np.radians([lat[r,j], lon[r,j]])
                return np.array([np.cos(a)*np.cos(b), np.cos(a)*np.sin(b), np.sin(a)])
            dx, dy, dz = xyz(np.minimum(columns+1, self.shape[1]-1))-xyz(np.maximum(columns-1, 0))
            east = dy*np.cos(l)-dx*np.sin(l)
            north = dz*np.cos(p)-np.sin(p)*(dx*np.cos(l)+dy*np.sin(l))
            self.axis = (east+1j*north)/np.hypot(east,north)
            if not np.isfinite(self.axis).all():
                raise ValueError('Undefined local grid direction')
        if grid != self.grid or values.size != np.prod(self.shape):
            raise ValueError('GRIB grid changed inside or across requests')
        if key in self.data:
            raise ValueError(f'Duplicate reference GRIB message: {key}')
        self.data[key] = (self.path, ec.codes_get_message_offset(g))

    def _read(self, streams, key):
        import eccodes as ec
        path, offset = self.data[key]
        stream = streams[path]
        stream.seek(offset)
        g = ec.codes_grib_new_from_file(stream)
        if g is None:
            raise ValueError(f'Missing indexed GRIB {key}')
        try:
            ref = datetime.strptime(f"{ec.codes_get(g,'dataDate'):08d}{ec.codes_get(g,'dataTime'):04d}", '%Y%m%d%H%M')
            actual_key = ec.codes_get(g, 'shortName'), ref, int(ec.codes_get(g, 'endStep'))
            if (actual_key != key or ec.codes_get_message_offset(g) != offset
                    or ec.codes_get(g, 'md5Section3') != self.grid):
                raise ValueError(f'Indexed GRIB changed: {key}')
            # Copy only the crop so the full decoded array is immediately released.
            return ec.codes_get_values(g).reshape(self.shape)[self.rows,self.cols].copy()
        finally:
            ec.codes_release(g)

    def check(self, ds, start, config):
        from merge_cerra import grib_names
        names = grib_names(config)
        state = config['cds']['state_variables']
        flux = config['cds']['accumulated_variables']
        if ds.attrs.get('source_grid') != self.geometry:
            raise ValueError('NetCDF source grid differs from raw GRIB')
        # Process variables independently; handle the two vector components together.
        groups = [(field, (output,)) for field, output in {**state, **flux}.items()
                  if output not in ('ewss','nsss')]
        if {'ewss','nsss'} <= set(flux.values()):
            groups.append((None, ('ewss','nsss')))
        elif {'ewss','nsss'} & set(flux.values()):
            raise ValueError('Both stress components required')
        with ExitStack() as stack:
            streams = {}
            for path, identity in self.files.items():
                if self._identity(path) != identity:
                    raise ValueError(f'Raw GRIB changed since inventory: {path}')
                streams[path] = stack.enter_context(path.open('rb'))
            for field, outputs in groups:
                raw_names = ('tisnmf','tisemf') if field is None else (names[field],)
                previous = {}
                maxima = dict.fromkeys(outputs, 0.)
                for first in range(0, ds.sizes['time'], 24):
                    last = min(first+24, ds.sizes['time'])
                    actual = {v: ds[v].isel(time=slice(first,last)).transpose('time','y','x').values
                              for v in outputs}
                    for hour in range(first, last):
                        time = start + timedelta(hours=hour)
                        lead = hour % 3 if field in state else (hour-1) % 3 + 1
                        cycle = time-timedelta(hours=lead)
                        values = []
                        for name in raw_names:
                            sample = self._read(streams, (name,cycle,lead))
                            if field in state:
                                values.append(sample)
                            else:
                                if lead == 1:
                                    prior = 0
                                elif name in previous and previous[name][:2] == (cycle,lead-1):
                                    prior = previous[name][2]
                                else:
                                    prior = self._read(streams, (name,cycle,lead-1))
                                values.append((sample-prior)/3600)
                                previous[name] = (cycle,lead,sample)
                        if field is None:
                            z = (values[0]+1j*values[1])*self.axis
                            values = (z.real,z.imag)
                        for output, value in zip(outputs, values):
                            delta = actual[output][hour-first].astype(float)-value
                            if output == 'wdir10':
                                delta = (delta+180)%360-180
                            tolerance = {'tp':1e-8,'eva':1e-8,'sp':.02,'ewss':1e-4,'nsss':1e-4}.get(output,.002)
                            if not np.isfinite(delta).all() or abs(delta).max()>tolerance:
                                raise ValueError(f'{output} failed GRIB comparison at {time:%Y-%m-%d %H:%M} UTC, max error {abs(delta).max()}')
                            maxima[output] = max(maxima[output], abs(delta).max())
                for output, maximum in maxima.items():
                    print(f'{output} full-grid GRIB max error {maximum:.4g}', flush=True)
            for path, identity in self.files.items():
                if self._identity(path) != identity:
                    raise ValueError(f'Raw GRIB changed during comparison: {path}')


def check_direction(ds):
    """Reject gross vector errors in the open-water control region."""
    sea = ((ds.lat>33)&(ds.lat<34)&(ds.lon>20)&(ds.lon<34.5)).values
    good = count = 0
    for i in range(1, ds.sizes['time'], 24):
        block = ds.isel(time=slice(i-1,i+24))
        speed, angle, east, north = [block[k].transpose('time','y','x').values[:,sea].astype(float)
                                    for k in ('si10','wdir10','ewss','nsss')]
        theta = np.radians(angle)
        wind = -speed*(np.sin(theta)+1j*np.cos(theta))
        mean = (wind[1:]+wind[:-1])/2
        stress = (east+1j*north)[1:]
        valid = (abs(mean)>=5)&(abs(stress)>.01)
        good += np.count_nonzero(abs(np.angle(stress[valid]/mean[valid],deg=True))<20)
        count += np.count_nonzero(valid)
    print(f'Wind and stress within 20 degrees: {good}/{count}', flush=True)
    if count < 100 or good < .95*count:
        raise ValueError('Insufficient wind and stress agreement or open-water samples')
