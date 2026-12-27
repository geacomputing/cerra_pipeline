"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Independent, time-keyed raw observations and a Mediterranean direction check.

from datetime import timedelta
import numpy as np
from native_grid import bounds, crop, source_grid


class Reference:
    """Collect 35 samples per raw field while ecCodes verifies the inventory."""

    def __init__(self):
        self.data = {}
        self.geometry = None

    def begin(self, path, config):
        geometry = source_grid(path)
        if self.geometry and self.geometry != geometry:
            raise ValueError('Different source grids across requests')
        self.geometry = geometry
        operator, coords = crop(geometry, bounds(config))
        left, _, bottom, _ = map(int, operator.split(',')[1:])
        self.y = np.linspace(0, len(coords['y'])-1, 5, dtype=int)
        self.x = np.linspace(0, len(coords['x'])-1, 7, dtype=int)
        self.rows, self.cols = np.ix_(self.y+bottom-1, self.x+left-1)
        self.coords = coords
        self.grid = None

    def capture(self, ec, g, key, values):
        grid = ec.codes_get(g, 'md5Section3')
        if self.grid is None:
            self.grid = grid
            self.shape = (ec.codes_get(g, 'Ny'), ec.codes_get(g, 'Nx'))
            # Infer the local X direction directly from neighboring GRIB points.
            lat, lon = [ec.codes_get_array(g, k).reshape(self.shape) for k in ('latitudes','longitudes')]
            r, c = self.rows, self.cols
            for name, a in [('lat', lat), ('lon', lon)]:
                np.testing.assert_allclose(a[r,c], self.coords[name][np.ix_(self.y,self.x)], atol=1e-5, rtol=0)
            p, l = np.radians([lat[r,c], lon[r,c]])
            if c.min() == 0 or c.max() >= self.shape[1]-1:
                raise ValueError('Reference points need neighboring CERRA columns')
            def xyz(j):
                a, b = np.radians([lat[r,j], lon[r,j]])
                return np.array([np.cos(a)*np.cos(b), np.cos(a)*np.sin(b), np.sin(a)])
            dx, dy, dz = xyz(c+1)-xyz(c-1)
            east = dy*np.cos(l)-dx*np.sin(l)
            north = dz*np.cos(p)-np.sin(p)*(dx*np.cos(l)+dy*np.sin(l))
            self.axis = (east+1j*north)/np.hypot(east,north)
        if grid != self.grid:
            raise ValueError('GRIB grid changed inside request')
        self.data[key] = values.reshape(self.shape)[self.rows,self.cols]

    def check(self, ds, start, config):
        from merge_cerra import grib_names
        names = grib_names(config)
        state = config['cds']['state_variables']
        flux = config['cds']['accumulated_variables']
        for field, output in {**state, **flux}.items():
            expected = []
            for hour in range(ds.sizes['time']):
                time = start + timedelta(hours=hour)
                lead = hour % 3 if field in state else (hour-1) % 3 + 1
                cycle = time-timedelta(hours=lead)
                def sample(name):
                    return self.data[name,cycle,lead]
                def rate(name):
                    previous = self.data[name,cycle,lead-1] if lead > 1 else 0
                    return (sample(name)-previous)/3600
                if output in ('ewss','nsss'):
                    z = (rate('tisnmf')+1j*rate('tisemf'))*self.axis
                    value = z.real if output=='ewss' else z.imag
                else:
                    value = (sample if field in state else rate)(names[field])
                expected.append(value)
            actual = ds[output].isel(y=self.y,x=self.x).transpose('time','y','x').values
            delta = actual.astype(float)-expected
            if output == 'wdir10':
                delta = (delta+180)%360-180
            tolerance = {'tp':1e-8,'eva':1e-8,'sp':.02,'ewss':1e-4,'nsss':1e-4}.get(output,.002)
            if not np.isfinite(delta).all() or abs(delta).max()>tolerance:
                raise ValueError(f'{output} failed GRIB comparison, max error {abs(delta).max()}')
            print(f'{output} GRIB max error {abs(delta).max():.4g}', flush=True)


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
