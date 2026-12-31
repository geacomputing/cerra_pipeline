"""Regression tests for the offset-indexed, full-grid reference."""
from datetime import date, datetime, timedelta
from pathlib import Path
import tempfile
import unittest

import numpy as np
import xarray as xr

from download_cerra import requests
from merge_cerra import request_inventory, verify_grib
from native_grid import bounds, crop, source_grid
from scientific_checks import Reference
from test_recovery import configuration


class FullGridTests(unittest.TestCase):
    def test_real_grib_offsets_and_corruption_outside_old_sample(self):
        import eccodes as ec
        config = configuration()
        config['cds']['state_variables'] = {'2m_temperature': 't2m'}
        config['cds']['accumulated_variables'] = {'surface_solar_radiation_downwards': 'ssrd'}
        config['domain'].update(west=20, east=21, south=30, north=31)
        first = date(2024, 2, 29)
        start = datetime.combine(first, datetime.min.time())
        ny = nx = 30
        pattern = np.arange(ny*nx, dtype=float).reshape(ny,nx) % 12
        reference = Reference()
        with tempfile.TemporaryDirectory() as directory:
            for _, name, req in requests(config, first, first):
                partial = Path(directory) / (name+'.grib.part')
                path = Path(directory) / (name+'.grib')
                with partial.open('wb') as stream:
                    # Deliberately use reverse inventory order, not time order.
                    for field, cycle, lead in sorted(request_inventory(req, config), reverse=True):
                        msg = ec.codes_grib_new_from_samples('regular_ll_sfc_grib2')
                        try:
                            for key,value in dict(gridType='lambert',Nx=nx,Ny=ny,scanningMode=64,
                                                  shapeOfTheEarth=6,DxInMetres=5500,DyInMetres=5500,
                                                  longitudeOfFirstGridPointInDegrees=19.9,
                                                  latitudeOfFirstGridPointInDegrees=29.9,LoVInDegrees=8,
                                                  LaDInDegrees=50,Latin1InDegrees=50,Latin2InDegrees=50).items():
                                ec.codes_set(msg,key,value)
                            # ecCodes 2.27 needs the accumulation template before setting ssrd.
                            if field == 'ssrd':
                                ec.codes_set(msg,'stepType','accum')
                            ec.codes_set(msg,'shortName',field)
                            ec.codes_set(msg,'dataDate',int(cycle.strftime('%Y%m%d')))
                            ec.codes_set(msg,'dataTime',cycle.hour*100)
                            if field == 'ssrd':
                                ec.codes_set(msg,'stepRange',f'0-{lead}')
                                values = (100+pattern+cycle.hour)*3600*lead
                            else:
                                ec.codes_set(msg,'forecastTime',lead)
                                values = 280+pattern/4+(cycle.hour+lead)%24
                            ec.codes_set_values(msg, values.ravel())
                            ec.codes_write(msg,stream)
                        finally:
                            ec.codes_release(msg)
                verify_grib(partial,req,config,reference)
                partial.rename(path)
                reference.relocate(partial,path)
            geometry = source_grid(path)
            _, coords = crop(geometry,bounds(config))
            part = pattern[reference.rows,reference.cols]
            dims = ('time','y','x')
            ds = xr.Dataset({
                't2m': (dims, np.stack([280+part/4+h for h in range(24)]).astype('f4')),
                'ssrd': (dims, np.stack([100+part+(start+timedelta(hours=h-((h-1)%3+1))).hour
                                          for h in range(24)]).astype('f4'))},
                coords={'time':np.arange(np.datetime64(first),np.datetime64(first)+np.timedelta64(1,'D'),
                                          np.timedelta64(1,'h')), 'x':coords['x'], 'y':coords['y']},
                attrs={'source_grid':geometry})
            self.assertTrue(all(isinstance(pair[1],int) for pair in reference.data.values()))
            output = Path(directory)/'hourly.nc'
            ds.to_netcdf(output)
            with xr.open_dataset(output) as actual:
                reference.check(actual,start,config)
            # Cell 1,1 is outside both old linspace sample axes on this grid.
            self.assertNotIn(1, np.linspace(0,ds.sizes['y']-1,5,dtype=int))
            ds['ssrd'].values[0,1,1] = -999
            with self.assertRaisesRegex(ValueError,'ssrd failed GRIB comparison at 2024-02-29 00:00'):
                reference.check(ds,start,config)
            with path.open('ab') as stream:
                stream.write(b'changed')
            with self.assertRaisesRegex(ValueError,'Raw GRIB changed'):
                reference.check(ds,start,config)

    def test_stress_pair_and_circular_wind(self):
        from unittest.mock import patch
        config = configuration()
        config['cds']['state_variables'] = {'10m_wind_direction':'wdir10'}
        config['cds']['accumulated_variables'] = {
            'momentum_flux_at_the_surface_u_component':'ewss',
            'momentum_flux_at_the_surface_v_component':'nsss'}
        ref = Reference()
        ref.geometry = 'test'
        ref.axis = np.ones((2,3))*1j
        def read(_,key):
            name,cycle,lead = key
            if name == '10wdir':
                return np.full((2,3),360.0005)
            return np.full((2,3),3600*lead*(2 if name=='tisnmf' else 3))
        ds = xr.Dataset({
            key:(('time','y','x'),np.full((25,2,3),value,dtype='f4'))
            for key,value in [('ewss',-3),('nsss',2),('wdir10',.0005)]},
            attrs={'source_grid':'test'})
        with patch.object(ref,'_read',side_effect=read):
            ref.check(ds,datetime(2024,2,29),config)
            ds['nsss'].values[-1,-1,-1] += .5
            with self.assertRaisesRegex(ValueError,'nsss failed GRIB comparison at 2024-03-01 00:00'):
                ref.check(ds,datetime(2024,2,29),config)
