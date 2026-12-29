"""Regression tests for source units, interval meaning and adjacent archives."""
from datetime import date
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, MagicMock

import numpy as np
import xarray as xr

from cerra_stress import PROVENANCE, HOURLY_METADATA
from download_cerra import requests
from field_metadata import UNITS, STATE_TIME, FLUX_TIME, native_unit
from merge_cerra import merge_block, request_inventory, valid_times
from native_grid import crop, bounds
from test_recovery import configuration
from validate_cerra import check_metadata, check_neighbors, inspect_file

GEOMETRY = json.dumps(dict(Nx=30,Ny=30,DxInMetres=5500,DyInMetres=5500,
                           longitudeOfFirstGridPointInDegrees=19.9,
                           latitudeOfFirstGridPointInDegrees=29.9,LoVInDegrees=8,
                           LaDInDegrees=50,Latin1InDegrees=50,Latin2InDegrees=50,radius=6371229))
PROJECTION = dict(grid_mapping_name='lambert_conformal_conic',earth_radius=6371229,
                  longitude_of_central_meridian=8,latitude_of_projection_origin=50,
                  standard_parallel=[50,50])
SOURCE_UNITS = {**UNITS,
                **dict.fromkeys(('ssr','ssrd','str','strd','sshf','slhf'),'J m**-2'),
                **dict.fromkeys(('tp','eva'),'kg m**-2'),
                **dict.fromkeys(('ewss','nsss'),'N m**-2 s')}
NATIVE_TO_OUTPUT = {'10si':'si10','10wdir':'wdir10','2t':'t2m','2r':'r2',
                    'tisemf':'ewss','tisnmf':'nsss'}


def config_for(root):
    cfg = configuration()
    cfg['domain'].update(west=20,east=21,south=30,north=31)
    cfg['paths'].update(root=str(root),temporary='tmp',output='archive')
    return cfg


def dataset(cfg, times, variables, output=True):
    _, coord = crop(GEOMETRY,bounds(cfg))
    shape = (len(times),len(coord['y']),len(coord['x']))
    data = {}
    for name in variables:
        field = NATIVE_TO_OUTPUT.get(name,name)
        attrs = {'units':UNITS[field] if output else SOURCE_UNITS[field], 'grid_mapping':'lambert'}
        if output:
            attrs.update(STATE_TIME if field in cfg['cds']['state_variables'].values() else FLUX_TIME)
            attrs.update(HOURLY_METADATA.get(field,{}))
        elif field not in cfg['cds']['state_variables'].values():
            attrs['cell_methods'] = 'time: sum'
        value = {'sp':100000,'t2m':280,'skt':280,'r2':60,'si10':8,'wdir10':270}.get(field,0)
        data[name] = (('time','y','x'),np.full(shape,value,dtype='f4'),attrs)
    ds = xr.Dataset(data,coords={'time':times,'x':coord['x'],'y':coord['y'],
                                 'lat':(('y','x'),coord['lat']),
                                 'lon':(('y','x'),coord['lon']),
                                 'lambert':xr.DataArray(0,attrs=PROJECTION)},
                    attrs={'source_grid':GEOMETRY,**PROVENANCE})
    if output:
        ds.time.attrs['timezone']='UTC'
    return ds


def hourly(cfg, start):
    times=np.arange(np.datetime64(start),np.datetime64(start)+np.timedelta64(1,'D'),np.timedelta64(1,'h'))
    return dataset(cfg,times,UNITS)


class MetadataTests(unittest.TestCase):
    def test_native_units_reject_scaled_or_wrong_dimensions(self):
        for name,unit in [('ssrd','J m**-2'),('tp','kg/m^2'),('ewss','N m**-2 s')]:
            native_unit(name,unit)
        for name,unit in [('ssrd','kJ m-2'),('tp','m'),('ewss','N m-2')]:
            with self.assertRaisesRegex(ValueError,'Unexpected native units'):
                native_unit(name,unit)

    def test_merge_entrypoint_corrects_time_metadata_and_rejects_wrong_units(self):
        first=date(2024,2,29)
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); cfg=config_for(root)
            temporary=root/'tmp/block_000001'; temporary.mkdir(parents=True)
            paths=[]
            for kind,key,req in requests(cfg,first,first):
                inventory=request_inventory(req,cfg)
                path=temporary/(key+'.nc')
                dataset(cfg,valid_times(inventory),sorted({name for name,_,_ in inventory}),output=False).to_netcdf(path)
                if kind=='forecast':
                    paths.append(path)
            conn=MagicMock()
            conn.__enter__.return_value=conn
            conn.execute.return_value.fetchone.return_value=(first,first,'INTERPOLATED')
            with patch('merge_cerra.connect',return_value=conn), patch('merge_cerra.start_step'), \
                 patch('merge_cerra.complete_step'), patch('merge_cerra.update_block_status'), patch('merge_cerra.fail_step'):
                merge_block(1,cfg)
                target=temporary/'hourly.nc'
                inspect_file(target,cfg,first,first)
                with xr.open_dataset(target) as ds:
                    self.assertEqual(ds.ssrd.attrs['cell_methods'],FLUX_TIME['cell_methods'])
                    self.assertEqual(ds.t2m.attrs['time_convention'],STATE_TIME['time_convention'])
                path=paths[0]
                with xr.open_dataset(path,decode_coords='all') as opened:
                    bad=opened.load()
                bad.ssrd.attrs['units']='kJ m-2'
                bad.to_netcdf(path)
                with self.assertRaisesRegex(ValueError,'Unexpected native units for ssrd'):
                    merge_block(1,cfg)

    def test_neighbor_continuity_and_incompatibilities(self):
        feb=date(2024,2,29); mar=date(2024,3,1)
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); cfg=config_for(root); archive=root/'archive'; archive.mkdir()
            staged=root/'hourly.nc'; target=archive/'cerra_20240301_20240301.nc'
            previous=archive/'cerra_20240229_20240229.nc'
            hourly(cfg,mar).to_netcdf(staged)
            check_neighbors(staged,target,cfg,mar,mar)
            hourly(cfg,feb).to_netcdf(previous)
            check_neighbors(staged,target,cfg,mar,mar)
            bad=hourly(cfg,feb)
            bad.ssrd.attrs['time_convention']='start of interval'
            bad.to_netcdf(previous)
            with self.assertRaisesRegex(ValueError,'time metadata for ssrd'):
                check_neighbors(staged,target,cfg,mar,mar)
            bad=hourly(cfg,feb)
            times=bad.time.values.copy()
            times[-1]=times[-2]
            bad.assign_coords(time=times).to_netcdf(previous)
            with self.assertRaisesRegex(ValueError,'incorrect or duplicate timestamps'):
                check_neighbors(staged,target,cfg,mar,mar)
            hourly(cfg,feb).to_netcdf(previous)
            overlap=archive/'cerra_20240229_20240301.nc'
            hourly(cfg,feb).to_netcdf(overlap)
            with self.assertRaisesRegex(ValueError,'Overlapping'):
                check_neighbors(staged,target,cfg,mar,mar)

    def test_legacy_interval_end_without_conflicting_method(self):
        first=date(2024,2,29)
        with tempfile.TemporaryDirectory() as folder:
            cfg=config_for(folder); path=Path(folder)/'old.nc'
            ds=hourly(cfg,first)
            ds.ssrd.attrs['time_convention']='end of hourly accumulation interval'
            del ds.ssrd.attrs['cell_methods']
            ds.to_netcdf(path)
            with xr.open_dataset(path,decode_coords='all') as old:
                check_metadata(old,path,cfg,first,first,legacy=True)
                with self.assertRaisesRegex(ValueError,'time metadata for ssrd'):
                    check_metadata(old,path,cfg,first,first)
            ds.ssrd.attrs['cell_methods']='time: sum'
            ds.to_netcdf(path)
            with xr.open_dataset(path,decode_coords='all') as old:
                with self.assertRaisesRegex(ValueError,'time metadata for ssrd'):
                    check_metadata(old,path,cfg,first,first,legacy=True)
