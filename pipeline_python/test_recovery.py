"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Calendar, native GRIB and time alignment regression tests.

from datetime import date, datetime
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import numpy as np
import xarray as xr
import cds_policy
import download_cerra
import initialize_blocks
import merge_cerra
import native_grid
import process_cerra

ROOT = Path(__file__).resolve().parents[1]
START = date(2024, 2, 29)
END = START


def configuration():
    return json.loads((ROOT / 'config.json').read_text())


class PolicyTests(unittest.TestCase):
    def test_month_end_leap_year_and_previous_forecast(self):
        cfg = configuration()
        cfg['period'].update(start_date='2024-01-30', end_date='2024-03-02')
        january, february, march = initialize_blocks.generate_blocks(cfg)
        self.assertEqual(january, (date(2024, 1, 30), date(2024, 1, 31)))
        self.assertEqual(february, (date(2024, 2, 1), date(2024, 2, 29)))
        self.assertEqual(march, (date(2024, 3, 1), date(2024, 3, 2)))
        plan = list(download_cerra.requests(cfg, *february))
        self.assertEqual(plan[0][1], 'previous_forecast_20240131_20240131')
        self.assertEqual([cds_policy.fields(payload) for _, _, payload in plan], [30, 1392, 11136])
        policy = cfg['cds_limits']
        cds_policy.validate_requests(cfg['cds']['dataset'], plan, policy)
        policy['official']['max_fields_per_request'] = 10000
        with self.assertRaisesRegex(ValueError, '11136 fields'):
            cds_policy.validate_requests(cfg['cds']['dataset'], plan, policy)

class NativeGribTests(unittest.TestCase):
    def test_wind_packing_boundary(self):
        angles = xr.DataArray(np.array([0, 359, 360, 360.00065, 360 + 2**-8,
                                        360.01, -1, np.nan], dtype='float32'),
                              attrs={'units': 'degrees'})
        actual = merge_cerra.canonical_wind_direction(angles)
        expected = angles.copy()
        expected.values[3:5] -= 360
        xr.testing.assert_identical(actual, expected)

    def test_open_remap_orders_forecast_fields_by_valid_time(self):
        times = np.array(['2024-02-29T04', '2024-02-29T01', '2024-02-29T02'],
                         dtype='datetime64[h]')
        original = xr.Dataset(
            {'2t': (('time', 'lat', 'lon'), np.array([284., 281., 282.])[:, None, None])},
            coords={'time': times, 'lat': [30.], 'lon': [20.]},
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'remap.nc'
            original.to_netcdf(path)
            with process_cerra.open_remap(path) as remap:
                xr.testing.assert_identical(remap, original.sortby('time'))

    def test_grib_inventory_payload_read_and_trailing_bytes(self):
        try:
            import eccodes as ec
        except (ImportError, RuntimeError) as exc:
            self.skipTest(f'ecCodes unavailable: {exc}')
        cfg = configuration()
        cfg['cds']['state_variables'] = {'temperature': '2t'}
        cfg['cds']['analysis_hours_utc'] = ['00:00', '03:00']
        _, _, payload = next(p for p in download_cerra.requests(cfg, START, END) if p[0] == 'analysis')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'fields.grib'
            with path.open('wb') as stream:
                for at in (0, 300):
                    msg = ec.codes_grib_new_from_samples('regular_ll_sfc_grib2')
                    try:
                        ec.codes_set(msg, 'shortName', '2t')
                        ec.codes_set(msg, 'dataDate', 20240229)
                        ec.codes_set(msg, 'dataTime', at)
                        ec.codes_write(msg, stream)
                    finally:
                        ec.codes_release(msg)
            self.assertEqual(len(merge_cerra.verify_grib(path, payload, cfg)), 2)
            with path.open('ab') as stream:
                stream.write(b'junk')
            with self.assertRaisesRegex(ValueError, 'trailing'):
                merge_cerra.verify_grib(path, payload, cfg)


    def test_cerra_requests_use_native_grib_names_for_inventory(self):
        config = configuration()
        _, _, payload = next(download_cerra.requests(config, START, END))
        inventory = merge_cerra.request_inventory(payload, config)
        expected = {(name, datetime(2024, 2, 28, 21), lead)
                    for name in ('tisemf', 'tisnmf') for lead in (1, 2, 3)}
        self.assertTrue(expected.issubset(inventory))
        self.assertFalse({'ewss', 'nsss'} & {name for name, _, _ in inventory})
        _, _, analysis = next(item for item in download_cerra.requests(config, START, END)
                              if item[0] == 'analysis')
        self.assertEqual(set(analysis['variable']), set(config['cds']['state_variables']))
        self.assertEqual({name for name, _, _ in merge_cerra.request_inventory(analysis, config)},
                         {'10wdir', '10si', '2r', '2t', 'sp', 'skt'})

    @unittest.skipUnless(shutil.which('cdo'), 'CDO required for native cropping')
    def test_native_cdo_crop_matches_requested_inventory(self):
        try:
            import eccodes as ec
        except (ImportError, RuntimeError) as exc:
            self.skipTest(f'ecCodes unavailable: {exc}')
        cfg = configuration()
        cfg['cds']['state_variables'] = {'temperature': '2t'}
        cfg['cds']['analysis_hours_utc'] = ['00:00']
        cfg['domain'].update(west=20, east=21, south=30, north=31)
        _, _, payload = next(p for p in download_cerra.requests(cfg, START, END) if p[0] == 'analysis')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / 'one.grib'
            output = root / 'remap.nc'
            msg = ec.codes_grib_new_from_samples('regular_ll_sfc_grib2')
            try:
                for key, value in dict(gridType='lambert', Nx=30, Ny=30, scanningMode=64,
                                       shapeOfTheEarth=6, DxInMetres=5500, DyInMetres=5500,
                                       longitudeOfFirstGridPointInDegrees=19.9,
                                       latitudeOfFirstGridPointInDegrees=29.9, LoVInDegrees=8,
                                       LaDInDegrees=50, Latin1InDegrees=50, Latin2InDegrees=50).items():
                    ec.codes_set(msg, key, value)
                ec.codes_set(msg, 'shortName', '2t')
                ec.codes_set(msg, 'dataDate', 20240229)
                ec.codes_set(msg, 'dataTime', 0)
                ec.codes_set_values(msg, np.arange(900, dtype=float))
                with path.open('wb') as stream:
                    ec.codes_write(msg, stream)
            finally:
                ec.codes_release(msg)
            geometry = native_grid.source_grid(path)
            domain = native_grid.bounds(cfg)
            operator, _ = native_grid.crop(geometry, domain)
            subprocess.run(['cdo', '-f', 'nc4', operator, path, output],
                           check=True, capture_output=True)
            native_grid.attach_grid(output, geometry, domain)
            i, j, k, l = map(int, operator.split(',')[1:])
            with process_cerra.open_remap(output) as ds:
                np.testing.assert_array_equal(ds['2t'][0], np.arange(900).reshape(30, 30)[k-1:l, i-1:j])
            process_cerra.verify_remap(output, cfg, payload)



class ScientificTests(unittest.TestCase):
    def test_alignment_and_component_order(self):
        from cerra_stress import rotate_crop
        times = np.array(['2026-04-01T13','2026-04-01T01','2026-04-01T04'],dtype='datetime64[h]')
        a = np.array([13,1,4],dtype=float)[:,None,None]
        dims = ('time','y','x')
        ds = xr.Dataset({'tisemf':(dims,-a),'tisnmf':(dims,a),
                         'sp':(dims,100000+a),'lon':(('y','x'),[[8.]])}, coords={'time':times})
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'crop.nc'
            ds.to_netcdf(path, unlimited_dims=['time'])
            geometry = dict(Latin1InDegrees=50,Latin2InDegrees=50,LoVInDegrees=8)
            rotate_crop(path, geometry)
            with process_cerra.open_remap(path) as check:
                np.testing.assert_array_equal(check.tisemf.values.ravel(), [1,4,13])
                np.testing.assert_array_equal(check.tisnmf.values, -check.tisemf.values)
                np.testing.assert_array_equal(check.sp.values-100000, check.tisemf.values)
            with self.assertRaises(ValueError):
                rotate_crop(path, geometry)

    def test_wrong_direction_blocks_publication(self):
        from scientific_checks import check_direction
        dims = ('time','y','x')
        a = np.ones((26,3,3))
        ds = xr.Dataset({'si10':(dims,a*8),'wdir10':(dims,a*270),'ewss':(dims,a*.2),
                         'nsss':(dims,a*0),'lat':(('y','x'),a[0]*33.5),'lon':(('y','x'),a[0]*25)})
        check_direction(ds)
        ds['ewss'] *= -1
        with self.assertRaises(ValueError):
            check_direction(ds)


class ReplacementTests(unittest.TestCase):
    def test_existing_archive_survives_failed_replacement(self):
        from unittest.mock import MagicMock, patch
        import validate_cerra as validation
        with tempfile.TemporaryDirectory() as folder:
            source, target = Path(folder)/'new.nc', Path(folder)/'old.nc'
            source.write_bytes(b'new')
            target.write_bytes(b'old')
            conn = MagicMock()
            conn.__enter__.return_value = conn
            conn.execute.return_value.fetchone.side_effect = [(START, END, 'VERIFIED'), (1,)]
            with (patch.object(validation, 'connect', return_value=conn),
                  patch.object(validation, 'output_paths', return_value=(source, target)),
                  patch.object(validation, 'validated_digest', return_value=validation.checksum(source)),
                  patch.object(validation, 'start_step'), patch.object(validation, 'fail_step'),
                  patch.object(validation, 'check_neighbors') as neighbors,
                  patch.object(validation, 'record_output', side_effect=RuntimeError('commit failed'))):
                with self.assertRaisesRegex(RuntimeError, 'commit failed'):
                    validation.archive_block(1, {})
                neighbors.assert_called_once_with(target.with_suffix('.part.nc'), target, {}, START, END)
            self.assertEqual(target.read_bytes(), b'old')
            self.assertEqual(source.read_bytes(), b'new')
