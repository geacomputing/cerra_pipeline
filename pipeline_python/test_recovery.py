"""Exercise CERRA recovery with temporary files, synthetic data and fake services.

Set CERRA_TEST_PGBIN to a directory containing initdb and pg_ctl to run the
integration tests. The suite creates its own Unix-socket-only database.
"""

from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
import importlib
import json
import os
from pathlib import Path
import subprocess
import shutil
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import numpy as np
import psycopg
import requests as http
import xarray as xr

import cds_policy
import cds_recovery
import cleanup_cerra
import dispatcher
import download_cerra
import initialize_blocks
import merge_cerra
import pipeline
import process_cerra
import recovery
import validate_cerra


ROOT = Path(__file__).resolve().parents[1]
START = date(2024, 2, 29)
END = START


def configuration():
    return json.loads((ROOT / 'config.json').read_text())


def http_error(status, headers=None):
    response = http.Response()
    response.status_code = status
    response.headers.update(headers or {})
    return http.HTTPError(response=response)


class Interrupted(BaseException):
    """Simulate termination that bypasses workers' ordinary failure handlers."""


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
        policy = cds_policy.load_policy()
        cds_policy.validate_requests(cfg['cds']['dataset'], plan, policy)
        policy['official']['max_fields_per_request'] = 10000
        with self.assertRaisesRegex(ValueError, '11136 fields'):
            cds_policy.validate_requests(cfg['cds']['dataset'], plan, policy)

    def test_http_policy_and_server_delays(self):
        policy = cds_policy.load_policy()
        for status in (400, 401, 403, 404, 408, 413, 422, 429, 500, 502, 503, 504):
            self.assertEqual(cds_policy.error_code(http_error(status)), str(status))
            self.assertEqual(policy['errors'][str(status)]['http_status'], status)
        self.assertEqual(cds_policy.error_code(http.ConnectionError()), 'connection')
        self.assertEqual(cds_policy.error_code(http.ReadTimeout()), 'timeout')
        rule = policy['errors']['429']
        now = datetime(2026, 12, 11, tzinfo=timezone.utc)
        self.assertEqual(cds_policy.retry_delay(policy, rule, 3, {}, now), 480)
        self.assertEqual(cds_policy.retry_delay(policy, rule, 1, {'Retry-After': '5000'}, now), 5000)
        self.assertEqual(cds_policy.retry_delay(
            policy, rule, 1, {'Retry-After': 'Fri, 11 Dec 2026 00:20:00 GMT'}, now), 1200)


class NativeGribTests(unittest.TestCase):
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

    @unittest.skipUnless(shutil.which('cdo'), 'CDO required for native remapping')
    def test_native_cdo_remap_matches_requested_inventory(self):
        try:
            import eccodes as ec
        except (ImportError, RuntimeError) as exc:
            self.skipTest(f'ecCodes unavailable: {exc}')
        cfg = configuration()
        cfg['cds']['state_variables'] = {'temperature': '2t'}
        cfg['cds']['analysis_hours_utc'] = ['00:00']
        cfg['domain'].update(west=20, east=21, south=30, north=31, resolution_degrees=1)
        _, _, payload = next(p for p in download_cerra.requests(cfg, START, END) if p[0] == 'analysis')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / 'one.grib'
            output = root / 'remap.nc'
            grid = root / 'grid.txt'
            grid.write_text(process_cerra.generate_grid(cfg))
            msg = ec.codes_grib_new_from_samples('regular_ll_sfc_grib2')
            try:
                ec.codes_set(msg, 'shortName', '2t')
                ec.codes_set(msg, 'dataDate', 20240229)
                ec.codes_set(msg, 'dataTime', 0)
                ec.codes_set_values(msg, np.full(ec.codes_get(msg, 'numberOfPoints'), 280.))
                with path.open('wb') as stream:
                    ec.codes_write(msg, stream)
            finally:
                ec.codes_release(msg)
            subprocess.run(['cdo', '-f', 'nc4', f'remapbil,{grid}', path, output],
                           check=True, capture_output=True)
            process_cerra.verify_remap(output, cfg, payload)


@unittest.skipUnless(os.getenv('CERRA_TEST_PGBIN'), 'set CERRA_TEST_PGBIN for isolated PostgreSQL tests')
class RecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory(prefix='cerra-test-')
        cls.addClassCleanup(temp.cleanup)
        cls.directory = Path(temp.name)
        pg_bin = Path(os.environ['CERRA_TEST_PGBIN'])
        data = cls.directory / 'data'
        subprocess.run([pg_bin / 'initdb', '-D', data, '-A', 'trust', '--no-locale', '-E', 'UTF8'],
                       check=True, stdout=subprocess.DEVNULL)
        control = [pg_bin / 'pg_ctl', '-D', data]
        subprocess.run(control + ['-l', cls.directory / 'postgres.log',
                                  '-o', f"-h '' -k {cls.directory} -p 55439", '-w', 'start'],
                       check=True, stdout=subprocess.DEVNULL)
        cls.addClassCleanup(subprocess.run, control + ['-m', 'fast', '-w', 'stop'],
                            check=True, stdout=subprocess.DEVNULL)

    def connect(self):
        # Supply explicit local socket parameters, independent of production config and PGHOST.
        return psycopg.connect(host=str(self.directory), port=55439, dbname='postgres',
                               user=self.pg_user, options=f'-c search_path={self.schema}')

    def setUp(self):
        import getpass
        import uuid

        self.pg_user = getpass.getuser()
        self.schema = 'test_' + uuid.uuid4().hex
        with self.connect() as conn:
            conn.execute(f'CREATE SCHEMA {self.schema}')
            conn.execute((ROOT / 'schema.sql').read_text())
        self.addCleanup(self.drop_schema)
        work = tempfile.TemporaryDirectory(dir=self.directory)
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        self.cfg = configuration()
        self.cfg['paths'].update(root=str(self.work), output='archive', temporary='stage')
        self.cfg['domain'].update(west=20, east=21, south=30, north=31, resolution_degrees=1)
        self.cfg['execution'].update(minimum_free_space_gb=0, retry_delay_seconds=0,
                                     stop_on_failure=True, retain_failed_block_files=True)
        self.cfg['processing']['compression_level'] = 1
        self.plan = list(download_cerra.requests(self.cfg, START, END))
        self.dataset = self.cfg['cds']['dataset']
        self.policy = cds_policy.load_policy()
        self.policy['local']['min_submission_interval_seconds'] = 0

        patches = ExitStack()
        self.addCleanup(patches.close)
        for name in ('cds_recovery', 'cleanup_cerra', 'database', 'dispatcher', 'download_cerra',
                     'initialize_blocks', 'merge_cerra', 'pipeline', 'validate_cerra'):
            patches.enter_context(patch.object(importlib.import_module(name), 'connect', self.connect))
        self.block = self.insert_block(START, END)
        self.staging = self.work / 'stage' / f'block_{self.block:06d}'
        self.grib = download_cerra.download_folder(self.cfg, self.block)
        self.archive = self.work / 'archive' / 'cerra_20240229_20240229.nc'
        for directory in (self.staging, self.grib, self.archive.parent):
            directory.mkdir(parents=True, exist_ok=True)

    def drop_schema(self):
        with self.connect() as conn:
            conn.execute(f'DROP SCHEMA {self.schema} CASCADE')

    def insert_block(self, start, end, status='PENDING'):
        with self.connect() as conn:
            return conn.execute(
                'INSERT INTO blocks(start_date,end_date,status) VALUES (%s,%s,%s) RETURNING id',
                (start, end, status),
            ).fetchone()[0]

    def state(self, status=None):
        with self.connect() as conn:
            if status is not None:
                conn.execute('UPDATE blocks SET status=%s WHERE id=%s', (status, self.block))
            return conn.execute('SELECT status FROM blocks WHERE id=%s', (self.block,)).fetchone()[0]

    def checkpoint(self, apply=True):
        with self.connect() as conn:
            return recovery.reconcile(conn, self.cfg, self.block, START, END, self.state(), apply=apply)

    def remap(self, payload, path):
        inventory = merge_cerra.request_inventory(payload, self.cfg)
        names = {name for name, _, _ in inventory}
        if '10wdir' in names:
            names.remove('10wdir')
            names.update(('wind_sin', 'wind_cos'))
        times = merge_cerra.valid_times(inventory)
        constants = {'2t': 280, 'skt': 280, 'sp': 101000, '10si': 10, '2r': 60,
                     'wind_cos': 1, 'wind_sin': 0}
        ds = xr.Dataset(
            {name: (('time', 'lat', 'lon'), np.full((len(times), 2, 2), constants.get(name, 0), 'float32'))
             for name in names},
            coords={'time': times, 'lat': [30., 31.], 'lon': [20., 21.]},
        )
        for name in ('tp', 'eva'):
            if name in ds:
                ds[name].attrs['units'] = 'm'
        ds.to_netcdf(path, engine='netcdf4')

    def remaps(self):
        for _, key, payload in self.plan:
            self.remap(payload, self.staging / f'{key}.nc')

    def prepared(self):
        _, key, payload = self.plan[0]
        target = self.grib / f'{key}.grib'
        download_cerra.prepare_download(self.block, self.dataset, key, payload, target)
        return key, payload, target.with_suffix('.grib.part')

    def retrieve(self, client, key, payload, partial):
        cds_recovery.retrieve(client, self.block, key, self.dataset, payload, partial, self.policy, 0)

    def test_redownload_cleans_only_current_block_and_preserves_cds_request(self):
        self.cfg['execution']['retain_failed_block_files'] = False
        key, _, partial = self.prepared()
        target = self.grib / f'{key}.grib'
        target.write_bytes(b'old GRIB')
        partial.write_bytes(b'partial GRIB')
        (self.staging / 'old.nc').touch()
        archive_partial = self.archive.with_suffix('.part.nc')
        archive_partial.touch()
        other_block = self.grib.with_name('block_000002')
        other_block.mkdir()
        (other_block / 'keep.grib').touch()
        with self.connect() as conn:
            conn.execute("""
                UPDATE downloads SET status='COMPLETED', file_size=8, cds_request_id='tracked'
                WHERE block_id=%s
            """, (self.block,))

        def download(block_id, config, *, missing_keys):
            self.assertEqual(block_id, self.block)
            self.assertEqual(missing_keys, {key for _, key, _ in self.plan})
            self.assertFalse(self.grib.exists())
            self.assertFalse(self.staging.exists())
            self.assertFalse(archive_partial.exists())
            self.assertTrue((other_block / 'keep.grib').is_file())
            with self.connect() as conn:
                self.assertEqual(conn.execute("""
                    SELECT cds_request_id, status, file_size FROM downloads WHERE block_id=%s
                """, (self.block,)).fetchone(), ('tracked', 'PENDING', None))
            self.state('DOWNLOADED')

        with (
            patch.object(recovery, 'verify_grib'),
            patch.object(recovery, 'check_archived_stress', side_effect=ValueError('partial archive')),
            patch.object(pipeline, 'download_block', side_effect=download) as mocked_download,
        ):
            pipeline.run_pipeline(self.block, self.cfg, dry_run=True, download_only=True)
            self.assertTrue(partial.is_file())
            mocked_download.assert_not_called()
            pipeline.run_pipeline(self.block, self.cfg, download_only=True)
            mocked_download.assert_called_once()

    def test_download_interruption_preserves_id_and_never_promotes_partial(self):
        key, payload, partial = self.prepared()
        client = Mock()
        remote = client.submit.return_value
        remote.request_id = 'original'
        remote.results_ready = True
        remote.get_results.return_value.content_length = 4
        def die_during_transfer(*args, **kwargs):
            partial.write_bytes(b'half')
            raise Interrupted()
        with patch.object(cds_recovery.requests, 'get', side_effect=die_during_transfer):
            with self.assertRaises(Interrupted):
                self.retrieve(client, key, payload, partial)
        with self.connect() as conn:
            self.assertEqual(cds_recovery.pending_request(conn, self.block, key)[0], 'original')
        with patch.object(recovery, 'verify_grib', side_effect=ValueError('bad inventory')):
            self.assertEqual(self.checkpoint()[0], 'PENDING')
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.iter_content.return_value = [b'data']
        client.get_remote.return_value = remote
        with patch.object(cds_recovery.requests, 'get', return_value=response):
            self.retrieve(client, key, payload, partial)
        client.submit.assert_called_once()
        client.get_remote.assert_called_with('original')
        self.assertEqual(partial.read_bytes(), b'data')
        with self.connect() as conn:
            events = conn.execute("""
                SELECT step, status, message::jsonb FROM pipeline_events
                WHERE step IN ('CDS_WAIT', 'CDS_TRANSFER') ORDER BY id
            """).fetchall()
        self.assertEqual(events, [
            ('CDS_WAIT', 'COMPLETED', {}),
            ('CDS_TRANSFER', 'FAILED', {'bytes': 0, 'expected_bytes': 4}),
            ('CDS_WAIT', 'COMPLETED', {}),
            ('CDS_TRANSFER', 'COMPLETED', {'bytes': 4, 'expected_bytes': 4}),
        ])


    def test_grib_reconciliation_adopts_complete_partial_repairs_db_and_keeps_good_file(self):
        for _, key, _ in self.plan:
            (self.grib / f'{key}.grib.part').write_bytes(b'valid')
        self.state('INTERPOLATED')
        def verify(path, *_):
            if path.read_bytes() != b'valid':
                raise ValueError('bad inventory')
        with patch.object(recovery, 'verify_grib', side_effect=verify):
            self.assertEqual(self.checkpoint(), ('DOWNLOADED', []))
            self.assertEqual(self.checkpoint(), ('DOWNLOADED', []))
        with self.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM downloads WHERE status='COMPLETED'").fetchone()[0], 3)
        self.assertEqual(len(list(self.grib.glob('*.grib'))), 3)
        self.assertFalse(list(self.grib.glob('*.part')))

    def test_submission_receipt_lost_recovers_by_matching_payload(self):
        key, payload, partial = self.prepared()
        with self.connect() as conn:
            conn.execute("UPDATE downloads SET status='SUBMITTING', last_submission_at=NOW()")
        client = Mock()
        remote = client.get_remote.return_value
        remote.request_id = 'matched'
        remote.created_at = datetime.now(timezone.utc)
        remote.collection_id = self.dataset
        remote.request = payload
        remote.results_ready = True
        remote.get_results.side_effect = Interrupted
        client.get_jobs.return_value.request_ids = ['matched']
        with self.assertRaises(Interrupted):
            self.retrieve(client, key, payload, partial)
        client.submit.assert_not_called()
        with self.connect() as conn:
            self.assertEqual(cds_recovery.pending_request(conn, self.block, key)[0], 'matched')

    def test_cds_retry_after_network_and_terminal_errors_survive_interruption(self):
        key, payload, partial = self.prepared()
        client = Mock()
        with self.connect() as conn:
            conn.execute("UPDATE downloads SET cds_request_id='old'")
        client.get_remote.side_effect = [http_error(503, {'Retry-After': '600'}),
                                         http.ReadTimeout(), http_error(403)]
        for index, expected in enumerate((True, True, False), start=1):
            with self.assertRaises(cds_policy.CDSFailure) as error:
                self.retrieve(client, key, payload, partial)
            self.assertEqual(error.exception.retry, expected)
            with self.connect() as conn:
                _, status, attempts, at, _ = cds_recovery.pending_request(conn, self.block, key)
                self.assertEqual(attempts, index)
                self.assertEqual(status, 'RETRY' if expected else 'TERMINAL')
                if index == 1:
                    self.assertGreater(at - datetime.now(timezone.utc), timedelta(seconds=590))
                    with self.assertRaisesRegex(cds_policy.CDSFailure, 'deferred'):
                        self.retrieve(client, key, payload, partial)
                conn.execute("UPDATE downloads SET retry_at=NOW()-interval '1 second'")
        client.submit.assert_not_called()
        with self.connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM pipeline_events WHERE step='CDS_ERROR'").fetchone()[0], 3)

    def test_expired_request_replaced_after_backoff(self):
        key, payload, partial = self.prepared()
        with self.connect() as conn:
            conn.execute("UPDATE downloads SET cds_request_id='expired'")
        client = Mock()
        client.get_remote.side_effect = http_error(404)
        with self.assertRaises(cds_policy.CDSFailure) as error:
            self.retrieve(client, key, payload, partial)
        self.assertTrue(error.exception.retry)
        with self.connect() as conn:
            self.assertIsNone(cds_recovery.pending_request(conn, self.block, key)[0])
            conn.execute("UPDATE downloads SET retry_at=NOW()-interval '1 second'")
        client.submit.return_value.request_id = 'replacement'
        client.submit.return_value.get_results.side_effect = Interrupted
        with self.assertRaises(Interrupted):
            self.retrieve(client, key, payload, partial)
        client.submit.assert_called_once()

    def test_interpolation_interruption_resumes_only_incomplete_products(self):
        self.state('DOWNLOADED')
        for _, key, payload in self.plan:
            target = self.grib / f'{key}.grib'
            target.write_bytes(b'valid')
            download_cerra.prepare_download(self.block, self.dataset, key, payload, target)
            download_cerra.record_complete(self.block, key, target)
        _, key, payload = self.plan[0]
        self.remap(payload, self.staging / f'{key}.part.nc')
        missing = dict((key, payload) for _, key, payload in self.plan[1:])
        dirty = self.staging / f'{self.plan[1][1]}.ordinary.nc'
        dirty.write_bytes(b'partial subsetting')
        interrupted = True
        def fake_cdo(cmd, **kwargs):
            nonlocal interrupted
            destination = Path(cmd[-1])
            product = destination.name.split('.')[0]
            self.assertIn(product, missing)
            if interrupted:
                destination.write_bytes(b'incomplete remap')
                interrupted = False
                raise Interrupted()
            if destination.name.endswith('.part.nc'):
                self.remap(missing[product], destination)
            else:
                destination.touch()
        with patch.object(recovery, 'verify_grib', return_value=None):
            self.assertEqual(self.checkpoint()[0], 'DOWNLOADED')
            with patch.object(process_cerra.subprocess, 'run', side_effect=fake_cdo):
                with self.assertRaises(Interrupted):
                    process_cerra.interpolate_block(self.cfg, self.block)
                self.assertEqual(self.checkpoint()[0], 'DOWNLOADED')
                process_cerra.interpolate_block(self.cfg, self.block)
        self.assertEqual(self.checkpoint(), ('INTERPOLATED', []))
        self.assertFalse(dirty.exists())

    def test_resume_merge_deaccumulation_validation_transfer_and_cleanup(self):
        self.remaps()
        self.assertEqual(self.checkpoint()[0], 'INTERPOLATED')
        original_write = xr.Dataset.to_netcdf
        def bad_merge(ds, path, *args, **kwargs):
            Path(path).write_bytes(b'partial merge')
            raise Interrupted()
        with patch.object(xr.Dataset, 'to_netcdf', bad_merge):
            with self.assertRaises(Interrupted):
                merge_cerra.merge_block(self.block, self.cfg)
        self.assertEqual(self.checkpoint()[0], 'INTERPOLATED')
        self.assertIs(xr.Dataset.to_netcdf, original_write)
        merge_cerra.merge_block(self.block, self.cfg)
        expected = self.staging / 'hourly.nc'
        with xr.open_dataset(expected) as ds:
            self.assertEqual(ds.sizes['time'], 24)
            self.assertEqual(float(ds.tp.isel(time=0, lon=0, lat=0)), 0)
        self.assertEqual(self.checkpoint()[0], 'MERGED')
        with patch.object(validate_cerra, 'inspect_file', side_effect=Interrupted):
            with self.assertRaises(Interrupted):
                validate_cerra.validate_block(self.block, self.cfg)
        self.assertEqual(self.checkpoint()[0], 'MERGED')
        def bad_transfer(source, path):
            path.write_bytes(b'partial transfer')
            raise Interrupted()
        with patch.object(validate_cerra.shutil, 'copyfile', side_effect=bad_transfer):
            with self.assertRaises(Interrupted):
                validate_cerra.validate_block(self.block, self.cfg)
        self.assertEqual(self.checkpoint()[0], 'VERIFIED')
        with patch.object(validate_cerra, 'record_output', side_effect=Interrupted):
            with self.assertRaises(Interrupted):
                validate_cerra.validate_block(self.block, self.cfg)
        digest = validate_cerra.checksum(self.archive)
        self.assertEqual(self.checkpoint()[0], 'VALIDATED')
        self.assertEqual(self.checkpoint()[0], 'VALIDATED')
        original_unlink = Path.unlink
        def kill_cleanup(path, **kwargs):
            original_unlink(path, **kwargs)
            raise Interrupted()
        with patch.object(Path, 'unlink', kill_cleanup):
            with self.assertRaises(Interrupted):
                cleanup_cerra.cleanup_block(self.block, self.cfg)
        self.assertEqual(self.checkpoint()[0], 'VALIDATED')
        pipeline.run_pipeline(self.block, self.cfg)
        pipeline.run_pipeline(self.block, self.cfg)
        self.assertEqual(self.state(), 'COMPLETED')
        self.assertEqual(validate_cerra.checksum(self.archive), digest)
        self.assertFalse(list(self.staging.iterdir()))
        with self.connect() as conn:
            self.assertFalse(conn.execute("SELECT 1 FROM pipeline_events WHERE status='STARTED'").fetchone())

    def test_corrupt_archive_falls_back_to_verified_staging(self):
        self.remaps()
        self.assertEqual(self.checkpoint()[0], 'INTERPOLATED')
        merge_cerra.merge_block(self.block, self.cfg)
        validate_cerra.validate_block(self.block, self.cfg)
        digest = validate_cerra.checksum(self.archive)
        with self.archive.open('ab') as stream:
            stream.write(b'corrupt')
        self.assertEqual(self.checkpoint()[0], 'VERIFIED')
        validate_cerra.archive_block(self.block, self.cfg)
        self.assertEqual(validate_cerra.checksum(self.archive), digest)
        self.assertEqual(self.checkpoint()[0], 'VALIDATED')

    def test_validation_rejects_bad_fields_and_allows_spatial_gaps(self):
        self.remaps()
        self.assertEqual(self.checkpoint()[0], 'INTERPOLATED')
        merge_cerra.merge_block(self.block, self.cfg)
        staged = self.staging / 'hourly.nc'
        with xr.open_dataset(staged) as dataset:
            fixture = dataset.load()
        target = self.staging / 'test.nc'
        for change, message in (
            (lambda ds: ds.assign_coords(time=[ds.time.values[0]] * 24), 'timestamps'),
            (lambda ds: ds.assign_coords(lon=[20., 21.5]), 'Incorrect lon axis'),
            (lambda ds: ds.drop_vars('tp'), 'Variable mismatch'),
            (lambda ds: ds.assign(t2m=ds.t2m * np.float32(np.inf)), 'Infinite data'),
            (lambda ds: ds.assign(t2m=ds.t2m * np.float32(np.nan)), 'Empty hourly field'),
            (lambda ds: ds.assign(t2m=ds.t2m * np.float32(2)), 'Implausible t2m'),
        ):
            with self.subTest(message=message):
                change(fixture).to_netcdf(target, engine='netcdf4')
                with self.assertRaisesRegex(ValueError, message):
                    validate_cerra.inspect_file(target, self.cfg, START, END)
        fixture.t2m.values[:, 0, 0] = np.nan
        fixture.to_netcdf(target, engine='netcdf4')
        self.assertEqual(validate_cerra.inspect_file(target, self.cfg, START, END),
                         validate_cerra.checksum(target))

    def test_dispatch_timeout_uses_recorded_checkpoint_and_blocks_duplicate_job(self):
        self.cfg['slurm']['adaptive_time'] = True
        with self.connect() as conn:
            conn.execute("UPDATE blocks SET status='MERGING', checkpoint='INTERPOLATED', slurm_job_id=100, attempts=1")
            conn.execute("""INSERT INTO pipeline_events (block_id,step,status,slurm_job_id,message,variable)
                            VALUES (%s,'SLURM_SUBMITTED','COMPLETED',100,'03:00:00','INTERPOLATED')""",
                         (self.block,))
        commands = []
        def slurm(cmd, **kwargs):
            commands.append(cmd)
            return {'squeue': '', 'sacct': '100|TIMEOUT\n', 'scontrol': 'controller is UP',
                    'sinfo': 'up|idle|n1\n', 'sbatch': '101;cluster\n'}[cmd[0]]
        with patch.object(dispatcher.subprocess, 'check_output', side_effect=slurm):
            dispatcher.dispatch(self.cfg)
        self.assertEqual(self.state(), 'MERGING')
        self.assertIn('--time=04:30:00', commands[-1])
        with self.connect() as conn:
            self.assertEqual(conn.execute('SELECT attempts,slurm_job_id FROM blocks').fetchone(), (2, 101))
        with patch.object(dispatcher.subprocess, 'check_output', return_value='101 PENDING') as slurm:
            dispatcher.dispatch(self.cfg)
        self.assertEqual(slurm.call_count, 1)

    def test_worker_holds_oversized_request_at_preflight(self):
        self.policy['official']['max_fields_per_request'] = 2
        with patch.object(pipeline, 'load_policy', return_value=self.policy):
            with self.assertRaisesRegex(ValueError, 'fields exceeds'):
                pipeline.run_pipeline(self.block, self.cfg)
        self.assertEqual(self.state(), 'BLOCKED')
        with self.connect() as conn:
            self.assertIn('fields exceeds', conn.execute('SELECT hold_reason FROM blocks').fetchone()[0])

    def test_dispatch_skips_blocked_and_cooling_down_blocks(self):
        self.cfg['execution'].update(stop_on_failure=False, retry_delay_seconds=300)
        blocked = self.insert_block(date(2024, 3, 1), date(2024, 3, 1), 'BLOCKED')
        waiting = self.insert_block(date(2024, 3, 2), date(2024, 3, 2), 'FAILED')
        key = next(iter(download_cerra.requests(self.cfg, date(2024, 3, 1), date(2024, 3, 1))))[1]
        with self.connect() as conn:
            conn.execute("UPDATE blocks SET error_message='Terminal CDS failure' WHERE id=%s", (blocked,))
            conn.execute("""
                INSERT INTO downloads (block_id, product_type, status, cds_request_id)
                VALUES (%s, %s, 'TERMINAL', 'tracked')
            """, (blocked, key))
            conn.execute("""
                UPDATE blocks SET dispatch_after=NOW() + interval '5 minutes' WHERE id=%s
            """, (waiting,))

        def slurm(cmd, **kwargs):
            return {'squeue': '', 'scontrol': 'controller is UP',
                    'sinfo': 'up|idle|n1\n', 'sbatch': '101;cluster\n'}[cmd[0]]

        with patch.object(dispatcher.subprocess, 'check_output', side_effect=slurm):
            dispatcher.dispatch(self.cfg, dry_run=True)
            with self.connect() as conn:
                self.assertEqual(conn.execute('SELECT status FROM blocks WHERE id=%s',
                                              (blocked,)).fetchone(), ('BLOCKED',))
            dispatcher.dispatch(self.cfg)

        with self.connect() as conn:
            self.assertEqual(conn.execute('SELECT status, hold_reason FROM blocks WHERE id=%s',
                                          (blocked,)).fetchone(),
                             ('PENDING', 'Terminal CDS failure'))
            self.assertEqual(conn.execute('SELECT status, cds_request_id FROM downloads WHERE block_id=%s',
                                          (blocked,)).fetchone(), ('TERMINAL', 'tracked'))
            self.assertEqual(conn.execute('SELECT id FROM blocks WHERE slurm_job_id=101').fetchone(),
                             (self.block,))
            conn.execute("UPDATE blocks SET status='COMPLETED' WHERE id=%s", (self.block,))

        with patch.object(dispatcher.subprocess, 'check_output', side_effect=slurm) as commands:
            dispatcher.dispatch(self.cfg)
            self.assertFalse(any(call.args[0][0] == 'sbatch' for call in commands.call_args_list))

        with self.connect() as conn:
            conn.execute("UPDATE downloads SET status='RETRY', cds_request_id=NULL WHERE block_id=%s",
                         (blocked,))
            conn.execute("UPDATE blocks SET hold_reason=NULL, error_message=NULL WHERE id=%s", (blocked,))
        with patch.object(dispatcher.subprocess, 'check_output', side_effect=slurm):
            dispatcher.dispatch(self.cfg)
        with self.connect() as conn:
            self.assertEqual(conn.execute('SELECT slurm_job_id, hold_reason FROM blocks WHERE id=%s',
                                          (blocked,)).fetchone(), (101, None))

    def test_real_killed_worker_releases_lock_and_resumes(self):
        self.remaps()
        script = """
import time
from database import WORKER_LOCK, connect, start_step
with connect() as conn:
    conn.execute('SELECT pg_advisory_lock(%s::bigint)', (WORKER_LOCK,))
    conn.commit()
    start_step(1, 'MERGING')
    print('ready', flush=True)
    time.sleep(60)
"""
        env = os.environ | dict(PGHOST=str(self.directory), PGPORT='55439', PGDATABASE='postgres',
                                PGUSER=self.pg_user, PGOPTIONS=f'-c search_path={self.schema}',
                                PYTHONPATH=str(ROOT / 'pipeline_python'), SLURM_JOB_ID='900')
        with subprocess.Popen([sys.executable, '-c', script], stdout=subprocess.PIPE,
                              text=True, env=env) as worker:
            try:
                self.assertEqual(worker.stdout.readline().strip(), 'ready')
                self.assertEqual(self.state(), 'MERGING')
            finally:
                worker.kill()
                worker.wait(timeout=10)
        pipeline.run_pipeline(self.block, self.cfg)
        self.assertEqual(self.state(), 'COMPLETED')

    def test_schema_migration_updates_existing_database_and_is_idempotent(self):
        with self.connect() as conn:
            conn.execute("""
                ALTER TABLE downloads DROP COLUMN request_fingerprint, DROP COLUMN retry_count,
                    DROP COLUMN retry_at, DROP COLUMN last_submission_at
            """)
            conn.execute("INSERT INTO downloads (block_id, product_type, cds_request_id) VALUES (%s, 'test', 'prior')",
                         (self.block,))
        with self.assertRaisesRegex(RuntimeError, 'Apply recovery.sql'):
            pipeline.run_pipeline(self.block, self.cfg)
        for _ in range(2):
            with self.connect() as conn:
                conn.execute((ROOT / 'recovery.sql').read_text())
                self.assertEqual(conn.execute('SELECT cds_request_id,retry_count FROM downloads').fetchone(),
                                 ('prior', 0))

    def test_repeated_ambiguous_submissions_exhaust_budget_without_duplicate(self):
        key, payload, partial = self.prepared()
        client = Mock()
        client.submit.side_effect = http.ReadTimeout()
        client.get_jobs.return_value.request_ids = []
        self.policy['local']['max_retry_attempts'] = 1
        with self.assertRaises(cds_policy.CDSFailure) as first:
            self.retrieve(client, key, payload, partial)
        self.assertTrue(first.exception.retry)
        with self.connect() as conn:
            conn.execute("UPDATE downloads SET retry_at=NOW()-interval '1 second'")
        with self.assertRaises(cds_policy.CDSFailure) as last:
            self.retrieve(client, key, payload, partial)
        self.assertFalse(last.exception.retry)
        client.submit.assert_called_once()

    def test_monthly_migration_keeps_completed_and_started_weeks(self):
        self.cfg['period'].update(start_date='2024-02-01', end_date='2024-03-02')
        self.state('COMPLETED')
        self.insert_block(date(2024, 2, 1), date(2024, 2, 7))
        self.insert_block(date(2024, 2, 8), date(2024, 2, 14), 'DOWNLOADED')
        self.insert_block(date(2024, 2, 15), date(2024, 2, 17))
        self.insert_block(date(2024, 2, 18), date(2024, 2, 21))
        keep = self.insert_block(date(2024, 2, 22), date(2024, 2, 28))
        (download_cerra.download_folder(self.cfg, keep)).mkdir()
        (download_cerra.download_folder(self.cfg, keep) / 'orphan.grib.part').touch()
        with self.connect() as conn:
            initialize_blocks.register_plan(conn, self.cfg, migrate=True, apply=True)
        with self.connect() as conn:
            initialize_blocks.register_plan(conn, self.cfg, migrate=True, apply=True)
            rows = conn.execute('SELECT id,start_date,end_date,status FROM blocks ORDER BY start_date').fetchall()
        self.assertEqual([(a.day, b.day) for _, a, b, _ in rows],
                         [(1, 7), (8, 14), (15, 21), (22, 28), (29, 29), (1, 2)])
        self.assertEqual(rows[3][0], keep)
        self.assertEqual(rows[4][3], 'COMPLETED')


if __name__ == '__main__':
    unittest.main()
