"""Portable tests of the per-block report, without a Slurm allocation."""
import json
import importlib.util
import sys
from types import SimpleNamespace
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, MagicMock, patch

from memory_monitor import MIB, MemoryMonitor, block_key, job_cgroup, requested_mib

CONFIG = {'slurm': {'memory': '16G'}}


class MemoryMonitorTests(unittest.TestCase):
    def test_requested_memory(self):
        self.assertEqual(requested_mib(CONFIG, {'SLURM_MEM_PER_NODE': '32768'}),
                         (32768, 'SLURM_MEM_PER_NODE'))
        self.assertEqual(requested_mib(CONFIG, {'SLURM_MEM_PER_CPU': '4096',
                                               'SLURM_CPUS_PER_TASK': '2'}),
                         (8192, 'SLURM_MEM_PER_CPU'))
        self.assertEqual(requested_mib(CONFIG, {}), (16384, 'config'))

    def test_cgroup_v2_only_slurm_job_ancestor(self):
        with tempfile.TemporaryDirectory() as mount:
            job = Path(mount, 'slurm', 'job_123')
            job.mkdir(parents=True)
            (job / 'memory.peak').write_text('12345')
            cgroups = '0::/slurm/job_123/step_batch/task_0\n'
            info = f'29 23 0:27 / {mount} rw - cgroup2 cgroup rw\n'
            self.assertEqual(job_cgroup('123', cgroups, info),
                             (job / 'memory.peak', 'slurm_job_cgroup_peak'))
            self.assertIsNone(job_cgroup('999', cgroups, info))

    def test_cgroup_v1_mounted_subtree(self):
        with tempfile.TemporaryDirectory() as mount:
            job = Path(mount, 'uid_4', 'job_123')
            job.mkdir(parents=True)
            (job / 'memory.usage_in_bytes').write_text('1024')
            cgroups = '5:memory:/slurm/uid_4/job_123/step_batch\n'
            info = f'29 23 0:27 /slurm {mount} rw - cgroup cgroup rw,memory\n'
            self.assertEqual(job_cgroup('123', cgroups, info),
                             (job / 'memory.usage_in_bytes', 'slurm_job_cgroup_sampled'))

    def test_multiple_blocks_retries_and_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, 'memory_report.json')
            with patch('memory_monitor.os.environ', {'SLURM_MEM_PER_NODE':'32768'}), \
                 patch('memory_monitor.make_reader', return_value=(lambda: 5 * MIB + 1, 'test')):
                with MemoryMonitor(path, CONFIG, 1, '11', '2026-04-01', '2026-04-30'):
                    self.assertEqual(json.loads(path.read_text())['blocks']['1:2026-04-01:2026-04-30']['attempts']['11']['status'], 'running')
                with self.assertRaises(RuntimeError):
                    with MemoryMonitor(path, CONFIG, 1, '12', '2026-04-01', '2026-04-30'):
                        raise RuntimeError('mock processing failure')
                with MemoryMonitor(path, CONFIG, 2, '13', '2026-05-01', '2026-05-31'):
                    pass
            data = json.loads(path.read_text())['blocks']
            first = '1:2026-04-01:2026-04-30'
            second = '2:2026-05-01:2026-05-31'
            self.assertEqual(set(data), {first, second})
            self.assertEqual(data[first]['block_id'], '1')
            self.assertEqual(data[first]['attempts']['11']['peak_used_mib'], 6)
            self.assertEqual(data[first]['attempts']['11']['requested_mib'], 32768)
            self.assertEqual(data[first]['attempts']['11']['status'], 'completed')
            self.assertEqual(data[first]['attempts']['12']['status'], 'failed')
            self.assertEqual(data[second]['attempts']['13']['status'], 'completed')

    def test_peak_saved_during_job_and_never_decreases(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, 'memory_report.json')
            current = [1 * MIB]
            with patch('memory_monitor.make_reader', return_value=(lambda: current[0], 'test')):
                with MemoryMonitor(path, CONFIG, 1, '11', 'a', 'b', interval=.01):
                    current[0] = 4 * MIB
                    deadline = time.monotonic() + 2
                    while time.monotonic() < deadline:
                        record = json.loads(path.read_text())['blocks']['1:a:b']['attempts']['11']
                        if record['peak_used_mib'] == 4:
                            break
                        time.sleep(.02)
                    self.assertEqual(record['peak_used_mib'], 4)
                    current[0] = 2 * MIB
            self.assertEqual(json.loads(path.read_text())['blocks']['1:a:b']['attempts']['11']['peak_used_mib'], 4)

    def test_unavailable_measurement_is_null(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, 'memory_report.json')
            with patch('memory_monitor.make_reader', return_value=(lambda: None, 'test')):
                with MemoryMonitor(path, CONFIG, 1, '11', 'a', 'b'):
                    pass
            self.assertIsNone(json.loads(path.read_text())['blocks']['1:a:b']['attempts']['11']['peak_used_mib'])

    def test_corrupt_report_does_not_overwrite_or_block(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, 'memory_report.json')
            path.write_text('broken')
            with patch('memory_monitor.make_reader', return_value=(lambda: 1, 'test')):
                with MemoryMonitor(path, CONFIG, 1, '11', 'a', 'b'):
                    pass
            self.assertEqual(path.read_text(), 'broken')

    def test_reused_database_id_does_not_mix_months(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, 'memory_report.json')
            with patch('memory_monitor.make_reader', return_value=(lambda: 5 * MIB, 'test')):
                # Even a reused Slurm ID cannot mix the attempts of separate date ranges.
                with MemoryMonitor(path, CONFIG, 1, '11', '2026-04-01', '2026-04-30'):
                    pass
                with MemoryMonitor(path, CONFIG, 1, '11', '2026-05-01', '2026-05-31'):
                    pass
            data = json.loads(path.read_text())
            self.assertEqual(data['schema_version'], 2)
            self.assertEqual(len(data['blocks']), 2)
            for start, end in (('2026-04-01', '2026-04-30'),
                               ('2026-05-01', '2026-05-31')):
                block = data['blocks'][block_key('1', start, end)]
                self.assertEqual((block['block_id'], block['start_date'], block['end_date']),
                                 ('1', start, end))
                self.assertEqual(block['attempts']['11']['status'], 'completed')

    def test_migrate_v1_while_preserving_attempts_and_peak(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, 'memory_report.json')
            old_record = {'job_id': '11', 'requested_mib': 16384, 'request_source': 'config',
                          'peak_used_mib': 17, 'peak_observed_at_utc': '2026-04-05T00:00:00Z',
                          'measurement': 'test', 'status': 'completed',
                          'started_at_utc': '2026-04-04T00:00:00Z',
                          'finished_at_utc': '2026-04-06T00:00:00Z'}
            old_block = {'start_date': '2026-04-01', 'end_date': '2026-04-30',
                         'attempts': {'11': old_record}}
            path.write_text(json.dumps({'schema_version': 1, 'blocks': {'1': old_block}}))
            with patch('memory_monitor.make_reader', return_value=(lambda: 4 * MIB, 'test')):
                with MemoryMonitor(path, CONFIG, 1, '12', '2026-05-01', '2026-05-31'):
                    pass
                data = json.loads(path.read_text())
                self.assertEqual(data['schema_version'], 2)
                april = data['blocks']['1:2026-04-01:2026-04-30']
                self.assertEqual(april, {**old_block, 'block_id': '1'})
                self.assertEqual(data['blocks']['1:2026-05-01:2026-05-31']['attempts']['12']['peak_used_mib'], 4)
                # Re-enter the original attempt at a smaller observation: never lower the peak.
                with MemoryMonitor(path, CONFIG, 1, '11', '2026-04-01', '2026-04-30'):
                    pass
            april = json.loads(path.read_text())['blocks']['1:2026-04-01:2026-04-30']
            self.assertEqual(april['attempts']['11']['peak_used_mib'], 17)

    def test_malformed_nested_reports_are_preserved_and_do_not_block(self):
        good_block = {'start_date': 'a', 'end_date': 'b', 'attempts': {}}
        malformed = [
            {'schema_version': 1, 'blocks': {'1': None}},
            {'schema_version': 1, 'blocks': {'1': {**good_block, 'attempts': []}}},
            {'schema_version': 1, 'blocks': {'1': {**good_block, 'attempts': {'11': None}}}},
            {'schema_version': 1, 'blocks': {'1': {**good_block, 'attempts': {
                '11': {'measurement': 'test', 'peak_used_mib': 'bad'}}}}},
            {'schema_version': 2, 'blocks': {'1:a:b': good_block}},
            {'schema_version': 2, 'blocks': {'wrong': {**good_block, 'block_id': '1'}}},
            {'schema_version': 99, 'blocks': {}},
        ]
        for data in malformed:
            with self.subTest(data=data), tempfile.TemporaryDirectory() as folder:
                path = Path(folder, 'memory_report.json')
                original = json.dumps(data)
                path.write_text(original)
                with patch('memory_monitor.make_reader', return_value=(lambda: MIB, 'test')), \
                     patch('sys.stderr') as stderr:
                    with MemoryMonitor(path, CONFIG, 1, '11', 'a', 'b') as monitor:
                        self.assertIsNone(monitor.record)
                    self.assertTrue(stderr.write.called)
                self.assertEqual(path.read_text(), original)

    def test_pipeline_entrypoint_records_block(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            config = {'slurm': {'memory': '32G'},
                      'paths': {'root': str(root), 'logs': 'logs'},
                      'execution': {'retry_delay_seconds': 300}}
            db = MagicMock()
            db.execute.side_effect = [
                Mock(fetchone=lambda: (True,)),
                Mock(fetchone=lambda: ('PENDING', 123, '2026-04-01', '2026-04-30')),
            ]
            conn = MagicMock()
            conn.__enter__.return_value = db
            stages = {name: Mock() for name in ('download_block', 'crop_block', 'merge_block',
                                               'verify_block', 'archive_block', 'cleanup_block')}
            modules = {
                'database': SimpleNamespace(CONFIG=root/'config.json', WORKER_LOCK=1,
                                            close_interrupted_events=Mock(), connect=lambda: conn),
                'download_cerra': SimpleNamespace(download_block=stages['download_block']),
                'process_cerra': SimpleNamespace(crop_block=stages['crop_block']),
                'merge_cerra': SimpleNamespace(merge_block=stages['merge_block']),
                'validate_cerra': SimpleNamespace(verify_block=stages['verify_block'],
                                                 archive_block=stages['archive_block']),
                'cleanup_cerra': SimpleNamespace(cleanup_block=stages['cleanup_block']),
            }
            spec = importlib.util.spec_from_file_location('pipeline_test_entrypoint',
                                                         Path(__file__).with_name('pipeline.py'))
            with patch.dict(sys.modules, modules), \
                 patch.dict('os.environ', {'SLURM_JOB_ID': '123', 'SLURM_MEM_PER_NODE': '32768'}), \
                 patch('memory_monitor.make_reader', return_value=(lambda: 7 * MIB, 'test')):
                pipeline = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(pipeline)
                pipeline.run_pipeline(7, config)
            for stage in stages.values():
                stage.assert_called_once()
            record = json.loads((root/'logs'/'memory_report.json').read_text())['blocks']['7:2026-04-01:2026-04-30']['attempts']['123']
            self.assertEqual((record['requested_mib'], record['peak_used_mib'], record['status']),
                             (32768, 7, 'completed'))


if __name__ == '__main__':
    unittest.main()
