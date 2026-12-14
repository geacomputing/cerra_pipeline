"""Exercise the Slurm estimator with simulated PostgreSQL history."""

import json
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock

from walltime import estimate_walltime


class WalltimeTests(unittest.TestCase):
    def setUp(self):
        self.config = json.loads((Path(__file__).resolve().parents[1] / 'config.json').read_text())
        self.start = date(2026, 8, 1)
        self.end = date(2026, 8, 7)
        self.conn = Mock()
        self.conn.execute.return_value.fetchall.return_value = []
        self.conn.execute.return_value.fetchone.return_value = None

    def estimate(self, samples=(), *, status='PENDING', end=None, block_id=None):
        self.conn.execute.return_value.fetchall.return_value = samples
        return estimate_walltime(self.conn, self.config, self.start, end or self.end, status,
                                 block_id=block_id)

    def test_minimum_samples(self):
        sample = (self.start, self.end, 3600, 3600, 3600, 900, 60, 600, 3, 3)
        self.assertEqual(self.estimate([sample] * 2)[0], '04:00:00')
        self.assertEqual(self.estimate([sample] * 3)[0], '04:45:00')

    def test_resume_only_counts_remaining_stages(self):
        sample = (self.start, self.end, 18000, 5400, 3600, 900, 0, 600, 3, 3)
        self.assertEqual(self.estimate([sample] * 3, status='MERGED')[0], '01:00:00')

    def test_shorter_block_keeps_cds_request_overhead(self):
        sample = (self.start, self.end, 3600, 600, 600, 600, 600, 600, 3, 3)
        self.assertEqual(self.estimate([sample] * 3, end=self.start)[0], '01:45:00')

    def test_partial_stage_history_is_excluded(self):
        sample = (self.start, self.end, 18000, 5400, None, None, None, None, 1, 2)
        self.assertEqual(self.estimate([sample] * 3)[0], '04:00:00')

    def test_timeout_increases_time_only_if_stage_still_pending(self):
        self.conn.execute.return_value.fetchone.return_value = ('03:00:00', 'MERGING', 'PENDING')
        self.assertEqual(self.estimate(status='INTERPOLATED', block_id=1)[0], '04:30:00')
        self.assertEqual(self.estimate(status='MERGED', block_id=1)[0], '00:45:00')

    def test_fixed_mode_skips_history(self):
        self.config['slurm']['adaptive_time'] = False
        self.assertEqual(self.estimate(), ('04:00:00', 'fixed setting'))
        self.conn.execute.assert_not_called()


if __name__ == '__main__':
    unittest.main()
