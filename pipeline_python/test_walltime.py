"""Exercise the Slurm wall-time estimator with simulated PostgreSQL history.

Marco Miani - The Cyprus Institute - 2026
"""

import json
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock

from walltime import estimate_walltime


class WalltimeTests(unittest.TestCase):
    """Check cold starts, learned estimates, and fixed-time overrides."""

    def setUp(self):
        # Use the project request settings with explicit wall-time test defaults.
        config_path = Path(__file__).resolve().parents[1] / 'config.json'
        self.config = json.loads(config_path.read_text())
        self.config['slurm'].update(time='03:00:00', adaptive_time=True)
        self.start = date(2026, 8, 1)
        self.end = date(2026, 8, 7)
        self.connection = Mock()

    def estimate(self, samples, *, end=None, status='PENDING'):
        """Supply completed-block rows without opening a database connection."""
        self.connection.execute.return_value.fetchall.return_value = samples
        return estimate_walltime(
            self.connection, self.config, self.start, end or self.end, status
        )

    def test_no_history_uses_three_hours(self):
        self.assertEqual(self.estimate([]), ('03:00:00', 'no comparable completed blocks'))

    def test_elapsed_time_without_stage_history(self):
        # Older blocks may have elapsed time without individual stage timings.
        sample = (self.start, self.end, 3600, None)
        self.assertEqual(self.estimate([sample])[0], '01:45:00')

    def test_shorter_block_keeps_the_cds_request_overhead(self):
        # The target makes the same requests, but processes only one day of data.
        sample = (self.start, self.end, 3600, 1800)
        self.assertEqual(self.estimate([sample], end=self.start)[0], '01:00:00')

    def test_slowest_comparable_run_drives_the_limit(self):
        # Include a faster sample to check that the estimate uses the larger duration.
        samples = [(self.start, self.end, seconds, None) for seconds in (10800, 3600)]
        self.assertEqual(self.estimate(samples)[0], '04:15:00')

    def test_resume_uses_configured_limit(self):
        self.assertEqual(self.estimate([], status='MERGED')[0], '03:00:00')
        self.connection.execute.assert_not_called()

    def test_fixed_mode_skips_history(self):
        self.config['slurm']['adaptive_time'] = False
        self.assertEqual(self.estimate([]), ('03:00:00', 'fixed setting'))
        self.connection.execute.assert_not_called()


if __name__ == '__main__':
    unittest.main()
