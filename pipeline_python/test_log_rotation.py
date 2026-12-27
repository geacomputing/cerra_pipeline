"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

import gzip
from pathlib import Path
import tempfile
import unittest
from prune_dispatch_log import rotate, MAX_BYTES, MAX_AGE


class RotationTest(unittest.TestCase):
    def test_thresholds_and_open_writers(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root/'logs').mkdir()
            (root/'telegram_controller/state').mkdir(parents=True)
            small = root/'telegram_controller/state/dispatcher.log'
            small.write_bytes(b'old')
            now = small.stat().st_mtime
            large = root/'logs/cerra_42.out'
            with large.open('ab', buffering=0) as writer:
                writer.write(b'x' * (MAX_BYTES-1))
                rotate(root, now)
                self.assertEqual(large.stat().st_size, MAX_BYTES-1)
                writer.write(b'y')
                rotate(root, now+1)
                self.assertEqual(gzip.open(str(large)+'.1.gz').read(), b'x'*(MAX_BYTES-1)+b'y')
                writer.write(b'new')
                rotate(root, now+MAX_AGE-1)
                self.assertEqual(small.read_bytes(), b'old')
                rotate(root, now+MAX_AGE)
                self.assertEqual(small.stat().st_size, 0)
                self.assertEqual(large.read_bytes(), b'new')
