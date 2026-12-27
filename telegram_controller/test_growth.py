"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
import os
import time

import growth
from commands import COMMANDS, MENU, execute


class MonitoringTests(TestCase):
    def test_menu(self):
        names = [name for _, group in MENU for name in group.split()]
        self.assertCountEqual(names, list(COMMANDS))

    def test_file_lifecycle(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root / "grib/block_000003"
            folder.mkdir(parents=True)
            partial = folder / "analysis_20250101.grib.part"
            partial.write_bytes(b"a")
            Path(str(partial) + ".json").write_text('{"size":100}')
            history = root / "growth.json"
            paths = dict(root=tmp, grib="grib", temporary="grib/tmp", output="out")
            with patch.object(growth, "HISTORY", history), patch.object(
                    growth.db, "configuration", return_value={"paths": paths}):
                self.assertIn("Waiting", execute("growth", [])["text"])
                growth.sample()
                self.assertIn("next sample", execute("growth", [])["text"])
                partial.write_bytes(b"a" * 50)
                (root / "out").mkdir()
                archive = root / "out/cerra_20250101.nc"
                archive.write_bytes(b"b" * 10)
                os.utime(history, (0, 0))
                with patch("growth.time.time", return_value=time.time() + 60):
                    growth.sample()
                row = growth.history()[-1]
                self.assertEqual((row["download"], row["written"]), (49, 59))
                self.assertIn("50.0%", execute("transfers", [])["text"])
                partial.rename(partial.with_suffix(""))
                archive.unlink()
                os.utime(history, (0, 0))
                with patch("growth.time.time", return_value=time.time() + 120):
                    growth.sample()
                row = growth.history()[-1]
                self.assertEqual((row["total"], row["written"]), (50, 0))
                self.assertIn("No partial", execute("transfers", [])["text"])

    def test_output_counts_only_expected_nonempty_archives(self):
        from datetime import date
        from monitors import output_progress
        blocks = [dict(start_date=date(2026, m, 1), end_date=date(2026, m, 2)) for m in (1, 2)]
        with TemporaryDirectory() as tmp, patch("monitors.db.output_path", return_value=Path(tmp)):
            for name in ("cerra_20260101_20260102.nc", "cerra_20260201_20260202.part.nc",
                         "cerra_20260301_20260302.nc"):
                (Path(tmp) / name).write_bytes(b"abc")
            (Path(tmp) / "cerra_20260201_20260202.nc").touch()
            text = output_progress(blocks)
            self.assertIn("50.0%", text)
            self.assertIn("1/2 archives  ·  3 B", text)

    def test_bars(self):
        rows = [dict(id=i, product_type="analysis_20260101_20260131", block_id=i, status=status,
                     file_size=20) for i, status in enumerate(("DOWNLOADING", "RETRY", "COMPLETED"), 1)]
        part = dict(name=rows[0]["product_type"], block="1", bytes=5, total=20)
        with patch("growth.snapshot", return_value={"key": part}), patch(
                "monitors.db.download_page", return_value=(rows, 2, 3)):
            result = execute("bars", ["2"])
            self.assertIn("25.0%", result["text"])
            self.assertIn("Size unknown", result["text"])
            self.assertIn("100.0%", result["text"])
            self.assertEqual(result["page"], 2)

    @patch("monitors.time.time", return_value=600)
    def test_timeline_window_and_pauses(self, now):
        rows = [dict(time=t, download=rate*60_000) for t, rate in
                [(240, 0), (300, 999), (360, 10), (420, 20), (480, 0), (540, 10), (600, 10)]]
        with patch("growth.history", return_value=rows):
            text = execute("timeline", [])["text"]
        self.assertNotIn("999", text)
        self.assertIn("··········     0.0", text)
        self.assertIn("Average  10.0 kB/s", text)
        self.assertIn("Peak  20.0 kB/s", text)

    @patch("monitors.time.time", return_value=600)
    def test_timeline_missing_samples(self, now):
        rows = [dict(time=300), dict(time=540, download=999999), dict(time=600, download=0)]
        with patch("growth.history", return_value=rows):
            text = execute("timeline", [])["text"]
            self.assertIn("Sample gap", text)
            self.assertIn("Recorded 1 min", text)
            self.assertIn("Peak  0.0 kB/s", text)
            now.return_value = 901
            self.assertIn("Stale", execute("timeline", [])["text"])
