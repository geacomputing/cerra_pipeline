"""Verify memory reporting without sending Telegram messages."""
from contextlib import chdir
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import commands
from dispatcher import deliver


class MemoryCommands(unittest.TestCase):
    @patch("commands.subprocess.run")
    def test_gpu_steps_and_virtual_memory(self, run):
        run.return_value.stdout = (
            "10|cerra_pipeline|COMPLETED|\n10.batch|batch|COMPLETED|vmem=500M,gres/gpumem=125M\n"
            "11|cerra_pipeline|RUNNING|\n11.batch|batch|RUNNING|vmem=3G\n"
        )
        data = json.loads(commands.execute("vram", [])["text"])
        self.assertEqual(data["jobs"][0]["peak_gpu_memory_by_step"], {})
        self.assertEqual(data["jobs"][1]["peak_gpu_memory_by_step"], {"10.batch": "125M"})

    @patch("commands.subprocess.run")
    def test_no_jobs_and_accounting_failure(self, run):
        run.return_value.stdout = ""
        self.assertIn("No recent", json.loads(commands.vram())["note"])
        run.side_effect = OSError()
        with self.assertRaises(commands.db.UserError):
            commands.vram()

    def test_report_snapshot_and_delivery(self):
        with tempfile.TemporaryDirectory() as folder, chdir(folder):
            root = Path(folder)
            logs = root / "logs"
            logs.mkdir()
            source = logs / commands.REPORT_NAME
            with patch.object(commands.db, "configuration", return_value={"paths": {"root": folder, "logs": "logs"}}):
                self.assertIn("No RAM report", commands.ram())
                source.write_text("invalid")
                with self.assertRaises(commands.db.UserError):
                    commands.ram()
                original = b'{"schema_version":2,"blocks":{}}'
                source.write_bytes(original)
                result = commands.execute("ram", [])
                source.write_bytes(b"changed")
                api = Mock()
                deliver(api, {"chat_id": 123}, result, root)
                api.call.assert_called_once_with("sendDocument", {"chat_id": 123},
                                                 attachment=("memory_report.json", original))
                with self.assertRaises(ValueError):
                    deliver(api, {"chat_id": 123}, dict(result, name="../other.json"), root)
