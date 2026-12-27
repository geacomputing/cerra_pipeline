"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

from datetime import date
from unittest import TestCase
from unittest.mock import patch

from commands import execute
from dispatcher import deliver
from test_dispatcher import FakeTelegram


class OverviewTests(TestCase):
    def setUp(self):
        self.row = dict(id=13, start_date=date(2026, 8, 1), end_date=date(2026, 8, 31),
                        status="DOWNLOADING_ANALYSIS", hold_reason=None, eligible_at=None,
                        slurm_job_id=42, submissions=3, cds_failures=2, step=None,
                        open_step_seconds=60, stage_seconds=100, failed_stage_seconds=20)
        snapshot = patch("commands.db.snapshot", return_value=([self.row], {"files": 0, "bytes": 0}, []))
        snapshot.start()
        self.addCleanup(snapshot.stop)

    @patch("commands.queue_states", return_value={"42": "RUNNING"})
    def test_live_status_and_refresh(self, queue):
        result = execute("status", [])
        self.assertIn("Processing time  ·  3 min", result["text"])
        self.assertIn("In progress   1 min", result["text"])
        api = FakeTelegram([])
        deliver(api, dict(chat_id=1, command="status", callback_id="x", message_id=2), result, None)
        method, payload = api.calls[0]
        self.assertEqual(method, "editMessageText")
        self.assertEqual(payload["parse_mode"], "HTML")
        self.assertIn("refresh:status", str(payload["reply_markup"]))

    @patch("commands.queue_states", return_value={})
    def test_stale_step_excluded(self, queue):
        result = execute("dashboard", [])
        self.assertIn("Processing time  ·  2 min", result["text"])
        self.assertNotIn("In progress", result["text"])

    @patch("commands.queue_states", return_value={"42": "RUNNING", "43": "RUNNING"})
    def test_running_jobs_have_separate_transfer_cards(self, queue):
        import time
        now = time.time()
        other = dict(self.row, id=14, slurm_job_id=43)
        parts = {str(i): dict(block=str(i), name="analysis_20260801_20260831",
                              bytes=n, total=100, modified=now)
                 for i, n in [(13, 25), (14, 75)]}
        previous = {key: dict(item, bytes=0) for key, item in parts.items()}
        history = [dict(time=now-60, parts=previous), dict(time=now, parts=parts)]
        with patch("commands.db.snapshot", return_value=([self.row, other], {"files": 0, "bytes": 0}, [])), \
                patch("monitors.growth.history", return_value=history):
            _, first, second = execute("status", [])["text"].split("━━━━━━━━━━━━━━━━━━")
            self.assertIn("25.0%", first)
            self.assertNotIn("75.0%", first)
            self.assertIn("75.0%", second)
            self.assertIn("ETA 3 min", first)
            self.assertIn("ETA 20 s", second)
