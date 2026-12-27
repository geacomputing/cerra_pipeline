"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Private bot confirmation tests. DB cases require an explicit disposable test DSN.

from datetime import date
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import psycopg
import months
from dispatcher import decode, dispatch
from state import Inbox
from test_dispatcher import FakeTelegram, message


class CalendarTests(unittest.TestCase):
    def test_calendar_boundaries(self):
        self.assertEqual(len(months.months(["2024", "2026"])), 36)
        self.assertEqual(months.months(["2024-02"])[0][1], date(2024, 2, 29))
        self.assertEqual(len(months.months(["2025-11", "2026-02"])), 4)
        for args in ([], ["2026-00"], ["2026-13"], ["2026", "2025"], ["2025-2"]):
            with self.assertRaises(months.db.UserError):
                months.months(args)

    def test_confirmation_expiry_owner_and_single_use(self):
        with tempfile.TemporaryDirectory() as work:
            inbox = Inbox(Path(work) / "test.db")
            self.addCleanup(inbox.db.close)
            token = inbox.propose(1, ["test"])
            self.assertIsNone(inbox.consume(2, token))
            self.assertEqual(inbox.consume(1, token), ["test"])
            self.assertIsNone(inbox.consume(1, token))
            with patch("state.time.time", return_value=0):
                token = inbox.propose(1, ["test"])
            self.assertIsNone(inbox.consume(1, token))

    def test_confirm_and_cancel_buttons(self):
        with tempfile.TemporaryDirectory() as work, patch(
            "dispatcher.months.apply", return_value={"text": "OK"}
        ) as apply:
            inbox = Inbox(Path(work) / "test.db")
            self.addCleanup(inbox.db.close)
            for i, decision in enumerate(("cancel", "confirm")):
                api = FakeTelegram([message(i * 2 + 1, text="/add 2026-04")])
                with patch("dispatcher.execute", return_value={"text": "Preview", "proposal": ["add"]}):
                    dispatch(api, inbox, 123, work)
                buttons = next(data for method, data in api.calls if method == "sendMessage")[
                    "reply_markup"
                ]["inline_keyboard"][0]
                data = next(
                    b["callback_data"] for b in buttons if b["callback_data"].startswith(decision)
                )
                callback = {
                    "id": "q",
                    "from": {"id": 123},
                    "data": data,
                    "message": {"chat": {"type": "private", "id": 123}, "message_id": 44},
                }
                update = {"update_id": i * 2 + 2, "callback_query": callback}
                self.assertEqual(decode(update, 456, "CerraBot")[-1], "rejected")
                dispatch(FakeTelegram([update]), inbox, 123, work)
                self.assertEqual(apply.call_count, i)


@unittest.skipUnless(
    os.getenv("CERRA_QUEUE_TEST_DSN"), "Set CERRA_QUEUE_TEST_DSN for isolated PostgreSQL"
)
class QueueTests(unittest.TestCase):
    def setUp(self):
        import uuid

        dsn = os.environ["CERRA_QUEUE_TEST_DSN"]
        schema = "test_queue_" + uuid.uuid4().hex
        admin = psycopg.connect(dsn, autocommit=True)
        self.addCleanup(admin.close)
        admin.execute(f"CREATE SCHEMA {schema}")
        self.addCleanup(admin.execute, f"DROP SCHEMA {schema} CASCADE")
        self.connect = lambda: psycopg.connect(dsn, options=f"-c search_path={schema}")
        with self.connect() as conn:
            for table in ("blocks", "downloads", "outputs", "pipeline_events"):
                conn.execute(f"CREATE TABLE {table} (LIKE public.{table} INCLUDING CONSTRAINTS)")
            conn.execute("ALTER TABLE blocks ALTER id ADD GENERATED ALWAYS AS IDENTITY")
            conn.execute("ALTER TABLE pipeline_events ALTER id ADD GENERATED ALWAYS AS IDENTITY")
            conn.execute(
                "ALTER TABLE blocks ALTER status SET DEFAULT 'PENDING', ALTER attempts SET DEFAULT 0, ALTER checkpoint SET DEFAULT 'PENDING'"
            )
            conn.execute(
                "ALTER TABLE pipeline_events ALTER attempt SET DEFAULT 1, ALTER started_at SET DEFAULT now()"
            )
        for mock in (
            patch("months.db.connect", self.connect),
            patch("months.check_coverage"),
            patch("months.inventory", return_value=[False] * 4),
        ):
            mock.start()
            self.addCleanup(mock.stop)

    def proposal(self, action):
        return months.preview(action, ["2026-04"], {}).get("proposal")

    def test_add_stale_and_remove(self):
        p = self.proposal("add")
        months.apply(p, dict)
        self.assertIsNone(self.proposal("add"))
        with self.assertRaises(months.db.UserError):
            months.apply(p, dict)
        removal = self.proposal("remove")
        with self.connect() as conn:
            conn.execute("UPDATE blocks SET slurm_job_id=42")
        with self.assertRaises(months.db.UserError):
            months.apply(removal, lambda: {"42": "RUNNING"})
        with self.connect() as conn:
            conn.execute("UPDATE blocks SET slurm_job_id=NULL")
        months.apply(self.proposal("remove"), dict)
        self.assertIsNotNone(self.proposal("add"))

    def test_preserve_history_and_reprocess(self):
        months.apply(self.proposal("add"), dict)
        with self.connect() as conn:
            conn.execute("UPDATE blocks SET attempts=3,status='FAILED'")
        months.apply(self.proposal("remove"), dict)
        months.apply(self.proposal("add"), dict)
        with self.connect() as conn:
            conn.execute("UPDATE blocks SET status='COMPLETED'")
            conn.execute(
                "INSERT INTO outputs(id,block_id,file_path,validated,checksum) VALUES(1,1,'original.nc',true,'old')"
            )
        self.assertIsNone(self.proposal("remove"))
        months.apply(self.proposal("reprocess"), dict)
        with self.connect() as conn:
            self.assertEqual(
                conn.execute("SELECT status,attempts FROM blocks").fetchone(), ("PENDING", 3)
            )
            self.assertEqual(conn.execute("SELECT checksum FROM outputs").fetchone(), ("old",))
            self.assertEqual(conn.execute("SELECT count(*) FROM pipeline_events").fetchone()[0], 4)
