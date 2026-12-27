"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

from contextlib import closing
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from dispatcher import decode, dispatch, keyboard, process_lock
from commands import execute
from state import Inbox


def message(update_id, user=123, chat_type="private", chat_id=123, text="/ping"):
    return {"update_id": update_id, "message": {
        "from": {"id": user}, "chat": {"type": chat_type, "id": chat_id}, "text": text,
    }}


class FakeTelegram:
    def __init__(self, updates):
        self.updates = updates
        self.calls = []

    def call(self, method, data=None, **kwargs):
        self.calls.append((method, data))
        return {"getWebhookInfo": {}, "getMe": {"username": "CerraBot"},
                "getUpdates": self.updates}.get(method, True)


class DispatcherTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.inbox = Inbox(self.directory / "inbox.sqlite3")
        self.addCleanup(self.inbox.db.close)

    def decode(self, update):
        return decode(update, 123, "CerraBot")

    def test_authorizes_only_configured_user_and_private_chat(self):
        self.assertEqual(self.decode(message(1, text="/PING@cerrabot"))[-1], "pending")
        self.assertEqual(self.decode(message(1, user=456))[-1], "rejected")
        self.assertEqual(self.decode(message(1, chat_type="group"))[-1], "rejected")
        self.assertEqual(self.decode(message(1, chat_id=456))[-1], "rejected")
        self.assertEqual(self.decode(message(1, text="/ping@AnotherBot"))[-1], "ignored")

    def test_callback_authorization_and_refresh(self):
        callback = {"id": "test", "from": {"id": 123}, "data": "refresh:progress",
                    "message": {"chat": {"type": "private", "id": 123}, "message_id": 99}}
        parsed = self.decode({"update_id": 4, "callback_query": callback})
        self.assertEqual(parsed, (123, "progress", [], 123, "test", 99, "pending"))
        self.assertIn({"text": "Refresh", "callback_data": "refresh:progress"},
                      sum(keyboard("progress")["inline_keyboard"], []))
        callback["from"]["id"] = 456
        self.assertEqual(self.decode({"update_id": 5, "callback_query": callback})[-1], "rejected")

    def test_duplicate_updates_acknowledged_only_after_commit(self):
        api = FakeTelegram([message(10), message(10), message(11, user=456)])
        with patch("dispatcher.execute", return_value={"text": "Pong"}) as execute:
            dispatch(api, self.inbox, 123, self.directory)
            with closing(Inbox(self.directory / "inbox.sqlite3").db) as reader:
                self.assertEqual(reader.execute("SELECT COUNT(*) FROM updates").fetchone()[0], 2)
            dispatch(api, self.inbox, 123, self.directory)
            execute.assert_called_once()
        pulls = [args for method, args in api.calls if method == "getUpdates"]
        self.assertNotIn("offset", pulls[0])
        self.assertEqual(pulls[1]["offset"], 12)
        self.assertEqual(sum(method == "sendMessage" for method, _ in api.calls), 1)
        self.assertEqual(sum(method == "setMyCommands" for method, _ in api.calls), 1)

    def test_interruption_reports_execution_but_does_not_repeat_uncertain_send(self):
        self.inbox.ingest([message(10), message(11)], self.decode, None)
        self.inbox.start(10)
        self.inbox.start(11)
        self.inbox.sending(11, "completed", None)
        api = FakeTelegram([])
        with patch("dispatcher.execute") as execute:
            dispatch(api, self.inbox, 123, self.directory)
            execute.assert_not_called()
        rows = self.inbox.db.execute("""
            SELECT execution_status, response_status FROM updates ORDER BY update_id
        """).fetchall()
        self.assertEqual([tuple(row) for row in rows], [("interrupted", "sent"), ("completed", "uncertain")])
        self.assertEqual(sum(method == "sendMessage" for method, _ in api.calls), 1)

    def test_download_navigation(self):
        buttons = sum(keyboard("bars", 2, 3)["inline_keyboard"], [])
        for page in ("1", "2", "3"):
            data = "bars:" + page
            self.assertIn(data, [b["callback_data"] for b in buttons])
            callback = {"id": "test", "from": {"id": 123}, "data": data,
                        "message": {"chat": {"type": "private", "id": 123}, "message_id": 99}}
            self.assertEqual(self.decode({"callback_query": callback})[1:3], ("bars", [page]))

    def test_overlap_lock(self):
        with process_lock(self.directory) as first:
            self.assertTrue(first)
            with process_lock(self.directory) as second:
                self.assertFalse(second)


class DispatchTimerCommandTests(unittest.TestCase):
    def test_status_distinguishes_paused_timer_and_idle_service(self):
        with patch("commands.subprocess.run", side_effect=[
            Mock(stdout="ActiveState=inactive\nUnitFileState=enabled\nNextElapseUSecRealtime=\n"),
            Mock(stdout="ActiveState=inactive\nResult=success\nExecMainExitTimestamp=18:47 EET\n"),
        ]) as run:
            response = execute("dispatch_status", [])["text"]
        self.assertIn("Paused (enabled)", response)
        self.assertIn("Dispatcher service: Idle", response)
        self.assertIn("Last check finished: 18:47 EET (success)", response)
        self.assertNotIn("Next scheduled check", response)
        self.assertEqual([call.args[0][:4] for call in run.call_args_list], [
            ["systemctl", "--user", "show", "cerra-dispatch.timer"],
            ["systemctl", "--user", "show", "cerra-dispatch.service"],
        ])

    def test_commands_only_change_the_cerra_dispatch_timer(self):
        for action, state in (("start", "active"), ("stop", "inactive")):
            with self.subTest(action=action), patch(
                "commands.subprocess.run", side_effect=[Mock(), Mock(stdout=f"{state}\n")]
            ) as run:
                self.assertIn("CERRA dispatcher timer", execute(f"dispatch_{action}", [])["text"])
                self.assertEqual([call.args[0] for call in run.call_args_list], [
                    ["systemctl", "--user", action, "cerra-dispatch.timer"],
                    ["systemctl", "--user", "show", "--property=ActiveState", "--value", "cerra-dispatch.timer"],
                ])


if __name__ == "__main__":
    unittest.main()
