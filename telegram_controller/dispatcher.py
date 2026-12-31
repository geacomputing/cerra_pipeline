"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# One Telegram inbox pass. Run periodically on the CERRA front node.

import argparse
from contextlib import closing, contextmanager
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import time

from cerra_db import completed_file, UPLOAD_LIMIT
from commands import COMMANDS, MENU, queue_states
import months
from cerra_db import UserError
from psycopg import Error as DatabaseError
import growth
from state import Inbox
from telegram_api import Telegram, TelegramError


HERE = Path(__file__).resolve().parent
LOG = logging.getLogger("cerra.telegram")
VIEWS = {
    "queue": "📅 Queue",
    "dispatch_status": "⏯ Scheduler", "help": "Help",
    "timeline": "📊 Timeline",
    "cerra": "📊 Overview", "status": "🔎 Live details", "downloads": "📥 Recent", "progress": "📈 Progress", "errors": "⚠️ Errors",
    "bars": "📊 Downloads", "growth": "📈 Growth", "transfers": "📥 Transfer speed", "stages": "⏱ Stages",
    "jobs": "⚙️ Slurm jobs", "footprint": "💾 Storage", "report": "📄 PDF report",
}
COMMAND_PATTERN = re.compile(r"/([a-zA-Z0-9_]{1,32})(?:@([A-Za-z0-9_]{1,32}))?\Z")


def credentials(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, encoding="utf-8") as file:
        metadata = os.fstat(file.fileno())
        if (not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.getuid()
                or metadata.st_mode & 0o077 or metadata.st_size > 8192):
            raise ValueError(".env must be a private regular file owned by the dispatcher user.")
        values = {}
        for raw in file:
            line = raw.strip()
            if line and not line.startswith("#"):
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip().strip("'\"")
    token = values.get("TELEGRAM_BOT_TOKEN", "")
    user = values.get("TELEGRAM_USER_ID", "")
    if not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token) or not re.fullmatch(r"[1-9][0-9]{0,15}", user):
        raise ValueError("Set TELEGRAM_BOT_TOKEN and TELEGRAM_USER_ID in .env.")
    return token, int(user)


def decode(update, authorized_user, bot_username):
    callback = update.get("callback_query")
    message = callback.get("message", {}) if callback else update.get("message", {})
    sender = (callback or message).get("from", {})
    chat = message.get("chat", {})
    user_id = sender.get("id")
    if (user_id != authorized_user or sender.get("is_bot") or chat.get("type") != "private"
            or chat.get("id") != authorized_user):
        return user_id, None, [], None, None, None, "rejected"

    if callback:
        data = callback.get("data", "")
        namespace, _, view = data.partition(":")
        if namespace in {"confirm", "cancel"} and re.fullmatch(r"[a-f0-9]{24}", view):
            return user_id, "_decision", [namespace, view], chat["id"], callback["id"], message["message_id"], "pending"
        if namespace == "bars" and re.fullmatch(r"[1-9][0-9]{0,8}", view):
            return user_id, "bars", [view], chat["id"], callback["id"], message["message_id"], "pending"
        if namespace in {"cerra", "refresh"} and view in VIEWS and (namespace != "refresh" or view != "report"):
            return user_id, view, [], chat["id"], callback["id"], message["message_id"], "pending"
    else:
        text = message.get("text", "").strip()
        if text.startswith("/"):
            first, *args = text.split()
            match = COMMAND_PATTERN.fullmatch(first)
            if match and (not match[2] or match[2].casefold() == bot_username.casefold()):
                # Bound local storage and worker arguments for malformed requests.
                if len(args) > 8:
                    args = args[:8]
                args = [arg if len(arg) <= 128 else "<argument too long>" for arg in args]
                return user_id, match[1].lower(), args, chat["id"], None, None, "pending"
    return user_id, None, [], None, None, None, "ignored"


def keyboard(view, page=1, pages=1):
    if view == "cerra":
        groups = [("queue", "status", "transfers"), ("progress", "errors"), ("dispatch_status", "help")]
    elif view in {"timeline", "bars", "growth", "transfers", "downloads", "footprint"}:
        groups = [("transfers", "timeline"), ("growth", "footprint"), ("bars", "downloads")]
    else:
        groups = [("status", "stages", "timeline"), ("jobs", "errors"), ("progress", "report")]
    rows = [[{"text": VIEWS[name], "callback_data": f"cerra:{name}"}
             for name in group if name != view] for group in groups]
    if view == "bars" and pages > 1:
        rows.insert(0, [{"text": title, "callback_data": f"bars:{number}"}
                        for title, number in (("‹ Previous", page-1), ("Next ›", page+1))
                        if 1 <= number <= pages])
    refresh = f"bars:{page}" if view == "bars" else f"refresh:{view}"
    footer = [{"text": "Refresh", "callback_data": refresh}]
    if view != "cerra":
        footer.insert(0, {"text": VIEWS["cerra"], "callback_data": "cerra:cerra"})
    return {"inline_keyboard": rows + [footer]}


def text_chunks(text):
    # Surrogate-pair characters still fit within Telegram's message allowance.
    while len(text) > 1800:
        cut = text.rfind("\n", 0, 1800)
        if cut <= 0:
            cut = 1800
        yield text[:cut]
        text = text[cut:].lstrip("\n")
    if text:
        yield text


def execute(row, workspace):
    name = row["command"]
    spec = COMMANDS.get(name)
    if spec is None:
        return {"text": "Unknown command. Use /help.", "failed": True}
    if spec["executor"] != "local":
        return {"text": "This executor is unavailable.", "failed": True}
    arguments = json.loads(row["arguments"])
    env = {key: value for key, value in os.environ.items() if not key.startswith("TELEGRAM_")}
    result = subprocess.run(
        [sys.executable, str(HERE / "commands.py"), name, *arguments],
        cwd=workspace, env=env, capture_output=True, text=True, timeout=spec["timeout"], check=True,
    )
    return json.loads(result.stdout)


def deliver(api, row, result, workspace):
    chat_id = row["chat_id"]
    document = result.get("document")
    if document:
        filename = result["name"]
        if document == "archive":
            with completed_file(filename) as stream:
                content = stream.read(UPLOAD_LIMIT + 1)
        elif (document, filename) in {("report", "cerra-report.pdf"), ("ram", "memory_report.json")}:
            with (workspace / filename).open("rb") as stream:
                content = stream.read(UPLOAD_LIMIT + 1)
        else:
            raise ValueError("Invalid attachment")
        if len(content) > UPLOAD_LIMIT:
            raise ValueError("Attachment too large")
        api.call("sendDocument", {"chat_id": chat_id}, attachment=(filename, content))
        return
    callback = row["callback_id"] and row["command"] != "report"
    for index, chunk in enumerate(text_chunks(result["text"])):
        payload = {"chat_id": chat_id, "text": chunk}
        if result.get("html"):
            payload["parse_mode"] = "HTML"
        if index == 0 and result.get("token"):
            token = result["token"]
            payload["reply_markup"] = {"inline_keyboard": [[
                {"text": "Confirm", "callback_data": "confirm:"+token},
                {"text": "Cancel", "callback_data": "cancel:"+token},
            ]]}
        elif index == 0 and (callback or result.get("dashboard")):
            view = row["command"] if row["command"] in VIEWS else "cerra"
            payload["reply_markup"] = keyboard(view, result.get("page", 1), result.get("pages", 1))
        if callback and index == 0:
            try:
                api.call("editMessageText", dict(payload, message_id=row["message_id"]))
            except TelegramError as exc:
                if not exc.unchanged:
                    raise
        else:
            api.call("sendMessage", payload)


def process(api, inbox, row, directory):
    update_id = row["update_id"]
    if row["callback_id"]:
        try:
            api.call("answerCallbackQuery", {"callback_query_id": row["callback_id"]})
        except TelegramError:
            LOG.info("Callback acknowledgment unavailable for update %s", update_id)
    with tempfile.TemporaryDirectory(dir=directory, prefix="run-") as work:
        workspace = Path(work)
        error = None
        if row["execution_status"] == "interrupted":
            execution_status = "interrupted"
            error = "Execution interrupted"
            result = {"text": "The previous command was interrupted. Send the command again to retry."}
        else:
            inbox.start(update_id)
            try:
                if row["callback_id"] and row["command"] == "_decision":
                    decision, token = json.loads(row["arguments"])
                    proposal = inbox.consume(row["user_id"], token)
                    if proposal is None:
                        raise UserError("Confirmation expired or already used. Request a fresh preview.")
                    result = (months.apply(proposal, queue_states) if decision == "confirm"
                              else {"text": "Cancelled. No changes made."})
                else:
                    result = execute(row, workspace)
                    if "proposal" in result:
                        result["token"] = inbox.propose(row["user_id"], result.pop("proposal"))
                execution_status = "failed" if result.get("failed") else "completed"
                if result.get("failed"):
                    error = "Command rejected"
            except UserError as exc:
                result = {"text": str(exc)}
                execution_status, error = "failed", "Request rejected"
            except (subprocess.SubprocessError, OSError, ValueError, DatabaseError) as exc:
                error = type(exc).__name__
                execution_status = "failed"
                result = {"text": "The local command timed out or failed."}
        inbox.sending(update_id, execution_status, error)
        try:
            deliver(api, row, result, workspace)
        except (TelegramError, OSError, ValueError) as exc:
            status = "uncertain" if isinstance(exc, TelegramError) and exc.code is None else "failed"
            error = str(exc) if isinstance(exc, TelegramError) else type(exc).__name__
            inbox.delivered(update_id, status, error)
            LOG.warning("Response %s for update %s (%s)", status, update_id, type(exc).__name__)
        else:
            inbox.delivered(update_id, "sent")
            LOG.info("Update %s: %s", update_id, execution_status)


def register(api, inbox, force):
    commands = [{"command": name, "description": COMMANDS[name]["description"]}
                for _, group in MENU for name in group.split()]
    fingerprint = hashlib.sha256(json.dumps(commands).encode()).hexdigest()
    if force or fingerprint != inbox.get("menu") or not inbox.get("username"):
        if api.call("getWebhookInfo").get("url"):
            raise ValueError("This bot already has an active webhook.")
        inbox.set("username", api.call("getMe")["username"])
        api.call("setMyCommands", {"commands": commands, "scope": {"type": "all_private_chats"}})
        inbox.set("menu", fingerprint)


def dispatch(api, inbox, user_id, directory, force_menu=False):
    started = time.monotonic()
    inbox.recover()
    register(api, inbox, force_menu)
    offset = inbox.offset()
    query = {"timeout": 1, "limit": 50, "allowed_updates": ["message", "callback_query"]}
    if offset is not None:
        query["offset"] = offset
    updates = api.call("getUpdates", query)
    inbox.ingest(updates, lambda update: decode(update, user_id, inbox.get("username")), offset)
    for row in inbox.pending():
        if time.monotonic() - started > 35:
            break
        if row["user_id"] != user_id or row["chat_id"] != user_id:
            inbox.delivered(row["update_id"], "skipped", "Authorization changed")
            continue
        process(api, inbox, row, directory)


@contextmanager
def process_lock(directory):
    with (directory / "dispatcher.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--register-commands", action="store_true", help="Refresh the Telegram command menu during this pass")
    args = parser.parse_args()
    os.umask(0o077)
    directory = HERE / "state"
    try:
        token, user = credentials(HERE / ".env")
        directory.mkdir(mode=0o700, exist_ok=True)
        mode = directory.lstat()
        if not stat.S_ISDIR(mode.st_mode) or mode.st_uid != os.getuid() or mode.st_mode & 0o077:
            raise ValueError("state/ must be a private directory owned by the dispatcher user.")
        with process_lock(directory) as acquired:
            if not acquired:
                return 0
            handler = logging.FileHandler(directory / "dispatcher.log", mode="a")
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
            LOG.addHandler(handler)
            LOG.setLevel(logging.INFO)
            try:
                growth.sample()
            except Exception:
                LOG.exception("Storage sampling failed")
            inbox = Inbox(directory / "inbox.sqlite3")
            with closing(inbox.db):
                inbox.bind(token.partition(":")[0])
                dispatch(Telegram(token), inbox, user, directory, args.register_commands)
        return 0
    except TelegramError as exc:
        hint = " (check for another poller or webhook)" if exc.code == 409 else ""
        LOG.error("Telegram dispatcher failed with API status %s%s", exc.code or "network", hint)
    except (OSError, ValueError) as exc:
        LOG.error("Dispatcher setup or state failed (%s). Check .env permissions and bot ownership.",
                  type(exc).__name__)
    except Exception as exc:
        LOG.error("Dispatcher failed (%s)", type(exc).__name__)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
