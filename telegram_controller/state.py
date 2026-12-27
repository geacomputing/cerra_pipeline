"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Private SQLite inbox. Each update is committed before its offset can be used.

from datetime import datetime, timedelta, timezone
import json
import sqlite3
import secrets
import time


def now():
    return datetime.now(timezone.utc).isoformat()


class Inbox:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS updates (
                update_id INTEGER PRIMARY KEY,
                user_id INTEGER,
                command TEXT,
                arguments TEXT NOT NULL,
                chat_id INTEGER,
                callback_id TEXT,
                message_id INTEGER,
                received_at TEXT NOT NULL,
                executed_at TEXT,
                execution_status TEXT NOT NULL,
                response_status TEXT NOT NULL DEFAULT 'pending',
                error TEXT
            );
            CREATE TABLE IF NOT EXISTS confirmations (
                token TEXT PRIMARY KEY, user_id INTEGER NOT NULL,
                expires INTEGER NOT NULL, proposal TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        """)

    def propose(self, user, proposal):
        token = secrets.token_hex(12)
        with self.db:
            self.db.execute("DELETE FROM confirmations WHERE expires<=?", (time.time(),))
            self.db.execute("INSERT INTO confirmations VALUES (?,?,?,?)",
                            (token, user, time.time()+300, json.dumps(proposal)))
        return token

    def consume(self, user, token):
        with self.db:
            row = self.db.execute("""DELETE FROM confirmations WHERE token=? AND user_id=?
                                   AND expires>? RETURNING proposal""",
                                  (token, user, time.time())).fetchone()
        return json.loads(row[0]) if row else None

    def bind(self, bot_id):
        previous = self.get("bot_id")
        if previous is not None and previous != bot_id:
            raise ValueError("This inbox belongs to another bot.")
        self.set("bot_id", bot_id)

    def get(self, key):
        row = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row[0] if row else None

    def set(self, key, value):
        self.db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (key, value))
        self.db.commit()

    def offset(self):
        received = self.get("last_received")
        if not received or datetime.fromisoformat(received) < datetime.now(timezone.utc) - timedelta(days=6):
            # Telegram may pick a new random update ID after a week without updates.
            return None
        return int(self.get("offset"))

    def ingest(self, updates, decode, previous_offset):
        if not updates:
            return
        with self.db:
            for update in updates:
                user, command, args, chat, callback, message, status = decode(update)
                self.db.execute("""
                    INSERT OR IGNORE INTO updates
                    (update_id,user_id,command,arguments,chat_id,callback_id,message_id,received_at,
                     execution_status,response_status)
                    VALUES (?,?,?,?,?,?,?,?,?,?)
                """, (update["update_id"], user, command, json.dumps(args), chat, callback, message,
                      now(), status, "pending" if status == "pending" else "skipped"))
            offset = max(update["update_id"] for update in updates) + 1
            self.db.executemany("INSERT OR REPLACE INTO settings VALUES (?,?)",
                                (("offset", str(max(offset, previous_offset or 0))), ("last_received", now())))

    def recover(self):
        with self.db:
            self.db.execute("""
                UPDATE updates SET execution_status='interrupted', error='Execution interrupted'
                WHERE execution_status='running'
            """)
            self.db.execute("""
                UPDATE updates SET response_status='uncertain', error='Response delivery uncertain'
                WHERE response_status='sending'
            """)

    def pending(self):
        return self.db.execute("""
            SELECT * FROM updates WHERE response_status='pending'
                AND execution_status IN ('pending','interrupted')
            ORDER BY received_at, update_id LIMIT 10
        """).fetchall()

    def start(self, update_id):
        with self.db:
            self.db.execute("""
                UPDATE updates SET execution_status='running', executed_at=? WHERE update_id=?
            """, (now(), update_id))

    def sending(self, update_id, execution_status, error):
        with self.db:
            self.db.execute("""
                UPDATE updates SET execution_status=?, response_status='sending', error=? WHERE update_id=?
            """, (execution_status, error, update_id))

    def delivered(self, update_id, status, error=None):
        with self.db:
            self.db.execute("""
                UPDATE updates SET response_status=?, error=COALESCE(?,error) WHERE update_id=?
            """, (status, error, update_id))
