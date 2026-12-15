"""Durable input and response outbox, independent of paid generation retries."""
import json
import sqlite3
import time
from pathlib import Path
from protocol import make_request


RESEND = "Это сообщение пришло до уведомления об обработке данных. Если согласны, отправьте его ещё раз."


class QueueFull(Exception):
    pass


class Store:
    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
            INSERT OR IGNORE INTO meta VALUES ('offset',0);
            CREATE TABLE IF NOT EXISTS welcome_boundary (
              user_id TEXT PRIMARY KEY, message_id INTEGER NOT NULL, created REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS inbox (
              id INTEGER PRIMARY KEY, user_id TEXT, payload TEXT, reply TEXT,
              chunk INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'pending',
              next_at REAL NOT NULL DEFAULT 0, created REAL NOT NULL
            );
        """)

    def close(self):
        self.db.close()

    def offset(self):
        return self.db.execute("SELECT value FROM meta WHERE key='offset'").fetchone()[0]

    def enqueue(self, update):
        i = update.get("update_id")
        if not isinstance(i, int) or isinstance(i, bool) or i <= 0:
            return
        with self.db:
            if i < self.offset():
                return
            request = make_request(update)
            if request:
                user = request["telegramUserId"]
                if request["action"] == "delete":
                    self.db.execute("DELETE FROM welcome_boundary WHERE user_id=?", (user,))
                if "text" in request:
                    boundary = self.db.execute("SELECT message_id FROM welcome_boundary WHERE user_id=?", (user,)).fetchone()
                    message_id = update["message"].get("message_id")
                    if boundary and (type(message_id) is not int or message_id <= boundary[0]):
                        del request["text"]
                        request["_local"] = RESEND
                if request["action"] in ("delete", "new"):
                    self.delete_user_data(user)
                if self.db.execute("SELECT count(*) FROM inbox WHERE state='pending'").fetchone()[0] >= 1000:
                    raise QueueFull()
                self.db.execute(
                    "INSERT OR IGNORE INTO inbox(id,user_id,payload,created) VALUES (?,?,?,?)",
                    (i, user, json.dumps(request, ensure_ascii=False), time.time()),
                )
            self.db.execute("UPDATE meta SET value=? WHERE key='offset'", (i + 1,))
            # Old dedupe rows no longer need payload: the durable offset rejects them.
            self.db.execute("DELETE FROM inbox WHERE state!='pending' AND id < ?", (max(0, i - 10000),))

    def pending(self, now=None):
        stamp = time.time() if now is None else now
        # Return only each user's first row; backoff blocks later actions for that user.
        rows = self.db.execute("""
            SELECT * FROM inbox WHERE state='pending' AND next_at<=?
            AND id IN (SELECT min(id) FROM inbox WHERE state='pending' GROUP BY user_id)
            ORDER BY id LIMIT 100
        """, (stamp,)).fetchall()
        return [
            {"id": str(row["id"]), "user": row["user_id"], "request": json.loads(row["payload"]),
             "reply": json.loads(row["reply"]) if row["reply"] else None, "chunk": row["chunk"]}
            for row in rows
        ]

    def save_reply(self, update_id, reply):
        with self.db:
            return self.db.execute("UPDATE inbox SET reply=? WHERE id=? AND state='pending' AND payload IS NOT NULL", (json.dumps(reply, ensure_ascii=False), update_id)).rowcount == 1

    def active(self, update_id):
        row = self.db.execute("SELECT state,created FROM inbox WHERE id=?", (update_id,)).fetchone()
        return bool(row and row["state"] == "pending" and row["created"] >= time.time() - 30 * 86400)

    def mark_chunk_sent(self, update_id, chunk_index, welcome_id=None):
        with self.db:
            self.db.execute("UPDATE inbox SET chunk=? WHERE id=? AND state='pending'", (chunk_index + 1, update_id))
            if welcome_id is None:
                return
            row = self.db.execute("SELECT user_id FROM inbox WHERE id=? AND state='pending'", (update_id,)).fetchone()
            if not row:
                return
            # Commit the barrier before ack, including messages polled during sendMessage.
            self.db.execute("INSERT OR REPLACE INTO welcome_boundary VALUES (?,?,?)", (row[0], welcome_id, time.time()))
            self.db.execute("""
                UPDATE inbox SET payload=json_set(json_remove(payload,'$.text'),'$._local',?)
                WHERE user_id=? AND id>? AND state='pending' AND json_type(payload,'$.text')='text'
            """, (RESEND, row[0], update_id))

    def mark_acked(self, update_id):
        with self.db:
            self.db.execute("UPDATE inbox SET state='done',payload=NULL,reply=NULL,user_id=NULL WHERE id=?", (update_id,))

    def retry(self, update_id, seconds):
        with self.db:
            self.db.execute("UPDATE inbox SET next_at=? WHERE id=? AND state='pending'", (time.time() + max(1, min(3600, seconds)), update_id))

    def delete_user_data(self, user_id):
        # Called inside enqueue's transaction as well; no nested connection commit.
        rows = self.db.execute("SELECT id,payload FROM inbox WHERE user_id=?", (user_id,)).fetchall()
        for row in rows:
            # A queued delete is a server-side erasure obligation, not stale content.
            # Keep it ahead of later /new or /delete commands until acknowledged.
            if row["payload"] and json.loads(row["payload"]).get("action") == "delete":
                continue
            self.db.execute("UPDATE inbox SET state='done',payload=NULL,reply=NULL,user_id=NULL WHERE id=?", (row["id"],))

    def prune(self):
        with self.db:
            # Telegram keeps undelivered updates for at most 24 hours.
            self.db.execute("DELETE FROM welcome_boundary WHERE created<?", (time.time() - 86400,))
            self.db.execute("UPDATE inbox SET state='done',payload=NULL,reply=NULL,user_id=NULL WHERE created<?", (time.time() - 30 * 86400,))
