"""Durable single-host work queue. All clocks belong to the queue server."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
import time
import uuid


class Conflict(Exception):
    """A key was reused with different input or a worker lost its lease."""


class Queue:
    def __init__(self, path, clock=time.time):
        self.path, self.clock = path, clock
        with self.write() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id INTEGER PRIMARY KEY, key TEXT UNIQUE NOT NULL,
                    body TEXT NOT NULL, state TEXT NOT NULL,
                    ready REAL NOT NULL, token TEXT, attempts INTEGER DEFAULT 0,
                    reason TEXT
                );
                CREATE INDEX IF NOT EXISTS due ON jobs(state, ready, id);
            """)

    @contextmanager
    def write(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            with db:
                db.execute("BEGIN IMMEDIATE")
                yield db
        finally:
            db.close()

    def enqueue(self, key, payload):
        if not isinstance(key, str) or not 1 <= len(key) <= 128:
            raise ValueError("invalid key")
        body = json.dumps(payload, sort_keys=True, allow_nan=False)
        with self.write() as db:
            db.execute("""INSERT INTO jobs(key,body,state,ready)
                          VALUES(?,?,'pending',?) ON CONFLICT(key) DO NOTHING""",
                       (key, body, self.clock()))
            row = db.execute("SELECT id,body FROM jobs WHERE key=?", (key,)).fetchone()
            if row["body"] != body:
                raise Conflict("key already used for different input")
            return {"id": row["id"]}

    def claim(self, seconds=30):
        if type(seconds) is not int or not 1 <= seconds <= 3600:
            raise ValueError("lease must be 1..3600 seconds")
        with self.write() as db:
            now = self.clock()
            db.execute("""UPDATE jobs SET state='dead',token=NULL,reason='expired'
                          WHERE state='leased' AND ready<=? AND attempts>=3""", (now,))
            row = db.execute("""SELECT id,body,attempts FROM jobs
                                WHERE state IN ('pending','leased') AND ready<=?
                                ORDER BY ready,id LIMIT 1""", (now,)).fetchone()
            if not row:
                return None
            token = uuid.uuid4().hex
            db.execute("""UPDATE jobs SET state='leased',ready=?,token=?,
                          attempts=attempts+1 WHERE id=?""", (now+seconds, token, row["id"]))
            return dict(id=row["id"], payload=json.loads(row["body"]), token=token,
                        attempt=row["attempts"]+1, expires=now+seconds)

    def finish(self, id, token, success, reason="worker failure"):
        if type(id) is not int or type(success) is not bool or not isinstance(token, str):
            raise ValueError("invalid completion")
        if not isinstance(reason, str):
            raise ValueError("reason must be text")
        with self.write() as db:
            now = self.clock()
            row = db.execute("""SELECT attempts FROM jobs WHERE id=? AND token=?
                                AND state='leased' AND ready>?""", (id, token, now)).fetchone()
            if not row:
                raise Conflict("stale lease")
            n = row["attempts"]
            state = "done" if success else ("dead" if n >= 3 else "pending")
            db.execute("""UPDATE jobs SET state=?,token=NULL,ready=?,reason=? WHERE id=?""",
                       (state, now+2**(n-1), None if success else reason[:256], id))
            return {"state": state}

    def stats(self):
        with self.write() as db:
            return dict(db.execute("SELECT state,count(*) FROM jobs GROUP BY state"))


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, data):
        raw = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/stats":
            self.reply(200, self.server.queue.stats())
        else:
            self.reply(404, {"error": "unknown route"})

    def do_POST(self):
        q = self.server.queue
        routes = {"/jobs": q.enqueue, "/claim": q.claim, "/finish": q.finish}
        if self.path not in routes:
            return self.reply(404, {"error": "unknown route"})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 65536:
                return self.reply(413, {"error": "expected 1..65536 bytes"})
            args = json.loads(self.rfile.read(size))
            result = routes[self.path](**args)
        except Conflict as exc:
            return self.reply(409, {"error": str(exc)})
        except (ValueError, TypeError, OverflowError, RecursionError):
            return self.reply(400, {"error": "invalid request"})
        except sqlite3.OperationalError:
            return self.reply(503, {"error": "storage unavailable"})
        self.reply(200, result)


if __name__ == "__main__":
    with ThreadingHTTPServer(("127.0.0.1", 8080), Handler) as server:
        server.queue = Queue("jobs.db")
        server.serve_forever()
