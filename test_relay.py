import json
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from urllib.request import urlopen
from urllib.error import HTTPError

from relay import Queue, Conflict, Handler, ThreadingHTTPServer


class QueueTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.now = 100
        self.q = Queue(folder.name + "/queue.db", lambda: self.now)
        self.q.enqueue("report", {"week": 5})

    def test_deduplication(self):
        with ThreadPoolExecutor(8) as pool:
            ids = list(pool.map(lambda _: self.q.enqueue("report", {"week": 5}), range(20)))
        self.assertEqual(ids, [{"id": 1}]*20)
        with self.assertRaises(Conflict):
            self.q.enqueue("report", {"week": 6})

    def test_exclusive_claim(self):
        with ThreadPoolExecutor(12) as pool:
            jobs = list(pool.map(lambda _: self.q.claim(), range(24)))
        self.assertEqual(sum(bool(j) for j in jobs), 1)

    def test_restart_and_fencing(self):
        first = self.q.claim()
        self.now += 30
        q = Queue(self.q.path, lambda: self.now)
        second = q.claim()
        self.assertEqual(second["attempt"], 2)
        with self.assertRaises(Conflict):
            q.finish(1, first["token"], True)
        q.finish(1, second["token"], True)
        self.assertEqual(q.stats(), {"done": 1})

    def test_backoff(self):
        for delay in [1, 2, 4]:
            job = self.q.claim()
            self.q.finish(1, job["token"], False)
            self.assertIsNone(self.q.claim())
            self.now += delay
        self.assertEqual(self.q.stats(), {"dead": 1})

    def test_crash_loop(self):
        for attempt in range(1, 4):
            self.assertEqual(self.q.claim()["attempt"], attempt)
            self.now += 30
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.stats(), {"dead": 1})

    def test_http(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.queue = self.q
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base = "http://127.0.0.1:%d" % server.server_port
        with urlopen(base + "/claim", b"{}") as resp:
            self.assertEqual(json.load(resp)["payload"], {"week": 5})
        with self.assertRaises(HTTPError) as err:
            urlopen(base + "/finish", b'{"id":1,"token":"old","success":true}')
        self.assertEqual(err.exception.code, 409)
