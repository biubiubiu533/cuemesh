"""Wire-level negative cases for MemoryCore v3. No vendor runtime required."""
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import secrets
import sqlite3
from threading import Thread
import unittest

from bridge import Bridge
from tencentdb import TencentDB

SCOPE = "a" * 64
OTHER = "b" * 64
SOURCE = "m_" + "c" * 64


class MemoryCore(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if (self.headers.get("Authorization") != self.server.auth
                or self.headers.get("x-tdai-service-id") != "fixture"):
            return self.send_error(401)
        self.server.requests.append((self.path, req))
        status, data = 200, {}
        if self.path == "/v3/conversation/count" and self.server.strict:
            status = 422
        elif self.path == "/v3/conversation/add":
            data = {"accepted_ids": ["native"], "total_count": 1}
        elif self.path == "/v3/conversation/query":
            data = {"total": 1, "messages": [self.server.row]}
        elif self.path == "/v3/conversation/search":
            data = {"messages": [{"id": "unrelated"}, {"id": "native", "content": "unverified"}]}
        elif self.path == "/v3/conversation/delete":
            data = {"deleted_count": self.server.deleted}
        payload = json.dumps({"code": status if status != 200 else 0, "data": data,
                              "message": "strict isolation: missing team_id, agent_id, user_id"}).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class Contract(unittest.TestCase):
    def setUp(self):
        server = self.server = HTTPServer(("127.0.0.1", 0), MemoryCore)
        token = secrets.token_hex(32)
        server.auth = "Bearer " + token
        server.strict, server.requests, server.deleted = True, [], 1
        server.row = dict(id="native", team_id="studio", agent_id=SCOPE, user_id=SCOPE,
                          session_id=SOURCE, role="user", content="amber")
        worker = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)
        db = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.bridge = Bridge(TencentDB(server.server_port, "fixture", "studio", token), "private", db)

    def call(self, op, scope=SCOPE, **args):
        return self.bridge.handle(dict(scope=scope, instance="private", op=op, args=args))

    def test_scope_required_before_egress(self):
        self.server.strict = False
        with self.assertRaises(RuntimeError):
            self.call("write", id=SOURCE, text="amber")
        self.assertEqual(self.server.requests, [("/v3/conversation/count", {})])
        self.server.strict = True
        self.call("write", id=SOURCE, text="amber")
        for override in ("team_id", "agent_id", "user_id", "session_id", "instance"):
            with self.assertRaises(ValueError):
                self.call("read", id=SOURCE, **{override: "other"})
            if override != "instance":
                original = self.server.row.pop(override)
                with self.assertRaises(RuntimeError):
                    self.call("read", id=SOURCE)
                self.server.row[override] = "foreign"
                with self.assertRaises(RuntimeError):
                    self.call("read", id=SOURCE)
                self.server.row[override] = original
        self.server.row["user_id"] = OTHER
        with self.assertRaises(RuntimeError):
            self.call("forget", id=SOURCE)
        self.assertFalse(any(path.endswith("/delete") for path, _ in self.server.requests))

    def test_native_contract_and_retirement(self):
        self.call("write", id=SOURCE, text="amber")
        hit = [{"id": SOURCE, "text": "amber"}]
        self.assertEqual(self.call("read", id=SOURCE), hit)
        self.assertEqual(self.call("search", query="amber", limit=2), hit)
        self.assertEqual(self.call("search", OTHER, query="amber", limit=2), [])
        self.assertEqual(self.call("read", OTHER, id=SOURCE), [])
        self.server.row["content"] = "unrelated"
        with self.assertRaises(RuntimeError):
            self.call("forget", id=SOURCE)
        self.server.row["content"] = "amber"
        self.server.deleted = 0
        with self.assertRaises(RuntimeError):
            self.call("forget", id=SOURCE)
        self.assertEqual(self.call("read", id=SOURCE), [])
        self.server.deleted = 1
        self.call("forget", id=SOURCE)
        self.call("forget", id=SOURCE)
        self.assertEqual(self.call("search", query="amber", limit=2), [])
        deletes = [body for path, body in self.server.requests if path.endswith("/delete")]
        self.assertEqual(deletes, [dict(team_id="studio", agent_id=SCOPE, user_id=SCOPE,
                                        message_ids=["native"])] * 2)


if __name__ == "__main__":
    unittest.main()
