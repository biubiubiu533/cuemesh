"""CueMesh Memory v1 loopback bridge. Run one process per private DB/SDK instance."""
import argparse
from contextlib import closing
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import re
import sqlite3
from pathlib import Path


class UserIdProvider:
    """SDKs that take the complete namespace as a native user ID."""

    def __init__(self, sdk):
        self.sdk = sdk

    def read(self, scope, source, key):
        row = self.sdk.get(key)
        if row and row.get("user_id") == scope:
            return row[self.text_field]


class Mem0(UserIdProvider):
    text_field = "memory"

    def write(self, scope, source, text):
        response = self.sdk.add(text, user_id=scope, infer=False)
        (row,) = response["results"]
        return row["id"]

    def search(self, scope, query, limit):
        response = self.sdk.search(query, filters={"user_id": scope}, top_k=limit)
        return [row["id"] for row in response["results"]]

    def forget(self, scope, key):
        self.sdk.delete(key)


class HyMemory(UserIdProvider):
    text_field = "content"

    def write(self, scope, source, text):
        row = self.sdk.add(text, user_id=scope, source="cuemesh")
        if not row["success"]:
            raise RuntimeError
        return row["memory_id"]

    def search(self, scope, query, limit):
        result = self.sdk.search(query, user_ids=[scope], layers=["l1_raw"], limit=limit)
        return [row["memory_id"] for row in result["memories"]["normal"]]

    def forget(self, scope, key):
        if not self.sdk.delete(key)["success"]:
            raise RuntimeError


class Bridge:
    def __init__(self, sdk, instance, db):
        self.sdk, self.instance, self.db = sdk, instance, db
        db.execute("""CREATE TABLE IF NOT EXISTS receipt (
            instance TEXT, scope TEXT, id TEXT, fingerprint TEXT, native TEXT, state TEXT,
            PRIMARY KEY(instance,scope,id), UNIQUE(instance,native))""")

    def handle(self, req):
        scope, op, args = req["scope"], req["op"], req["args"]
        fields = {"search": {"query", "limit"}, "write": {"id", "text"},
                  "read": {"id"}, "forget": {"id"}}
        if (set(req) != {"scope", "op", "args", "instance"} or not isinstance(args, dict)
                or fields.get(op) != set(args) or req["instance"] != self.instance
                or not re.fullmatch("[0-9a-f]{64}", scope)):
            raise ValueError
        # Some services require a strict-isolation negotiation in addition
        # to the per-user filter and exact read-back common to every adapter.
        verify = getattr(self.sdk, "verify_isolation", None)
        if verify is not None:
            verify()
        if op == "search":
            limit = args["limit"]
            if type(limit) is not int or not 1 <= limit <= 50 or len(args["query"].encode()) > 256:
                raise ValueError
            if args["query"]:
                native = self.sdk.search(scope, args["query"], limit)[:limit]
            else:
                rows = self.db.execute("""SELECT native FROM receipt WHERE instance=? AND scope=?
                    AND state='live' ORDER BY rowid DESC LIMIT ?""", (self.instance, scope, limit))
                native = [row[0] for row in rows]
            hits = []
            for key in dict.fromkeys(native):
                row = self.db.execute("""SELECT id FROM receipt WHERE instance=? AND scope=?
                    AND native=? AND state='live'""", (self.instance, scope, key)).fetchone()
                if row:
                    hits.extend(self.read(scope, row[0], key))
            return hits

        source = args["id"]
        if not re.fullmatch("m_[0-9a-f]{64}", source):
            raise ValueError
        params = (self.instance, scope, source)
        where = " WHERE instance=? AND scope=? AND id=?"
        row = self.db.execute("SELECT state,native,fingerprint FROM receipt" + where, params).fetchone()
        if op == "read":
            return self.read(scope, source, row[1]) if row and row[0] == "live" else []
        if op == "write":
            text = args["text"]
            if not 0 < len(text.encode()) <= 4096:
                raise ValueError
            fingerprint = hashlib.sha256(text.encode()).hexdigest()
            if row:
                if row[0] == "live" and row[2] == fingerprint:
                    return []
                raise RuntimeError
            # Never repeat an SDK mutation after an ambiguous timeout or crash.
            with self.db:
                self.db.execute("INSERT INTO receipt VALUES(?,?,?,?,NULL,'pending')",
                                (*params, fingerprint))
            key = self.sdk.write(scope, source, text)
            if (not isinstance(key, str) or not key
                    or self.sdk.read(scope, source, key) != text):
                raise RuntimeError("unverified provider write")
            with self.db:
                self.db.execute("UPDATE receipt SET native=?,state='live'" + where, (key, *params))
        elif op == "forget":
            if row and row[0] == "pending":
                raise RuntimeError  # cannot attest purge of an unknown native ID
            with self.db:
                self.db.execute("INSERT OR IGNORE INTO receipt VALUES(?,?,?,NULL,NULL,'retired')", params)
                self.db.execute("UPDATE receipt SET state='retired'" + where, params)
            if row and row[1]:
                # A native ID may have been reused or modified outside CueMesh.
                # Keep its digest through failed purges and revalidate on retry.
                text = self.sdk.read(scope, source, row[1])
                if not isinstance(text, str) or hashlib.sha256(text.encode()).hexdigest() != row[2]:
                    raise RuntimeError("cannot verify provider record for deletion")
                self.sdk.forget(scope, row[1])
                with self.db:
                    self.db.execute("UPDATE receipt SET native=NULL,fingerprint=NULL" + where, params)
        else:
            raise ValueError
        return []

    def read(self, scope, source, native):
        text = self.sdk.read(scope, source, native)
        return [{"id": source, "text": text}] if text else []


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def log_message(self, *_):
        pass

    def do_POST(self):
        try:
            lengths = self.headers.get_all("Content-Length", [])
            if (len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdigit()
                    or len(lengths[0]) > 5 or "Transfer-Encoding" in self.headers):
                return self.send_error(400)
            length = int(lengths[0])
            if not 0 < length <= 32768:
                return self.send_error(400)
            # Closing with unread bytes can reset the connection on Windows.
            # Drain the bounded body, but never decode or dispatch it before auth.
            raw = self.rfile.read(length)
            auth = self.headers.get_all("Authorization", [])
            if (self.path != "/v1/memory" or len(auth) != 1 or not auth[0].isascii()
                    or not hmac.compare_digest(auth[0], self.server.auth)):
                return self.send_error(403)
            if len(raw) != length:
                return self.send_error(400)
            data = json.loads(raw)
            hits = self.server.bridge.handle(data)
            body = json.dumps(dict(scope=data["scope"], instance=data["instance"],
                                   ok=True, hits=hits), ensure_ascii=False).encode()
        except Exception:
            return self.send_error(502)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def mem0_config(database):
    # Never share the SDK's default temporary vector directory across bridges.
    database = Path(database).resolve()
    private = database.with_name(database.name + ".mem0")
    private.mkdir(mode=0o700, exist_ok=True)
    return {
        "history_db_path": str(private / "history.sqlite"),
        "vector_store": {"provider": "qdrant", "config": {
            "path": str(private / "vectors"), "on_disk": True,
        }},
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("provider", choices=["mem0", "hy-memory", "tencentdb"])
    parser.add_argument("--port", type=int, default=8129)
    parser.add_argument("--instance", required=True)
    parser.add_argument("--db", required=True)
    parser.add_argument("--tencentdb-port", type=int, default=8420)
    parser.add_argument("--tencentdb-service")
    parser.add_argument("--tencentdb-team")
    args = parser.parse_args()
    token = os.environ["CUEMESH_MEMORY_TOKEN"].strip()
    if not token:
        raise ValueError("missing bridge secret")
    if args.provider == "mem0":
        os.environ["MEM0_TELEMETRY"] = "false"
        from mem0 import Memory
        adapter = Mem0(Memory.from_config(mem0_config(args.db)))
    elif args.provider == "tencentdb":
        from tencentdb import TencentDB
        provider_token = os.environ["CUEMESH_TENCENTDB_TOKEN"].strip()
        if provider_token == token or args.tencentdb_port == args.port:
            parser.error("MemoryCore requires a separate port and bearer")
        adapter = TencentDB(args.tencentdb_port, args.tencentdb_service,
                            args.tencentdb_team, provider_token)
        adapter.verify_isolation()
    else:
        from hy_memory import HyMemoryClient
        adapter = HyMemory(HyMemoryClient.from_config({"mode": "lite"}))
    with HTTPServer(("127.0.0.1", args.port), Handler) as server, closing(sqlite3.connect(args.db)) as db:
        server.auth = "Bearer " + token
        server.bridge = Bridge(adapter, args.instance, db)
        server.serve_forever()


if __name__ == "__main__":
    main()
