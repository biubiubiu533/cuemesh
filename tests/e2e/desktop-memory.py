"""Test the unmodified DCC Buddy Desktop TypeScript client against live local services.

No UI. Pass --desktop, --node and --binary plus one or both provider options.
See docs/memory-providers.md for dependencies and the scope of the evidence.
"""
import argparse
from contextlib import closing, contextmanager
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
from threading import Thread
import unittest
from urllib.parse import urlsplit

FIXTURES = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(FIXTURES))
from provider_service import FLAGS, HOST, TIMEOUT, client, isolated_env, service, stdio_call  # noqa: E402
from memory_worker import provider_process  # noqa: E402

# The Desktop Quick Remember view omits agentId. Configure the client's
# actual default on the server, without rewriting the module's requests.
AGENT = "voxy-lead"
PATH = f"/api/v1/personal/{AGENT}/memory"
FACT = "Use amber lighting for the courtyard 灯光"
SAVE = {"action": "remember", "content": FACT}
SEARCH = {"query": "amber"}
OPS = ["write", "search", "read", "forget"]


def node(root, command, **payload):
    with tempfile.TemporaryDirectory(dir=root, prefix="desktop process ") as temp:
        run = subprocess.run([options.node, FIXTURES / "desktop_memory.mjs", command],
                             env=isolated_env(Path(temp)), cwd=temp, creationflags=FLAGS,
                             input=json.dumps(payload), capture_output=True,
                             encoding="utf-8", timeout=TIMEOUT, check=True)
        return json.loads(run.stdout)


@contextmanager
def identity(root):
    class Keys(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            if self.path != "/keys" or "Authorization" in self.headers:
                return self.send_error(400)
            data = json.dumps({"keys": [issued["jwk"]]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with HTTPServer((HOST, 0), Keys) as server:
        issuer = f"http://{HOST}:{server.server_port}"
        subjects = {"workstation": "alice", "portal": "alice", "other": "bob"}
        if options.blender:
            subjects["blender"] = "alice"
        issued = node(root, "issue", issuer=issuer, subjects=list(subjects))
        policy = root / "identity.json"
        policy.write_text(json.dumps({
            "providers": [{"id": "work", "kind": "oidc_jwt", "issuer": issuer,
                           "audience": "cuemesh", "jwks_url": issuer + "/keys", "algorithms": ["ES256"]}],
            "mappings": [{"provider": "work", "issuer": issuer, "external_subject": subject,
                          "account_id": account, "workspace_id": "studio", "tenant_id": "team"}
                         for subject, account in subjects.items()],
        }), encoding="utf-8")
        thread = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield policy, issued["tokens"]
        finally:
            server.shutdown()
            thread.join()


class DesktopMemory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory(prefix="desktop build ")
        cls.addClassCleanup(folder.cleanup)
        cls.bundle = str(Path(folder.name) / "official.mjs")
        proof = node(folder.name, "compile", desktop=str(options.desktop), bundle=cls.bundle)
        print("Desktop client", proof, flush=True)

    def test_mem0(self):
        if not options.mem0_python:
            self.skipTest("supply an isolated Mem0 OSS interpreter")
        self.exercise("mem0", options.mem0_python)

    def test_tencentdb(self):
        if not options.memorycore:
            self.skipTest("supply a standalone MemoryCore installation")
        self.exercise("tencentdb", Path(sys.executable))

    def exercise(self, provider, python):
        self.e5 = provider == "mem0" and options.mem0_e5 is not None
        folder = tempfile.TemporaryDirectory(prefix="desktop contract ")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        bridge_key = secrets.token_hex(32)
        with provider_process(self.root, provider, python, bridge_key, options) as (port, calls), \
                identity(self.root) as (policy, tokens), \
                service(options.binary, self.root, {"agents": [{"id": AGENT, "type": "generic"},
                                                               {"id": "other-agent", "type": "generic"}]},
                        mode="remote", CUEMESH_IDENTITY_FILE=str(policy),
                        CUEMESH_ACCOUNT_ALICE_CUEMESH_MEMORY_TOKEN=bridge_key,
                        CUEMESH_ACCOUNT_BOB_CUEMESH_MEMORY_TOKEN=bridge_key) as owner:
            self.tokens, self.port = tokens, port
            self.origin = owner.base_url.rstrip("/")
            alice = self.request(owner.token, "/api/v1/accounts", {"id": "alice"}, 201)["token"]
            self.request(owner.token, "/api/v1/accounts", {"id": "bob"}, 201)
            self.assertEqual(len(set(tokens.values()) | {alice}), len(tokens) + 1)
            self.peer = client(owner, alice)
            for subject in ("workstation", "portal"):
                me = self.request(tokens[subject], "/api/v1/accounts/me")
                self.assertEqual((me["account_id"], me["tenant_id"], me["workspace_id"]),
                                 ("alice", "team", "studio"))
            self.assertEqual(self.request(alice, "/api/v1/accounts/me")["account_id"], "alice")
            self.contract(calls)
            self.configure()
            before = calls()
            config = json.loads(policy.read_text(encoding="utf-8"))
            config["mappings"] = [m for m in config["mappings"] if m["external_subject"] != "workstation"]
            replacement = policy.with_suffix(".tmp")
            replacement.write_text(json.dumps(config), encoding="utf-8")
            replacement.replace(policy)
            self.assertEqual(self.desktop(SAVE, SEARCH), [{"httpError": 401}] * 2)
            self.assertEqual(calls(), before)
            self.assertEqual(self.records(op="search", **SEARCH)["hits"], [])
            print(provider, "PASS official Desktop module, separate HTTP identity and MCP", flush=True)

    def request(self, token, route, body=None, expected=200):
        with closing(HTTPConnection(HOST, urlsplit(self.origin).port, timeout=TIMEOUT)) as conn:
            conn.request("POST" if body else "GET", route, json.dumps(body).encode() if body else None,
                         {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
            response = conn.getresponse()
            self.assertEqual(response.status, expected, route)
            return json.load(response) if expected < 300 else response.read()

    def desktop(self, *operations, token=None):
        return node(self.root, "invoke", bundle=self.bundle, origin=self.origin,
                    token=token or self.tokens["workstation"], operations=operations)

    def mcp(self, **args):
        reply = stdio_call(options.binary, self.root, self.peer, "memory_records", {"agent_id": AGENT, **args})
        self.assertFalse(reply["isError"])
        return reply["structuredContent"]

    def records(self, **payload):
        return self.request(self.tokens["portal"], PATH + "/records", payload)

    def check_blender(self, source, calls, *, present):
        if not options.blender:
            return
        from blender_memory import probe
        start = len(calls())
        receipt = probe(options.blender, self.root, origin=self.origin, token=self.tokens["blender"],
                        agent=AGENT, source=source, **SEARCH)
        self.assertEqual(receipt["identity"], ["alice", "team", "studio"])
        self.assertEqual(receipt["found"], present)
        self.assertEqual(receipt["digest"], sha256(FACT.encode()).hexdigest() if present else None)
        # An exact read of a retired ID stops in CueMesh, before bridge dispatch.
        ops = [op for op in calls()[start:] if op != "request"]
        self.assertEqual(ops, ["search", "read"] if present else ["search"])
        print("Blender", receipt["version"], "Python", receipt["python"],
              "search hit / exact text matched" if present else "no matching ID / exact 404", flush=True)

    def configure(self, account="alice", **changes):
        folder = self.root / "accounts" / account / "personal"
        folder.mkdir(parents=True, exist_ok=True)
        settings = dict(kind="agent", scope=AGENT, instance="fixture", port=self.port,
                        token_env="CUEMESH_MEMORY_TOKEN", capabilities=OPS, allow=OPS,
                        allow_egress=True, desktop_explicit_facts=True)
        tmp = folder / "bindings.tmp"
        tmp.write_text(json.dumps([{**settings, **changes}]), encoding="utf-8")
        tmp.replace(folder / ".memory-bindings.json")

    def contract(self, calls):
        local = {"action": "remember", "content": "Private amber note"}
        topic = {"action": "topic", "topic": "local-notes", "content": "Private amber topic"}
        self.assertTrue(all(r["ok"] for r in self.desktop(local, topic)))
        local_file = self.root / "accounts" / "alice" / "personal" / AGENT / "MEMORY.md"
        self.assertIn("Private amber note", local_file.read_text(encoding="utf-8"))
        self.assertIn("Private amber topic", str(self.desktop(SEARCH)))
        self.configure()
        self.configure("bob")
        self.assertEqual(self.desktop(SEARCH)[0]["results"], [])
        self.assertNotIn("write", calls())
        self.assertIn("search", calls())
        self.local_only(calls)
        local_before = local_file.read_bytes()
        receipt, hits = self.desktop(SAVE, SEARCH)
        self.assertTrue(receipt["ok"])
        source = receipt["source"]
        self.assertRegex(source, r"^m_[0-9a-f]{64}$")
        self.assertEqual(hits["results"], [FACT])
        self.check_blender(source, calls, present=True)
        self.assertEqual(self.records(op="search", **SEARCH)["hits"][0]["source"], source)
        self.assertEqual(self.records(op="read", source=source)["hit"]["text"], FACT)
        self.assertEqual(self.mcp(op="read", source=source)["hit"]["text"], FACT)
        self.assertEqual(self.mcp(op="search", **SEARCH)["hits"][0]["source"], source)
        second = self.desktop({"action": "remember", "content": "Keep blue fill lights"})[0]["source"]
        self.assertNotEqual(second, source)
        if self.e5:
            # Neither fact contains either query word. Verify the real E5
            # embedder participates in provider ranking.
            ranked = self.records(op="search", query="patio illumination", limit=1)
            self.assertEqual(ranked["hits"][0]["source"], source)
        self.assertEqual(self.desktop(SEARCH, token=self.tokens["other"])[0]["results"], [])
        forget = {"action": "forget", "content": source}
        before = calls()
        self.assertEqual(self.desktop(forget, token=self.tokens["other"]), [{"httpError": 404}])
        self.assertEqual(self.desktop({"action": "forget", "content": "amber"}), [{"httpError": 400}])
        self.assertEqual(self.desktop(SAVE, SEARCH, token=self.peer.token), [{"httpError": 401}] * 2)
        self.assertEqual(calls(), before)
        self.assertEqual(self.mcp(op="read", source=source)["hit"]["text"], FACT)
        self.assertTrue(self.desktop(forget)[0]["ok"])
        self.check_blender(source, calls, present=False)
        self.assertEqual(self.mcp(op="read", source=second)["hit"]["text"], "Keep blue fill lights")
        self.assertNotIn(FACT, self.desktop(SEARCH)[0]["results"])
        self.assertNotIn(source, [hit["source"] for hit in self.records(op="search", **SEARCH)["hits"]])
        self.request(self.tokens["portal"], PATH + "/records", {"op": "read", "source": source}, 404)
        self.assertNotIn(source, [hit["source"] for hit in self.mcp(op="search", **SEARCH)["hits"]])
        self.assertTrue(self.mcp(op="forget", source=second)["ok"])
        self.assertEqual(self.desktop(SEARCH)[0]["results"], [])
        self.assertEqual(self.records(op="search", **SEARCH)["hits"], [])
        self.assertEqual(self.mcp(op="search", **SEARCH)["hits"], [])
        self.assertEqual(calls().count("write"), 2)
        self.assertEqual(calls().count("forget"), 2)
        self.configure(allow_egress=False)
        before = calls()
        self.assertEqual(self.desktop(SAVE, SEARCH), [{"httpError": 403}] * 2)
        self.assertEqual(calls(), before)
        with socket.socket() as closed:
            closed.bind((HOST, 0))
            self.configure(port=closed.getsockname()[1])
            failed = {"action": "remember", "content": "Outage private marker"}
            self.assertEqual(self.desktop(failed, SEARCH), [{"httpError": 503}] * 2)
        self.configure(desktop_explicit_facts=False)
        self.assertEqual(local_file.read_bytes(), local_before)
        self.assertIn("Private amber topic", str(self.desktop(SEARCH)))
        self.assertNotIn(FACT, str(self.desktop(SEARCH)))
        self.assertNotIn("Outage private marker", str(self.desktop({"query": "Outage"})))
        self.assertEqual(calls(), before)

    def local_only(self, calls):
        before = calls()
        cases = [
            {"action": "remember", "source": "embedded-browser", "topic": "browsed-web",
             "content": "Browsed page: Reference (https://example.invalid/)"},
            {"action": "remember", "source": "feed-favorite", "topic": "feed-favorites",
             "content": "Saved feed item [Art]: study"},
            {"action": "remember", "source": "phase2-consolidation", "content": "Prior history"},
            {"action": "remember", "content": "[notes](memory/notes.md) — Private topic"},
            {"action": "topic", "topic": "notes", "content": "Private topic"},
            {"action": "remember", "content": "Temporary note", "until": "2030-03-01"},
            {"action": "remember", "content": "Unbound local note", "agentId": "other-agent"},
        ]
        self.assertTrue(all(r.get("ok") for r in self.desktop(*cases)))
        for field in ("scope", "workspace", "account_id", "provider"):
            self.request(self.tokens["workstation"], PATH + "/update",
                         dict(SAVE, source="desktop", **{field: "foreign"}), 400)
        self.request(self.tokens["workstation"], PATH + "/recall?q=amber&scope=foreign", expected=400)
        self.request(self.tokens["workstation"], PATH + "/update",
                     {"action": "remember", "content": "Legacy unlabeled note"})
        rejected = [{"action": "remember", "content": text} for text in (
            "two\nlines", "# Private notes", "https://example.invalid", "Authorization: Bearer private",
        )]
        self.assertEqual(self.desktop(*rejected), [{"httpError": 400}] * len(rejected))
        self.assertEqual(calls(), before)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--blender", type=Path, help="optional Blender binary for isolated background SDK reads")
    parser.add_argument("--mem0-e5", type=Path, help="optional offline E5 lab with venv/ and model/")
    for name in ("binary", "desktop", "node", "memorycore", "mem0-python"):
        parser.add_argument("--" + name, type=Path, required=name in ("binary", "desktop", "node"))
    options, tests = parser.parse_known_args()
    if not options.mem0_python and not options.memorycore:
        parser.error("provide at least one local provider")
    if options.mem0_e5 and not options.mem0_python:
        parser.error("--mem0-e5 requires --mem0-python")
    for name, path in vars(options).items():
        if path:
            setattr(options, name, path.absolute())
    unittest.main(argv=[sys.argv[0], *tests], verbosity=2)
