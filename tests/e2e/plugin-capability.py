"""Headless conformance of the shipping service, MCP Apps and Claude CLI adapter."""
import argparse
from http.server import HTTPServer
from pathlib import Path
import secrets
import sys
import tempfile
from threading import Thread
import unittest

FIXTURES = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(FIXTURES))
from provider_service import HOST, TIMEOUT, client, service  # noqa: E402
from plugin_runtime import Provider, PLUGIN, TOOL, TOKEN_ENV  # noqa: E402
from cuemesh import CueMeshError  # noqa: E402

CONNECTIONS = "/api/v1/connections"


def manifest(port):
    endpoint = f"http://{HOST}:{port}/mcp"

    def agent(name, plugin=PLUGIN, mcp="supported"):
        return {"id": name, "type": "claude", "capabilities": {"mcp": mcp, "tools": "supported"},
                "entrypoints": {"acp": {"protocol": "claude-cli", "command": [
                    sys.executable, "-IB", str(FIXTURES / "plugin_runtime.py")]}},
                "mcpServers": {"items": [{"ref": plugin, "enabled": True}]}}

    return {"catalogs": {"mcpServers": [
                {"id": PLUGIN, "transport": "streamable-http", "endpoint": endpoint, "token_env": TOKEN_ENV},
                {"id": "stdio", "transport": "stdio", "command": ["unused"]},
                {"id": "reserved", "transport": "streamable-http", "endpoint": endpoint,
                 "token_env": "CUEMESH_TOKEN"}]},
            "agents": [agent("reader"), agent("peer"), agent("off", mcp="unsupported"),
                       agent("wrong", "stdio"), agent("protected", "reserved")]}


def session(caller, agent="reader"):
    return "/api/v1/sessions/" + caller.create_session(agent)["id"] + "/mcp-apps"


def invoke(caller, path, fail=False):
    return caller.request("POST", path, body={"server_id": PLUGIN, "tool": TOOL,
                                              "arguments": {"fail": fail}})


def prompt(caller, agent):
    run = caller.create_run(caller.create_session(agent)["id"], "Read the fixture")
    result = caller.wait_for_run(run["id"], timeout=TIMEOUT)
    if result["status"] != "completed":
        raise AssertionError("runtime did not complete")
    return result["output"]


class Conformance(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="plugin contracts ")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        server = self.provider = HTTPServer((HOST, 0), Provider)
        server.methods, server.successes, server.secret = [], 0, secrets.token_hex(32)
        thread = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        thread.start()
        self.env = {TOKEN_ENV: server.secret, "CUEMESH_ACCOUNT_ALICE_" + TOKEN_ENV: server.secret}

    def start(self, *, scoped=False):
        team = manifest(self.provider.server_port)
        if scoped:
            for agent in team["agents"]:
                agent["entrypoints"]["acp"]["command"].append("--expect-scoped-proxy")
        return service(binary, self.root, team, **self.env)

    def denied(self, code, action, *args, **kwargs):
        with self.assertRaises(CueMeshError) as error:
            action(*args, **kwargs)
        self.assertEqual(error.exception.status, code)

    def capability(self, caller, expected, agent="reader"):
        rows = caller.request("GET", CONNECTIONS)["connections"]
        row = next(item for item in rows if item["agent_id"] == agent)
        self.assertEqual(row["effective_capability"], expected)
        self.assertEqual(row["health_status"], "callable" if expected == "callable" else "unknown")
        return row["id"]

    def test_session_grants(self):
        with self.start() as owner:
            def account(name):
                data = owner.request("POST", "/api/v1/accounts", body={"id": name})
                return client(owner, data["token"])

            alice, bob = account("alice"), account("bob")
            self.denied(401, client(owner, None).request, "GET", CONNECTIONS)
            self.capability(alice, "unsupported", "off")
            self.capability(alice, "unsupported", "wrong")
            self.capability(alice, "declared", "protected")
            self.capability(bob, "declared")
            self.denied(404, invoke, bob, session(bob))
            binding = self.capability(alice, "authorized")
            path = session(alice)
            self.denied(404, invoke, owner, path)
            self.assertEqual(self.provider.methods, [])
            self.assertEqual(alice.mcp_tools("reader", PLUGIN)["tools"]["status"], "unknown")
            self.denied(501, alice.request, "POST",
                        f"/api/v1/agents/reader/mcp/{PLUGIN}/tools/{TOOL}/call", body={"arguments": {}})
            self.assertEqual(self.provider.methods, [])
            self.assertTrue(invoke(alice, path, fail=True)["tool_result"]["isError"])
            self.capability(alice, "authorized")
            opened = invoke(alice, path)
            self.assertEqual(opened["tool_result"]["content"][0]["text"], "fixture-read")
            handle = path + "/" + opened["app_id"] + "/tools/call"
            alice.request("POST", handle, body={"name": TOOL})
            self.assertEqual(self.provider.successes, 2)
            self.capability(alice, "callable")
            self.capability(owner, "authorized")
            peer = session(alice, "peer")
            invoke(alice, peer)
            self.capability(alice, "callable", "peer")
            alice.request("DELETE", CONNECTIONS + "/" + binding)
            self.capability(alice, "disabled")
            before = list(self.provider.methods)
            self.denied(404, alice.request, "POST", handle, body={"name": TOOL})
            self.denied(404, invoke, alice, path)
            self.denied(404, invoke, alice, session(alice))
            self.assertEqual(self.provider.methods, before)
            self.capability(owner, "authorized")
            self.capability(alice, "callable", "peer")
            alice.set_agent_plugin("reader", PLUGIN, enabled=True)
            self.capability(alice, "authorized")
            self.denied(404, alice.request, "POST", handle, body={"name": TOOL})
            alice.set_agent_plugin("reader", PLUGIN, enabled=False)
            self.assertEqual(self.provider.methods, before)
        with self.start() as owner:
            alice = client(owner, alice.token)
            self.capability(alice, "disabled")
            self.denied(404, invoke, alice, session(alice))
            self.assertEqual(self.provider.methods, before)
            self.capability(alice, "authorized", "peer")
            invoke(alice, session(alice, "peer"))
            self.assertEqual(self.provider.successes, 4)

    def test_runtime_uses_account_credential(self):
        self.env[TOKEN_ENV] = secrets.token_hex(32)
        with self.start(scoped=True) as owner:
            def account(name):
                data = owner.request("POST", "/api/v1/accounts", body={"id": name})
                return client(owner, data["token"])

            self.assertEqual(prompt(account("bob"), "reader"), "binding-disabled")
            self.assertFalse(self.provider.methods)
            self.assertEqual(prompt(account("alice"), "reader"), "fixture-read")
            self.assertEqual(self.provider.successes, 1)

    def test_policy_applies_to_fresh_calls_handles_and_native_projection(self):
        policy = self.root / "resources.yaml"
        self.env["CUEMESH_RESOURCE_POLICY"] = str(policy)
        self.env["CUEMESH_ISOLATION_ROOT"] = str(self.root / "isolated")

        def write(mode, reads=False):
            text = f"mcp_servers:\n  {PLUGIN}: {mode}\n"
            if reads:
                text += f"read_only_tools:\n  {PLUGIN}: [{TOOL}]\n"
            policy.write_text(text, encoding="utf-8")

        def access(owner):
            rows = owner.request("GET", CONNECTIONS)["connections"]
            row = next(item for item in rows if item["agent_id"] == "reader")
            return row["access_mode"], row["access_source"]

        write("read_only")
        with self.start(scoped=True) as owner:
            path = session(owner)
            self.assertEqual(access(owner), ("read_only", "mcp_servers." + PLUGIN))
            self.denied(403, invoke, owner, path)
            self.assertFalse(self.provider.methods)
            write("read_only", reads=True)
            opened = invoke(owner, path)
            self.assertEqual(prompt(owner, "reader"), "fixture-read")
            self.assertEqual(self.provider.successes, 2)
            self.capability(owner, "callable")
            before = list(self.provider.methods)
            write("disabled")
            handle = path + "/" + opened["app_id"] + "/tools/call"
            self.denied(403, owner.request, "POST", handle, body={"name": TOOL})
            self.denied(403, invoke, owner, path)
            self.denied(403, owner.set_agent_plugin, "reader", PLUGIN, enabled=True)
            self.assertEqual(access(owner), ("disabled", "mcp_servers." + PLUGIN))
            self.capability(owner, "disabled")
            self.assertEqual(prompt(owner, "reader"), "binding-disabled")
            self.assertEqual(self.provider.methods, before)
            write("allow")
            self.capability(owner, "authorized")
            self.denied(404, owner.request, "POST", handle, body={"name": TOOL})
            self.assertEqual(self.provider.methods, before)

    def test_stream_json_runtime(self):
        with self.start() as owner:
            self.assertEqual(prompt(owner, "reader"), "fixture-read")
            self.assertEqual(self.provider.successes, 1)
            # Direct native traffic does not prove an MCP Apps call.
            self.capability(owner, "authorized")
            owner.set_agent_plugin("reader", PLUGIN, enabled=False)
            before = list(self.provider.methods)
            self.assertEqual(prompt(owner, "reader"), "binding-disabled")
            self.assertEqual(self.provider.methods, before)
        with self.start() as owner:
            self.assertEqual(prompt(owner, "reader"), "binding-disabled")
            self.assertEqual(self.provider.methods, before)
            self.assertEqual(prompt(owner, "peer"), "fixture-read")
            self.assertEqual(self.provider.successes, 2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args, tests = parser.parse_known_args()
    binary = args.binary.resolve(strict=True)
    unittest.main(argv=[sys.argv[0], *tests], verbosity=2)
