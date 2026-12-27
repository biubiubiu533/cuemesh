"""Exercise the shipped automation, session and ACP routes in disposable homes."""
import argparse
from contextlib import closing
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import unittest
from urllib.parse import urlsplit


def automation_peer():
    """Use only the private loopback endpoint projected by the actual service."""
    turn = json.loads(sys.stdin.readline())
    commands = re.findall(r"fixture_project_(lighting|lookdev|inspect|blocked)", json.dumps(turn))
    action = commands[-1]
    config = json.loads(sys.argv[sys.argv.index("--mcp-config") + 1])
    url = urlsplit(config["mcpServers"]["cuemesh_automation"]["url"])
    if url.scheme != "http" or url.hostname != "127.0.0.1" or not url.path.startswith("/mcp/"):
        raise RuntimeError("invalid automation fixture endpoint")

    def call(tool, **args):
        message = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                   "params": {"name": tool, "arguments": args}}
        with closing(HTTPConnection(url.hostname, url.port, timeout=12)) as conn:
            conn.request("POST", url.path, json.dumps(message).encode(), {"Content-Type": "application/json"})
            result = json.load(conn.getresponse())["result"]
        if result["isError"]:
            if action == "blocked" and tool == "create_project":
                return {"denied": "read_only" in result["content"][0]["text"]}
            raise RuntimeError("fixture tool rejected")
        return json.loads(result["content"][0]["text"])

    proof = {"cwd": os.getcwd()}
    if action != "inspect":
        proof["created"] = call("create_project", name=action.title(), select=True)
    proof["inventory"] = call("list_projects")
    proof["environment"] = call("get_workspace_environment")["cuemesh"]
    print(json.dumps({"type": "result", "result": json.dumps(proof)}), flush=True)


def acp_peer():
    cwd = None
    for line in sys.stdin:
        msg = json.loads(line)
        if "id" not in msg:
            continue
        method = msg["method"]
        if method == "initialize":
            result = {"protocolVersion": 1, "agentCapabilities": {}}
        elif method == "session/new":
            cwd = msg["params"]["cwd"]
            result = {"sessionId": "offline"}
        elif method == "session/prompt":
            proof = {"process": os.getcwd(), "rpc": cwd,
                     "contract": json.loads(os.environ["CUEMESH_DEPLOYMENT_CONTRACT"])}
            Path("acp-proof.json").write_text(json.dumps(proof), encoding="utf-8")
            result = {"stopReason": "end_turn"}
        else:
            raise RuntimeError("unexpected ACP method")
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)


class Projects(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="project-contract-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.policy = self.root / "policy.json"
        self.policy.write_text("{}", encoding="utf-8")

    def start(self):
        def agent(name, peer, protocol):
            return {"id": name, "type": "generic", "entrypoints": {"acp": {
                "protocol": protocol, "cwd": str(self.root),
                "command": [sys.executable, "-IB", str(Path(__file__).resolve()), peer],
            }}, "capabilities": {"sessions": "supported", "acp": "supported"}}

        manifest = {"agents": [agent("buddy", "--automation-peer", "claude-cli"),
                               agent("reader", "--acp-peer", "stdio")]}
        # Each logical instance has its own home, accounts, personal and
        # artifact stores. A restart must reopen all four.
        return service(binary, self.root, manifest, "remote",
                       CUEMESH_ISOLATION_ROOT=str(self.root / "isolated"),
                       CUEMESH_RESOURCE_POLICY=str(self.policy))

    def run_turn(self, caller, session, action):
        task = caller.create_run(session, "fixture_project_" + action)
        done = caller.wait_for_run(task["id"], timeout=TIMEOUT)
        self.assertEqual(done["status"], "completed", done.get("error"))
        self.assertEqual(task["deployment_contract"], done["deployment_contract"])
        return done

    def talk(self, caller, session, action):
        return json.loads(self.run_turn(caller, session, action)["output"])

    def test_selected_project_is_pinned_per_conversation_and_account(self):
        with self.start() as owner:
            def account(name):
                return client(owner, owner.request("POST", "/api/v1/accounts", body={"id": name})["token"])

            a, b = account("alice"), account("bob")
            control = a.create_session("buddy")["id"]
            first = self.talk(a, control, "lighting")["created"]["project"]
            session = a.create_session("buddy")
            old = session["id"]
            self.assertEqual(session["project_id"], first["id"])
            second = self.talk(a, control, "lookdev")["created"]["project"]
            self.assertNotEqual(first["id"], second["id"])
            self.assertTrue(Path(self.talk(a, old, "inspect")["cwd"]).samefile(first["path"]))
            foreign = self.talk(b, b.create_session("buddy")["id"], "lighting")
            self.assertEqual(len(foreign["inventory"]["projects"]), 1)
            self.assertNotEqual(first["id"], foreign["created"]["project"]["id"])
            with self.assertRaises(CueMeshError):
                b.request("POST", "/api/v1/sessions", body={"agent_id": "reader", "project_dir": first["path"]})

        with self.start() as owner:
            a = client(owner, a.token)
            proof = self.talk(a, old, "inspect")
            self.assertTrue(Path(proof["cwd"]).samefile(first["path"]))
            self.assertEqual(proof["environment"]["projectContext"]["projectId"], first["id"])
            self.assertEqual(proof["environment"]["activeProject"]["id"], second["id"])
            self.assertEqual(a.request("GET", "/api/v1/sessions/" + old)["project_id"], first["id"])
            new = self.talk(a, a.create_session("buddy")["id"], "inspect")
            self.assertTrue(Path(new["cwd"]).samefile(second["path"]))
            session = a.request("POST", "/api/v1/sessions",
                                body={"agent_id": "reader", "project_dir": first["path"]})["id"]
            run = self.run_turn(a, session, "inspect")
            directory = Path(first["path"])
            bound = json.loads((directory / "acp-proof.json").read_text(encoding="utf-8"))
            self.assertTrue(directory.samefile(bound["rpc"]))
            self.assertTrue(directory.samefile(bound["process"]))
            self.assertEqual(bound["contract"], run["deployment_contract"])
            self.assertFalse((Path(second["path"]) / "acp-proof.json").exists())
            missing = directory / "old checkout"
            missing.mkdir()
            a.request("PATCH", "/api/v1/sessions/" + session, body={"worktree_path": str(missing)})
            missing.rmdir()
            with self.assertRaises(CueMeshError) as err:
                a.create_run(session, "must refuse stale worktree")
            self.assertIn(err.exception.status, (400, 409))
            self.policy.write_text('{"mcp_servers":{"cuemesh_automation":"read_only"}}', encoding="utf-8")
            self.assertTrue(self.talk(a, old, "blocked")["created"]["denied"])
            self.assertFalse((directory.parent / "blocked").exists())


if __name__ == "__main__":
    if "--automation-peer" in sys.argv:
        automation_peer()
    elif "--acp-peer" in sys.argv:
        acp_peer()
    else:
        sys.path.insert(0, str(Path(__file__).resolve().parent / "fixtures"))
        from provider_service import TIMEOUT, client, service
        from cuemesh import CueMeshError

        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--binary", type=Path, required=True)
        binary = parser.parse_args().binary.resolve(strict=True)
        unittest.main(argv=[sys.argv[0]], verbosity=2)
