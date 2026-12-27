"""Offline conformance for the shipping controller and node-worker stdio API.

The controller has no SSH executable or usable SSH config. Deliver its grant
to fresh worker processes locally to test the wire boundary without a host.
"""
import argparse
import hashlib
from http.server import HTTPServer
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
from threading import Thread
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parent / "fixtures"))
from provider_service import FLAGS, HOST, isolated_env, service  # noqa: E402
from plugin_runtime import Provider, TOKEN_ENV, TOOL  # noqa: E402
from cuemesh import CueMeshError  # noqa: E402

PROTOCOL = "cuemesh.node.v1"
TARGET = "ssh:offline-fixture"


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()


def digest(obj):
    return hashlib.sha256(encode(obj)).hexdigest()


def checkout(repo):
    # Never consult a developer's Git configuration or allow network protocols.
    repo.mkdir()
    config = repo.parent / "empty.gitconfig"
    config.touch()
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("GIT_")}
    env.update(GIT_CONFIG_GLOBAL=str(config), GIT_CONFIG_NOSYSTEM="1",
               GIT_ALLOW_PROTOCOL="file", GIT_TERMINAL_PROMPT="0")

    def git(*args):
        return subprocess.check_output(["vx", "git", "-C", repo, *args], env=env,
                                       creationflags=FLAGS, timeout=30, text=True).strip()

    git("init", "-q", "-b", "main")
    (repo / "original.txt").write_bytes(b"committed")
    git("add", "original.txt")
    git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
        "commit", "-qm", "test: seed disposable repository")
    (repo / "original.txt").write_bytes(b"private edit")
    executables = Path(git("--exec-path"))
    for path in (executables.parents[2] / "cmd", executables.parents[2] / "bin", executables):
        if (path / ("git.exe" if os.name == "nt" else "git")).is_file():
            return path
    return Path(shutil.which("git")).parent


class Worker(unittest.TestCase):
    def test_controller_admission_survives_offline_worker_restarts(self):
        tmp = tempfile.TemporaryDirectory(prefix="node-")
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        controller, home, repo = root / "controller", root / "worker", root / "repository"
        controller.mkdir()
        home.mkdir()
        git = checkout(repo)
        env = isolated_env(home)
        env["PATH"] += os.pathsep + str(git)
        version = subprocess.check_output([binary, "--version"], cwd=home, env=env, text=True,
                                          creationflags=FLAGS, timeout=10).split()[1]
        upstream = HTTPServer((HOST, 0), Provider)
        upstream.secret, upstream.methods, upstream.successes = secrets.token_hex(32), [], 0
        thread = Thread(target=upstream.serve_forever, args=(0.05,), daemon=True)
        self.addCleanup(upstream.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(upstream.shutdown)
        thread.start()
        endpoint = f"http://{HOST}:{upstream.server_port}/mcp"
        binding = {"node_id": TARGET, "instance_id": "worker-1", "runtime_version": version,
                   "repository": str(repo), "mcp_endpoint": endpoint}
        nodes = controller / "nodes.json"
        nodes.write_bytes(encode({"nodes": [{"binding": binding,
                                            "ssh_config": str(controller / "absent-config")}]}))
        policy = controller / "policy.json"
        ceilings = {"mcp_servers": {endpoint: "read_only"}, "read_only_tools": {endpoint: [TOOL]}}
        policy.write_bytes(encode(ceilings))
        with service(binary, controller, {"agents": []}, "remote",
                     CUEMESH_EXECUTION_NODES_FILE=str(nodes), CUEMESH_RESOURCE_POLICY=str(policy)) as owner:
            with self.assertRaises(CueMeshError) as failed:
                owner.request("POST", "/api/v1/mesh/dispatch", body={
                    "target_node": TARGET, "mode": "execution", "execution_node": TARGET,
                    "goal": "Check worker", "idempotency_key": "offline", "arguments": {"action": "prepare"},
                })
            result = failed.exception.payload
            self.assertEqual(result["status"], "execution_node_unavailable")
            self.assertFalse(result["local_fallback"])
            run_id = result["task_id"]
            run = owner.request("GET", "/api/v1/runs/" + run_id)
            contract = run["deployment_contract"]
            self.assertEqual(run["deployment_attempts"][0]["deployment_contract"], contract)
            self.assertEqual(contract["deployment_mode"], "remote")
            self.assertEqual(contract["execution_node"], TARGET)
            self.assertEqual(contract["accessible_resources"]["mcp_servers"], {endpoint: "read_only"})
        self.assertFalse((controller / "node-state/workers").exists())

        worker_policy = home / "policy.json"
        worker_policy.write_bytes(b"{}")
        env.update({TOKEN_ENV: upstream.secret, "CUEMESH_RESOURCE_POLICY": str(worker_policy)})
        (home / "execution-worker.json").write_bytes(encode({
            "binding": binding, "mcp": {"token_env": TOKEN_ENV, "tools": [TOOL, "write"]},
        }))
        request = {"protocol": PROTOCOL, "binding": binding, "attempt": 1, "run_id": run_id,
                   "admission": {"contract": contract, "binding_digest": digest(binding), "reads": [TOOL]}}

        receipts = set()

        def exchange(action, key=None, **fields):
            message = dict(request, nonce=uuid.uuid4().hex, operation_id=key,
                           operation={"action": action, **fields})
            proc = subprocess.run([binary, "node-worker"], input=encode(message), cwd=home, env=env,
                                  capture_output=True, creationflags=FLAGS, timeout=30, check=True)
            self.assertNotIn(upstream.secret.encode(), proc.stdout + proc.stderr)
            response = json.loads(proc.stdout)
            for field in ("protocol", "binding", "nonce", "attempt", "run_id"):
                self.assertEqual(response[field], message[field])
            self.assertRegex(response["admission_digest"], r"^[0-9a-f]{64}$")
            receipts.add(response["admission_digest"])
            return response["outcome"]

        workspace = exchange("prepare")["Ok"]["workspace"]
        request["workspace"] = workspace
        self.assertNotEqual(Path(workspace["cwd"]), repo)
        self.assertEqual(exchange("status")["Ok"]["workspace"], workspace)
        self.assertEqual(exchange("read_file", path="original.txt")["Ok"]["result"]["text"], "committed")
        self.assertEqual(exchange("mcp_tool", "denied", name="write", arguments={})["Err"], "resource_read_only")
        self.assertFalse(upstream.methods)
        self.assertIn("Ok", exchange("mcp_tool", "allowed", name=TOOL, arguments={}))
        self.assertEqual(upstream.successes, 1)
        worker_policy.write_bytes(encode({"revoked_devices": ["execution:" + TARGET + "/worker-1"]}))
        self.assertEqual(exchange("status")["Err"], "resource_disabled")
        worker_policy.write_bytes(encode({"execution_nodes": {TARGET: "read_only"}}))
        argv = [sys.executable, "-IB", "-c",
                "import os,pathlib; assert 'FIXTURE_MCP_TOKEN' not in os.environ; "
                "pathlib.Path('proof.json').write_text(os.environ['CUEMESH_DEPLOYMENT_CONTRACT'], encoding='utf8')"]
        self.assertEqual(exchange("command", "record", argv=argv)["Err"], "resource_read_only")
        worker_policy.write_bytes(b"{}")
        self.assertEqual(exchange("command", "record", argv=argv)["Ok"]["receipt"]["exit_code"], 0)
        self.assertTrue(exchange("command", "record", argv=argv)["Ok"]["replayed"])
        self.assertEqual(json.loads(exchange("read_file", path="proof.json")["Ok"]["result"]["text"]), contract)
        self.assertFalse((repo / "proof.json").exists())
        self.assertEqual((repo / "original.txt").read_bytes(), b"private edit")
        self.assertEqual(len(receipts), 1)
        # A replacement controller cannot loosen the grant for the same run.
        contract["accessible_resources"]["mcp_servers"][endpoint] = "allow"
        self.assertEqual(exchange("status")["Err"], "node_contract_mismatch")
        self.assertEqual(len(receipts), 2)
        self.assertEqual(upstream.successes, 1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    unittest.main(argv=[sys.argv[0]], verbosity=2)
