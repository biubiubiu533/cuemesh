"""Offline, black-box admission checks against the shipping CueMesh executable.

Run with 'vx python tests/e2e/deployment-contract.py --binary path/to/cuemesh'.
All files, account tokens, children and loopback listeners belong to the fixture.
"""

import argparse
import contextlib
import json
import os
from pathlib import Path
import queue
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


def peer():
    """Minimal external stdio runtime. Capture what the real child receives."""
    for line in sys.stdin:
        request = json.loads(line)
        if "id" not in request:
            continue
        method = request["method"]
        if method == "initialize":
            result = {"protocolVersion": 1, "agentCapabilities": {}}
        elif method == "session/new":
            result = {"sessionId": "probe"}
        elif method == "session/prompt":
            home = Path(os.environ["CODEX_HOME"])
            login = home / "offline-login"
            receipt = {
                "cwd": os.getcwd(),
                "home": os.environ["HOME"],
                "profile": os.environ["USERPROFILE"],
                "claude": os.environ["CLAUDE_CONFIG_DIR"],
                "codex": str(home),
                "previous": login.read_text() if login.exists() else None,
                "contract": json.loads(os.environ["CUEMESH_DEPLOYMENT_CONTRACT"]),
                "rpc": request["params"]["_meta"]["cuemesh/deployment_contract"],
                "host_secret_present": "FIXTURE_PRIVATE" in os.environ,
            }
            login.write_text(receipt["contract"]["permission_boundary"]["account_id"])
            Path("proof.json").write_text(json.dumps(receipt), encoding="utf-8")
            result = {"stopReason": "end_turn"}
        else:
            raise ValueError(method)
        print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)


def wait_for(probe, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = probe()
        if value:
            return value
        time.sleep(0.1)
    raise TimeoutError("CueMesh did not finish the local fixture")


def check(condition, message):
    if not condition:
        raise AssertionError(message)


class Client:
    def __init__(self, bind, owner):
        self.base = "http://" + bind + "/api/v1"
        self.owner = owner
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def call(self, path, data=None, *, auth=None, expect=200, method=None):
        req = urllib.request.Request(
            self.base + path, None if data is None else json.dumps(data).encode(),
            {"Authorization": "Bearer " + (auth or self.owner), "Content-Type": "application/json"},
            method=method,
        )
        try:
            response = self.http.open(req, timeout=30)
        except urllib.error.HTTPError as err:
            response = err
        with response:
            check(response.status == expect, f"{path} returned {response.status}, expected {expect}")
            return json.load(response)


@contextlib.contextmanager
def service(binary, root, mode, desktop):
    # A logical instance owns its registry. A restart reopens the same
    # fixture directory, never the account registry of a desktop service.
    accounts = root / "private-registry"
    accounts.mkdir(mode=0o700, exist_ok=True)
    owner = secrets.token_hex(32)
    keep = {"PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "LANG", "SYSTEMDRIVE"}
    env = {k: v for k, v in os.environ.items() if k.upper() in keep}
    for name in ("HOME", "USERPROFILE", "LOCALAPPDATA", "APPDATA", "TMP", "TEMP", "TMPDIR", "CUEMESH_HOME"):
        env[name] = str(root)
    env.update({
        "CUEMESH_TOKEN": owner,
        "CUEMESH_ACCOUNTS_DIR": str(accounts.resolve(strict=True)),
        "CUEMESH_PERSONAL_DIR": str(root / "personal"),
        "CUEMESH_ARTIFACTS_DIR": str(root / "artifacts"),
        "CUEMESH_ISOLATION_ROOT": str(root / "isolated"),
        "CUEMESH_RESOURCE_POLICY": str(root / "access.yaml"),
        "CUEMESH_DCC_MCP_URL": "http://127.0.0.1:1",
        "CUEMESH_WEB_ENABLED": "false",
        "FIXTURE_PRIVATE": "test-only",
    })
    args = [str(binary), "serve", "--mode", mode, "--bind", "127.0.0.1:0"]
    if desktop:
        args.extend(["--owner-pid", str(os.getpid())])
    options = {"creationflags": subprocess.CREATE_NO_WINDOW} if os.name == "nt" else {"start_new_session": True}
    process = subprocess.Popen(args, cwd=root, env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, text=True, encoding="utf-8", **options)
    addresses = queue.Queue()

    def read_output():
        prefix = "CueMesh listening on http://"
        for line in process.stdout:
            if line.startswith(prefix):
                addresses.put(line[len(prefix):].strip())

    reader = threading.Thread(target=read_output, daemon=True)
    reader.start()
    try:
        def ready():
            check(process.poll() is None, "service exited during startup")
            try:
                return addresses.get_nowait()
            except queue.Empty:
                return None

        yield Client(wait_for(ready), owner)
    finally:
        if process.poll() is None:
            if os.name == "nt":
                # Runtime descendants are in CueMesh's kill-on-close Job Object.
                process.terminate()
            else:
                import signal
                os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
        reader.join(timeout=5)
        process.stdout.close()


def scenario(binary, mode, desktop, host_kind):
    with tempfile.TemporaryDirectory(prefix="cuemesh-admission-") as temp:
        root = Path(temp)
        manifests = root / "manifests"
        manifests.mkdir()
        agent = {
            "id": "fixture", "type": "generic",
            "entrypoints": {"acp": {
                "command": [sys.executable, str(Path(__file__).resolve()), "--peer"],
                "cwd": str(root),
            }},
            "capabilities": {"sessions": "supported", "acp": "supported"},
        }
        manifest = {"apiVersion": "cuemesh.dev/v1", "kind": "Team",
                    "metadata": {"name": "offline"}, "agents": [agent]}
        (manifests / "team.cuemesh.yaml").write_text(json.dumps(manifest), encoding="utf-8")
        policy = root / "access.yaml"
        policy.write_text("{}")
        with service(binary, root, mode, desktop) as client:
            for account in ("alice", "bob"):
                token = client.call("/accounts", {"id": account}, expect=201)["token"]
                check((root / "private-registry" / account).is_dir(), "explicit account registry ignored")
                check(not (root / "accounts").exists(), "wrote to the home registry despite the override")
                check(not (root / ".cuemesh" / "accounts").exists(), "wrote to the platform registry")
                sid = client.call("/sessions", {"agent_id": "fixture"}, auth=token, expect=201)["id"]
                run = client.call(f"/sessions/{sid}/runs", {"content": "offline fixture"},
                                  auth=token, expect=202)

                def complete():
                    result = client.call("/runs/" + run["id"], auth=token)
                    if result["status"] in ("failed", "cancelled"):
                        raise AssertionError(f"fixture run failed: {result.get('error')}")
                    return result if result["status"] == "completed" else None

                done = wait_for(complete)
                contract = done["deployment_contract"]
                check(contract == run["deployment_contract"], "receipt changed")
                check(contract["deployment_mode"] == mode and contract["host_kind"] == host_kind, "wrong deployment")
                check(contract["permission_boundary"]["account_id"] == account, "wrong principal")
                base = root / "isolated" / f"account-{account}"
                proof = json.loads((base / "work" / "proof.json").read_text(encoding="utf-8"))
                check(proof["contract"] == proof["rpc"] == contract, "adapter and API disagree")
                check(Path(proof["cwd"]).samefile(base / "work"), "wrong working directory")
                check(Path(proof["home"]).samefile(base / "home"), "wrong home")
                check(proof["home"] == proof["profile"], "wrong profile")
                check(Path(proof["claude"]).samefile(base / "home" / ".claude"), "wrong Claude state")
                check(Path(proof["codex"]).samefile(base / "home" / ".codex"), "wrong Codex state")
                check(not proof["host_secret_present"] and proof["previous"] is None, "shared login or secret")
            other = str(root / "isolated" / "account-alice" / "work")
            client.call("/sessions", {"agent_id": "fixture", "worktree_path": other}, auth=token, expect=400)
            client.call(f"/sessions/{sid}", {"project_dir": other}, auth=token, method="PATCH", expect=400)
            staging = policy.with_suffix(".new")
            staging.write_text("runtimes: {fixture: disabled}\n")
            staging.replace(policy)
            refused = client.call(f"/sessions/{sid}/runs", {"content": "must be blocked"}, auth=token, expect=403)
            check("disabled" in refused["error"], "missing denial reason")
        with service(binary, root, mode, desktop) as next_service:
            restored = next_service.call("/runs/" + run["id"], auth=token)
            check(restored["deployment_contract"] == contract, "lost receipt on restart")
            next_service.call(f"/sessions/{sid}/runs", {"content": "still blocked"}, auth=token, expect=403)
        if host_kind == "shared_service":
            # Only damage our disposable fixture, after its last successful reopen.
            registry = root / "private-registry" / "accounts.json"
            registry.write_bytes(b"{")
            with service(binary, root, mode, desktop) as broken:
                broken.call("/accounts", {"id": "recovery"}, expect=503)
                check(registry.read_bytes() == b"{", "overwrote an unreadable account registry")
                check(not (registry.parent / "recovery").exists(), "provisioned a partial account")
        print(f"{host_kind}: passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["--peer"]:
        peer()
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--binary", type=Path, required=True)
        binary = parser.parse_args().binary.resolve(strict=True)
        for entry in [("local", True, "desktop_owned"), ("local", False, "shared_service"),
                      ("remote", False, "remote_service")]:
            scenario(binary, *entry)
