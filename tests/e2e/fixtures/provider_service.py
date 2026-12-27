"""Isolated, headless process fixtures for the provider contracts."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "python"))
from cuemesh import CueMeshClient  # noqa: E402

FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)
HOST = "127.0.0.1"
TIMEOUT = 90


def isolated_env(root):
    env = {k: os.environ[k] for k in ("SystemRoot", "WINDIR", "COMSPEC", "PATHEXT") if k in os.environ}
    env.update({k: str(root) for k in ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA",
                                       "TEMP", "TMP", "TMPDIR", "XDG_CACHE_HOME")})
    # CUEMESH_HOME alone does not redirect older CLIs' account registry.
    env.update(CUEMESH_HOME=str(root), CUEMESH_ACCOUNTS_DIR=str(root / "accounts"),
               CUEMESH_PERSONAL_DIR=str(root / "personal"), CUEMESH_ARTIFACTS_DIR=str(root / "artifacts"),
               NO_PROXY="*", PATH=str(Path(sys.executable).parent), CUEMESH_AUTO_UPGRADE="off",
               CUEMESH_DCC_MCP_URL="http://127.0.0.1:1", CUEMESH_WEB_ENABLED="false",
               PYTHON_DOTENV_DISABLED="1", TOKIO_WORKER_THREADS="2", RAYON_NUM_THREADS="1")
    return env


@contextmanager
def child(command, cwd, env):
    # Keep the control pipe separate from logs. Never put a token in argv.
    with subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.PIPE,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                          creationflags=FLAGS) as proc:
        try:
            yield proc
        finally:
            proc.stdin.close()
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)


def ready(proc, predicate):
    deadline = time.monotonic() + TIMEOUT
    while proc.poll() is None and time.monotonic() < deadline:
        if result := predicate():
            return result
        time.sleep(0.1)
    raise RuntimeError(f"fixture failed to become ready (exit {proc.poll()})")


def client(owner, token):
    return CueMeshClient(owner.base_url, token=token, timeout=TIMEOUT)


@contextmanager
def service(binary, root, manifest, mode="local", **secrets_env):
    """Re-enter with the same root to reopen the same accounts and store."""
    manifests = root / "manifests"
    manifests.mkdir(exist_ok=True)
    (manifests / "cuemesh.json").write_text(json.dumps({
        "apiVersion": "cuemesh.dev/v1", "kind": "Team",
        "metadata": {"name": "provider-contract"}, **manifest,
    }), encoding="utf-8")
    env = isolated_env(root)
    env.update(CUEMESH_TOKEN=secrets.token_hex(32),
               CUEMESH_DATABASE_URL=str(root / "main.db"), **secrets_env)
    endpoint = root / "run/cuemesh.endpoint.json"
    endpoint.unlink(missing_ok=True)
    with child([binary, "serve", "--mode", mode, "--dir", manifests, "--bind", HOST + ":0"],
               root, env) as proc:
        def address():
            try:
                raw = endpoint.read_text(encoding="utf-8")
            except FileNotFoundError:
                return None
            except PermissionError:
                # On Windows the publishing writer can still hold the file
                # exclusively when the directory entry first becomes visible.
                if os.name != "nt":
                    raise
                return None
            info = json.loads(raw)
            host, port = info["bind"].rsplit(":", 1)
            if info["pid"] != proc.pid or host != HOST or not 0 < int(port) <= 65535:
                raise RuntimeError("unexpected service endpoint")
            return "http://" + info["bind"]

        yield CueMeshClient(ready(proc, address), token=env["CUEMESH_TOKEN"], timeout=TIMEOUT)


def stdio_call(binary, root, caller, tool, arguments):
    """An independent MCP client using the shipping stdio-to-HTTP bridge."""
    requests = [
        {"id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26",
         "clientInfo": {"name": "contract", "version": "1"}, "capabilities": {}}},
        {"method": "notifications/initialized"},
        {"id": 2, "method": "tools/list"},
        {"id": 3, "method": "tools/call", "params": {"name": tool, "arguments": arguments}},
    ]
    wire = "".join(json.dumps({"jsonrpc": "2.0", **r}) + "\n" for r in requests)
    with tempfile.TemporaryDirectory(dir=root, prefix="mcp client ") as private:
        env = isolated_env(Path(private))
        env.update(CUEMESH_TOKEN=caller.token, CUEMESH_MCP_URL=caller.base_url.rstrip("/") + "/mcp")
        result = subprocess.run([binary, "mcp", "--mode", "legacy"], cwd=private, env=env,
                                creationflags=FLAGS, check=True, timeout=TIMEOUT,
                                input=wire, capture_output=True, encoding="utf-8")
    replies = [json.loads(line) for line in result.stdout.splitlines()]
    if ([r.get("id") for r in replies] != [1, 2, 3] or "result" not in replies[0]
            or tool not in {t["name"] for t in replies[1]["result"]["tools"]}):
        raise RuntimeError("MCP initialization or discovery failed")
    return replies[2]["result"]
