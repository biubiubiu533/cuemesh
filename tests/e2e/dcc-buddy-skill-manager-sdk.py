"""Offline DCC Buddy Skill-manager integration against the cached official SDK.

The harness deliberately keeps the SDK bridge outside CueMesh's Cargo workspace.
It creates a text-only local catalog and Skill, invokes the real
dcc_mcp_sdk::marketplace::MarketplaceService in a fresh process for each
operation, and exposes the same dcc-buddy/automation-v1 manager envelope used by
CueMesh. No UI, provider, network, executable Skill content, or user profile is
consulted.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse


SKILL_NAME = "cm-offline-fixture"
VERSION = "1.2.3"
DCC = "maya"
SDK_REV = "b4a43959623d0e74b9e644834e7be4de170edea8"
PROTOCOL = "dcc-buddy/automation-v1"


def isolated_environment(root: Path, cargo_home: Path | None = None) -> dict[str, str]:
    """Return an explicit allowlist environment for a fixture child."""
    private_home = root / "home"
    private_home.mkdir(parents=True, exist_ok=True)
    values = {
        "HOME": str(private_home),
        "USERPROFILE": str(private_home),
        "APPDATA": str(private_home / "AppData"),
        "LOCALAPPDATA": str(private_home / "AppData" / "Local"),
        "TEMP": str(root / "tmp"),
        "TMP": str(root / "tmp"),
        "TMPDIR": str(root / "tmp"),
        "CUEMESH_ACCOUNTS_DIR": str(root / "accounts"),
        "CUEMESH_HOME": str(root / "cuemesh"),
        "CUEMESH_PERSONAL_DIR": str(root / "personal"),
        "CUEMESH_ARTIFACTS_DIR": str(root / "artifacts"),
        "DCC_MCP_DISABLE_DEFAULT_SKILL_PATHS": "1",
        "DCC_MCP_DISABLE_ACCUMULATED_SKILLS": "1",
        "DCC_MCP_MARKETPLACE_NO_DEFAULT_SOURCES": "1",
        "DCC_MCP_MARKETPLACE_INSTALL_ROOT": str(root / "marketplace"),
        "DCC_MCP_MARKETPLACE_SOURCES_FILE": str(root / "marketplace" / "sources.json"),
        "DCC_MCP_SKILL_PATHS": str(root / "marketplace" / DCC),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CEILING_DIRECTORIES": str(root),
        "CARGO_NET_OFFLINE": "true",
        "CARGO_INCREMENTAL": "0",
        "CARGO_BUILD_JOBS": "2",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "VX_NO_AUTO_INSTALL": "1",
        "VX_NO_UPDATE_CHECK": "1",
        "HTTP_PROXY": "http://127.0.0.1:9",
        "HTTPS_PROXY": "http://127.0.0.1:9",
        "ALL_PROXY": "http://127.0.0.1:9",
        "CARGO_HTTP_PROXY": "http://127.0.0.1:9",
        "RUSTUP_DIST_SERVER": "http://127.0.0.1:9",
        "RUSTUP_UPDATE_ROOT": "http://127.0.0.1:9",
        "PATH": str(root / "bin"),
    }
    if cargo_home is not None:
        values["CARGO_HOME"] = str(cargo_home)
    for key in (
        "HOME",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "TEMP",
        "TMP",
        "TMPDIR",
        "CUEMESH_ACCOUNTS_DIR",
        "CUEMESH_HOME",
        "CUEMESH_PERSONAL_DIR",
        "CUEMESH_ARTIFACTS_DIR",
        "DCC_MCP_MARKETPLACE_INSTALL_ROOT",
        "DCC_MCP_SKILL_PATHS",
        "PATH",
    ):
        try:
            Path(values[key]).mkdir(parents=True, exist_ok=True)
        except OSError:
            pass
    if os.name == "nt" and os.environ.get("SystemRoot"):
        values["SystemRoot"] = os.environ["SystemRoot"]
        values["WINDIR"] = os.environ.get("WINDIR", os.environ["SystemRoot"])
        values["PATH"] = str(Path(values["SystemRoot"]) / "System32")
    return values


def link_or_copy(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() or destination.is_symlink():
        return
    try:
        destination.symlink_to(source, target_is_directory=source.is_dir())
        return
    except (OSError, NotImplementedError):
        pass
    if source.is_dir():
        shutil.copytree(source, destination, dirs_exist_ok=True)
    else:
        shutil.copy2(source, destination)


def private_cargo_home(build_root: Path) -> Path:
    """Expose only the pre-existing public registry cache through a private home."""
    public = Path.home() / ".cargo" / "registry"
    if not public.is_dir():
        raise RuntimeError(f"missing pre-existing Cargo registry cache: {public}")
    private = build_root / "cargo-home"
    (private / "registry").mkdir(parents=True, exist_ok=True)
    for relative in (
        Path("registry") / "index" / "index.crates.io-1949cf8c6b5b557f",
        Path("registry") / "cache" / "index.crates.io-1949cf8c6b5b557f",
    ):
        source = Path.home() / ".cargo" / relative
        destination = private / relative
        link_or_copy(source, destination)
    return private


def render_manifest(scratch: Path, sdk_root: Path, source_path: Path) -> Path:
    manifest = scratch / "Cargo.toml"
    def toml_path(path: Path) -> str:
        return str(path.resolve()).replace("\\", "/").replace('"', '\\"')
    manifest.write_text(
        f"""[package]
name = "dcc-buddy-skill-manager-sdk-fixture"
version = "0.1.0"
edition = "2021"
publish = false

[workspace]

[dependencies]
dcc-mcp-sdk = {{ path = "{toml_path(sdk_root / "crates" / "dcc-mcp-sdk")}", default-features = false, features = ["marketplace"] }}
serde_json = "1"
tokio = {{ version = "1", features = ["macros", "rt"] }}

[[bin]]
name = "dcc-buddy-skill-manager-sdk"
path = "{toml_path(source_path)}"
""",
        encoding="utf-8",
    )
    return manifest


def run_checked(
    command: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout: int,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        command,
        cwd=cwd,
        env=env,
        text=True,
        capture_output=True,
        timeout=timeout,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    if result.returncode:
        raise RuntimeError(
            f"command failed ({result.returncode}): {' '.join(command)}\n"
            f"stdout:\n{result.stdout[-12000:]}\nstderr:\n{result.stderr[-12000:]}"
        )
    return result


def build_bridge(
    *,
    scratch: Path,
    build_root: Path,
    sdk_root: Path,
    source_path: Path,
) -> Path:
    scratch.mkdir(parents=True, exist_ok=True)
    cargo_home = private_cargo_home(build_root)
    manifest = render_manifest(scratch, sdk_root, source_path)
    env = isolated_environment(scratch, cargo_home)
    env["CARGO_TARGET_DIR"] = str(build_root)
    # VX's already-installed Rust toolchain is read-only input to this
    # optional bridge. Keeping RUSTUP_HOME explicit avoids consulting the
    # fixture HOME for a default toolchain or downloading one.
    env["RUSTUP_HOME"] = str(Path.home() / ".rustup")
    env["RUSTUP_TOOLCHAIN"] = "1.98.1-x86_64-pc-windows-msvc"
    run_checked(
        ["vx", "cargo", "generate-lockfile", "--offline", "--manifest-path", str(manifest)],
        cwd=scratch,
        env=env,
        timeout=180,
    )
    run_checked(
        [
            "vx",
            "cargo",
            "build",
            "--offline",
            "--frozen",
            "--manifest-path",
            str(manifest),
            "--release",
        ],
        cwd=scratch,
        env=env,
        timeout=900,
    )
    binary = build_root / "release" / (
        "dcc-buddy-skill-manager-sdk.exe" if os.name == "nt"
        else "dcc-buddy-skill-manager-sdk"
    )
    if not binary.is_file():
        raise RuntimeError(f"SDK bridge binary was not produced: {binary}")
    return binary


class SdkBridge:
    def __init__(self, binary: Path, root: Path, catalog_path: Path | None = None):
        self.binary = binary
        self.root = root
        self.catalog = catalog_path or (root / "catalog.json")
        self.config = root / "marketplace" / "sources.json"
        self.env = isolated_environment(root)
        self.base = {
            "marketplace_root": str(root / "marketplace"),
            "config_path": str(self.config),
            "catalog_path": str(self.catalog),
        }

    def call(self, op: str, **fields: Any) -> dict[str, Any]:
        request = {**self.base, "op": op, **fields}
        result = subprocess.run(
            [str(self.binary)],
            cwd=self.root,
            env=self.env,
            input=json.dumps(request) + "\n",
            text=True,
            capture_output=True,
            timeout=30,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        if result.returncode:
            raise RuntimeError(
                f"SDK bridge failed ({result.returncode}): {result.stderr[-4000:]}"
            )
        replies = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
        if len(replies) != 1 or not replies[0].get("ok"):
            raise RuntimeError(f"SDK bridge rejected {op}: {result.stdout} {result.stderr}")
        return replies[0]["result"]


class SkillManager:
    """A small durable automation-v1 peer backed by the real SDK bridge."""

    def __init__(self, root: Path, sdk: SdkBridge, digest: str):
        self.root = root
        self.sdk = sdk
        self.digest = digest
        self.state_path = root / "manager-state.json"
        self.lock = threading.Lock()
        self.state = self._load()
        self.install_calls = 0

    def _load(self) -> dict[str, Any]:
        if not self.state_path.is_file():
            return {"actions": {}}
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def _save(self) -> None:
        temporary = self.state_path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.state, sort_keys=True), encoding="utf-8")
        temporary.replace(self.state_path)

    @staticmethod
    def _package(request: dict[str, Any]) -> dict[str, Any]:
        package = request["package"]
        if package != {
            "source": "offline-fixture",
            "name": SKILL_NAME,
            "version": VERSION,
            "scope": "agent",
        }:
            raise ValueError("package is outside the approved fixture scope")
        return package

    def inspect(self, request: dict[str, Any]) -> dict[str, Any]:
        package = self._package(request)
        action_id = request["action_id"]
        agent_id = request["agent_id"]
        with self.lock:
            action = self.state["actions"].get(action_id)
        installed = False
        if action and action["package"] == package:
            try:
                listing = self.sdk.call("list", dcc=DCC)
                installed = any(
                    item["name"] == SKILL_NAME
                    and item.get("version") == VERSION
                    and item.get("source_url") == str(self.sdk.catalog)
                    for item in listing["packages"]
                )
            except RuntimeError:
                installed = False
        operation = action["operation"] if action else ("completed" if installed else "not_started")
        if installed:
            operation = "completed"
        available = installed and self._is_available()
        return {
            "action_id": action_id,
            "plan": {
                "agent_id": agent_id,
                "package": package,
                "sha256": self.digest,
            },
            "trusted_source": True,
            "verified": True,
            "installed": installed,
            "available_to_agent": available,
            "operation": operation,
            "evidence_ref": f"fixture-manifest-{self.digest[:12]}",
        }

    def _is_available(self) -> bool:
        verify = self.sdk.call(
            "verify",
            skill_path=str(self.root / "marketplace" / DCC / SKILL_NAME),
            name=SKILL_NAME,
            dcc=DCC,
        )
        return any(
            Path(item).name == SKILL_NAME
            for item in verify["discovered"]
        ) and verify["manifest"]["files"][0]["digest"] == f"sha256:{self.digest}"

    def install(self, request: dict[str, Any]) -> dict[str, Any]:
        package = self._package({"package": request["plan"]["package"]})
        action_id = request["action_id"]
        fingerprint = request["fingerprint"]
        with self.lock:
            action = self.state["actions"].get(action_id)
            if not action or action["fingerprint"] != fingerprint:
                raise ValueError("install fingerprint does not match inspect")
            if action["operation"] == "cancelled":
                return {"action_id": action_id, "fingerprint": fingerprint, "accepted": False}
            if action["operation"] == "completed":
                return {"action_id": action_id, "fingerprint": fingerprint, "accepted": True}
            action["operation"] = "installing"
            self._save()
            self.install_calls += 1
        self.sdk.call("install", name=SKILL_NAME, dcc=DCC)
        with self.lock:
            action["operation"] = "completed"
            self._save()
        return {"action_id": action_id, "fingerprint": fingerprint, "accepted": True}

    def cancel(self, request: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            action = self.state["actions"].get(request["action_id"])
            if not action or action["fingerprint"] != request["fingerprint"]:
                raise ValueError("cancel fingerprint does not match inspect")
            if action["operation"] != "completed":
                action["operation"] = "cancelled"
                self._save()
        return {
            "action_id": request["action_id"],
            "fingerprint": request["fingerprint"],
            "accepted": True,
        }

    def reserve(self, action_id: str, agent_id: str, package: dict[str, Any]) -> dict[str, Any]:
        plan = {"agent_id": agent_id, "package": package, "sha256": self.digest}
        fingerprint = hashlib.sha256(
            json.dumps(plan, separators=(",", ":"), sort_keys=True).encode()
        ).hexdigest()
        with self.lock:
            current = self.state["actions"].get(action_id)
            if current is None:
                self.state["actions"][action_id] = {
                    "package": package,
                    "fingerprint": fingerprint,
                    "operation": "not_started",
                }
                self._save()
        return {"plan": plan, "fingerprint": fingerprint}


class ManagerHandler(BaseHTTPRequestHandler):
    def log_message(self, *_args: Any) -> None:
        pass

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length))
        try:
            if body.get("protocol") != PROTOCOL or not body.get("nonce"):
                raise ValueError("invalid automation-v1 envelope")
            request = body["request"]
            manager: SkillManager = self.server.manager
            path = urlparse(self.path).path
            if path == "/v1/skill-manager/inspect":
                receipt = manager.inspect(request)
            elif path == "/v1/skill-manager/install":
                receipt = manager.install(request)
            elif path == "/v1/skill-manager/cancel":
                receipt = manager.cancel(request)
            else:
                self.send_error(404)
                return
            payload = {
                "protocol": PROTOCOL,
                "nonce": body["nonce"],
                "receipt": receipt,
            }
            if getattr(self.server, "lose_ack", False) and path.endswith("/install"):
                self.server.lose_ack = False
                self.send_error(502, "simulated lost install acknowledgement")
                return
            encoded = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)
        except (KeyError, TypeError, ValueError, RuntimeError) as error:
            self.send_error(502, str(error))


def request(peer: ThreadingHTTPServer, path: str, payload: dict[str, Any]) -> dict[str, Any]:
    import http.client

    connection = http.client.HTTPConnection("127.0.0.1", peer.server_port, timeout=10)
    envelope = {"protocol": PROTOCOL, "nonce": "nonce-fixed-for-test", "request": payload}
    connection.request("POST", path, json.dumps(envelope), {"Content-Type": "application/json"})
    response = connection.getresponse()
    body = response.read()
    connection.close()
    if response.status != 200:
        raise RuntimeError(f"peer returned {response.status}: {body.decode(errors='replace')}")
    return json.loads(body)["receipt"]


def run_protocol_scenario(sdk: SdkBridge, root: Path, digest: str) -> dict[str, Any]:
    manager_sdk = SdkBridge(sdk.binary, root, sdk.catalog)
    manager = SkillManager(root, manager_sdk, digest)
    peer = ThreadingHTTPServer(("127.0.0.1", 0), ManagerHandler)
    peer.manager = manager
    thread = threading.Thread(target=peer.serve_forever, daemon=True)
    thread.start()
    package = {
        "source": "offline-fixture",
        "name": SKILL_NAME,
        "version": VERSION,
        "scope": "agent",
    }
    try:
        action_id = "act-offline-fixture"
        first = manager.reserve(action_id, "agent-one", package)
        inspected = request(peer, "/v1/skill-manager/inspect", {
            "action_id": action_id,
            "agent_id": "agent-one",
            "package": package,
        })
        assert inspected["trusted_source"] and inspected["verified"]
        assert not inspected["installed"]
        assert inspected["plan"]["sha256"] == digest
        fingerprint = first["fingerprint"]
        peer.lose_ack = True
        try:
            request(peer, "/v1/skill-manager/install", {
                "action_id": action_id,
                "fingerprint": fingerprint,
                "plan": first["plan"],
                "approval": {"actor": "local-owner", "approved_at": "2026-12-27T21:00:00Z"},
            })
        except RuntimeError as error:
            assert "502" in str(error) and "lost install acknowledgement" in str(error)
        else:
            raise AssertionError("the lost-acknowledgement fence was not exercised")
        completed = request(peer, "/v1/skill-manager/inspect", {
            "action_id": action_id,
            "agent_id": "agent-one",
            "package": package,
        })
        assert completed["installed"] and completed["available_to_agent"]
        assert completed["operation"] == "completed"
        assert manager.install_calls == 1

        # New manager object and a new HTTP connection model reconnect after an
        # uncertain ACK. The durable SDK ledger proves the install is reused.
        reconnected = SkillManager(root, SdkBridge(sdk.binary, root, sdk.catalog), digest)
        peer.manager = reconnected
        recovered = request(peer, "/v1/skill-manager/inspect", {
            "action_id": action_id,
            "agent_id": "agent-one",
            "package": package,
        })
        assert recovered["installed"] and recovered["operation"] == "completed"
        duplicate = request(peer, "/v1/skill-manager/install", {
            "action_id": action_id,
            "fingerprint": fingerprint,
            "plan": first["plan"],
            "approval": {"actor": "local-owner", "approved_at": "2026-12-27T21:00:01Z"},
        })
        assert duplicate["accepted"] and reconnected.install_calls == 0

        # A separate action is cancelled before the SDK dispatch fence.
        cancelled_id = "act-cancel-before-dispatch"
        cancelled_plan = reconnected.reserve(cancelled_id, "agent-one", package)
        cancelled = request(peer, "/v1/skill-manager/cancel", {
            "action_id": cancelled_id,
            "fingerprint": cancelled_plan["fingerprint"],
        })
        assert cancelled["accepted"]
        refused = request(peer, "/v1/skill-manager/install", {
            "action_id": cancelled_id,
            "fingerprint": cancelled_plan["fingerprint"],
            "plan": cancelled_plan["plan"],
            "approval": {"actor": "local-owner", "approved_at": "2026-12-27T21:00:02Z"},
        })
        assert not refused["accepted"]
        assert reconnected.install_calls == 0

        # Independent account/root has no access to the durable ledger.
        other_root = root / "account-two"
        other_root.mkdir()
        other_bridge = SdkBridge(sdk.binary, other_root, sdk.catalog)
        other_bridge.call("sources")
        assert other_bridge.call("list", dcc=DCC)["count"] == 0
        return {
            "install_calls": manager.install_calls + reconnected.install_calls,
            "reconnect_operation": recovered["operation"],
            "cancelled_install_accepted": refused["accepted"],
            "account_two_packages": 0,
        }
    finally:
        peer.shutdown()
        peer.server_close()
        thread.join(timeout=5)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sdk-root", type=Path, default=None)
    parser.add_argument("--build-root", type=Path, default=Path("P:/codex/cuemesh-1227/build-skill-host"))
    parser.add_argument("--source", type=Path, default=Path("examples/dcc-buddy-skill-manager-sdk.rs"))
    args = parser.parse_args()
    sdk_root = args.sdk_root or Path(
        "C:/Users/hallong/.cargo/git/checkouts/dcc-mcp-core-1f126f2d96c8aea7/b4a43959623d0e74b9e644834e7be4de170edea8"
    )
    build_root = args.build_root.resolve()
    source_path = args.source.resolve()
    build_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="skill-manager-", dir=build_root) as temporary:
        root = Path(temporary)
        fixture = root / "fixture-source"
        fixture.mkdir()
        skill_md = fixture / "SKILL.md"
        content = (
            "---\n"
            f"name: {SKILL_NAME}\n"
            "description: Offline inert documentation fixture\n"
            "dcc: maya\n"
            f"version: {VERSION}\n"
            "---\n"
            "This text-only fixture documents a review checklist. It has no executable content.\n"
        )
        skill_md.write_text(content, encoding="utf-8", newline="\n")
        digest = hashlib.sha256(content.encode()).hexdigest()
        catalog = {
            "version": "1",
            "entries": [{
                "name": SKILL_NAME,
                "description": "Offline inert documentation fixture",
                "dcc": [DCC],
                "version": VERSION,
                "category": "testing",
                "policy": {"installation": "available"},
                "install": {"type": "path", "url": str(fixture)},
            }],
        }
        (root / "catalog.json").write_text(
            json.dumps(catalog, indent=2), encoding="utf-8"
        )
        binary = build_bridge(
            scratch=root / "cargo-scratch",
            build_root=build_root,
            sdk_root=sdk_root,
            source_path=source_path,
        )
        sdk = SdkBridge(binary, root)
        sources = sdk.call("sources")
        assert len(sources["sources"]) == 1
        assert sources["sources"][0]["url"] == str(root / "catalog.json")
        assert sources["sources"][0]["origin"] == "config"
        inspected = sdk.call("inspect", name=SKILL_NAME, dcc=DCC)
        assert inspected["entry"]["version"] == VERSION
        assert inspected["source"]["url"] == str(root / "catalog.json")
        assert inspected["source"]["origin"] == "explicit"
        installed = sdk.call("install", name=SKILL_NAME, dcc=DCC)
        assert installed["source"]["url"] == str(root / "catalog.json")
        assert installed["source"]["origin"] == "explicit"
        assert installed["version"] == VERSION
        assert installed["install_type"] == "path"
        assert installed["reload_required"] is True
        assert installed["activation"] == "skill_reload"
        installed_path = Path(installed["path"])
        assert installed_path.is_dir()
        assert [item.name for item in installed_path.iterdir()] == ["SKILL.md"]
        assert (installed_path / "SKILL.md").read_bytes() == skill_md.read_bytes()
        listing = sdk.call("list", dcc=DCC)
        assert listing["count"] == 1
        package = listing["packages"][0]
        assert package["source_url"] == str(root / "catalog.json")
        assert package["version"] == VERSION
        assert package["install_type"] == "path"
        assert package["install_url"] == str(fixture)
        verification = sdk.call(
            "verify", skill_path=str(installed_path), name=SKILL_NAME, dcc=DCC
        )
        assert len(verification["search_paths"]) == 1
        assert Path(verification["discovered"][0]) == installed_path
        assert verification["manifest"]["frontmatter"] == {
            "name": SKILL_NAME,
            "description": "Offline inert documentation fixture",
            "dcc": DCC,
            "version": VERSION,
        }
        assert verification["manifest"]["files"] == [{
            "uri": f"skill://{SKILL_NAME}/SKILL.md",
            "digest": f"sha256:{digest}",
            "size": len(content.encode()),
            "relative_path": "SKILL.md",
        }]
        try:
            sdk.call("install", name=SKILL_NAME, dcc=DCC)
        except RuntimeError as error:
            assert "already installed" in str(error).lower()
        else:
            raise AssertionError("the official SDK accepted a duplicate install")
        evidence = run_protocol_scenario(sdk, root / "manager", digest)
        print(json.dumps({
            "status": "PASS",
            "sdk_revision": SDK_REV,
            "skill": SKILL_NAME,
            "version": VERSION,
            "sha256": digest,
            "source": str(root / "catalog.json"),
            "installed_path": str(installed_path),
            "manager": evidence,
            "network": "disabled by offline Cargo and dead-loopback proxy",
            "execution": "SKILL.md is text-only and was never executed",
        }, sort_keys=True))


if __name__ == "__main__":
    main()
