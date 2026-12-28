#!/usr/bin/env python3
"""Check intra-crate layer boundaries inside crates/cuemesh-server/src.

This checker enforces the declared layer assignments and dependency rules for
every top-level module in crates/cuemesh-server/src/lib.rs.

Rules enforced:
- Every top-level `mod` declaration in lib.rs must have an explicit layer:
  `core`, `adapter`, `shared`, `assembly`, or `test`.
- Undeclared `core -> adapter` edges fail.
- Undeclared `adapter -> adapter` edges fail.
- Baseline exceptions are exact `(source_module, target_module)` pairs with no
  wildcards. Stale exception entries that no longer exist in production code
  are also flagged so the baseline only shrinks over time.

Keep this script Python 3.7+ compatible and stdlib-only.
"""
from __future__ import annotations

import pathlib
import re
import sys
from typing import Dict, FrozenSet, List, Optional, Set, Tuple

ROOT = pathlib.Path(__file__).resolve().parents[1]
SERVER_SRC = ROOT / "crates" / "cuemesh-server" / "src"

VALID_LAYERS: FrozenSet[str] = frozenset(
    ("core", "adapter", "shared", "assembly", "test")
)

# Explicit classification of every top-level `mod` in crates/cuemesh-server/src/lib.rs.
# Total: 99 modules (25 core, 39 adapter, 32 shared/assembly, 3 test).
MODULE_LAYERS: Dict[str, str] = {
    # Test-only top-level modules (3)
    "node_contract_tests": "test",
    "runtime_fallback_tests": "test",
    "steer_tests": "test",
    # Scheduling core and policy modules (25)
    "admission": "core",
    "handoff": "core",
    "quotas": "core",
    "rate_limit_hold": "core",
    "run_approvals": "core",
    "run_control": "core",
    "run_options": "core",
    "runtime_fallback": "core",
    "runtime_options": "core",
    "runtime_policy": "core",
    "runtime_registry": "core",
    "scheduler": "core",
    "session_provenance": "core",
    "session_runtime": "core",
    "steer": "core",
    "subagents": "core",
    "task_checkpoints": "core",
    "task_workspace": "core",
    "turn_admission": "core",
    "turn_timeouts": "core",
    "user_schedules": "core",
    "user_tasks": "core",
    "work": "core",
    "workflows": "core",
    "worktree_reclaim": "core",
    # Concrete runtime, DCC, channel, and integration adapter modules (39)
    "audio": "adapter",
    "automation_mcp": "adapter",
    "bots": "adapter",
    "codebuddy_acp": "adapter",
    "codex_app_server": "adapter",
    "coding_run": "adapter",
    "dcc_context": "adapter",
    "execution_nodes": "adapter",
    "external_import": "adapter",
    "external_sessions": "adapter",
    "external_wakes": "adapter",
    "feishu": "adapter",
    "gateway": "adapter",
    "harness_runtime": "adapter",
    "hotspot_read_state": "adapter",
    "integrations": "adapter",
    "live_call": "adapter",
    "local_recall": "adapter",
    "mcp_apps": "adapter",
    "mcp_skills": "adapter",
    "memory_provider": "adapter",
    "model_api": "adapter",
    "multica_feed": "adapter",
    "notification": "adapter",
    "openmausbot": "adapter",
    "personal": "adapter",
    "pi_rpc": "adapter",
    "plugins": "adapter",
    "relay": "adapter",
    "runtime_discovery": "adapter",
    "runtime_mcp": "adapter",
    "studio": "adapter",
    "studio_mcp": "adapter",
    "super_agent": "adapter",
    "super_agent_mcp": "adapter",
    "superagent": "adapter",
    "surface_bridge": "adapter",
    "web_chat": "adapter",
    "work_trackers": "adapter",
    # Shared infrastructure and assembly-support modules (32)
    "accounts": "shared",
    "agent_env": "shared",
    "artifacts": "shared",
    "backups": "shared",
    "collaboration": "shared",
    "command_receipts": "shared",
    "companion": "shared",
    "context_budget": "shared",
    "context_recall": "shared",
    "conversations": "shared",
    "custom_agents": "shared",
    "deployment": "shared",
    "evolution_engine": "shared",
    "federation": "shared",
    "identity": "shared",
    "images": "shared",
    "inbox": "shared",
    "isolation": "shared",
    "issues": "shared",
    "leader_recall": "shared",
    "library": "shared",
    "live_updates": "shared",
    "manifest_changes": "shared",
    "plugin_capability": "shared",
    "resource_access": "shared",
    "settings": "shared",
    "stream_privacy": "shared",
    "subscriptions": "shared",
    "sync": "shared",
    "thread_recall": "shared",
    "tool_activity": "shared",
    "tool_output_preview": "shared",
}

# Exact baseline exceptions frozen from main @ 5f3c0fe. No wildcards allowed.
# Every entry is (source_module, target_module).
DECLARED_EXCEPTIONS: FrozenSet[Tuple[str, str]] = frozenset(
    (
        ("automation_mcp", "external_sessions"),  # adapter -> adapter
        ("automation_mcp", "multica_feed"),  # adapter -> adapter
        ("automation_mcp", "notification"),  # adapter -> adapter
        ("automation_mcp", "personal"),  # adapter -> adapter
        ("automation_mcp", "plugins"),  # adapter -> adapter
        ("automation_mcp", "surface_bridge"),  # adapter -> adapter
        ("codex_app_server", "automation_mcp"),  # adapter -> adapter
        ("codex_app_server", "plugins"),  # adapter -> adapter
        ("coding_run", "codex_app_server"),  # adapter -> adapter
        ("coding_run", "model_api"),  # adapter -> adapter
        ("execution_nodes", "plugins"),  # adapter -> adapter
        ("execution_nodes", "relay"),  # adapter -> adapter
        ("external_import", "personal"),  # adapter -> adapter
        ("external_sessions", "codex_app_server"),  # adapter -> adapter
        ("external_sessions", "external_import"),  # adapter -> adapter
        ("external_sessions", "model_api"),  # adapter -> adapter
        ("external_sessions", "openmausbot"),  # adapter -> adapter
        ("external_sessions", "runtime_discovery"),  # adapter -> adapter
        ("gateway", "external_sessions"),  # adapter -> adapter
        ("gateway", "model_api"),  # adapter -> adapter
        ("gateway", "multica_feed"),  # adapter -> adapter
        ("gateway", "personal"),  # adapter -> adapter
        ("gateway", "work_trackers"),  # adapter -> adapter
        ("hotspot_read_state", "surface_bridge"),  # adapter -> adapter
        ("integrations", "multica_feed"),  # adapter -> adapter
        ("integrations", "openmausbot"),  # adapter -> adapter
        ("live_call", "model_api"),  # adapter -> adapter
        ("live_call", "personal"),  # adapter -> adapter
        ("live_call", "runtime_discovery"),  # adapter -> adapter
        ("mcp_apps", "plugins"),  # adapter -> adapter
        ("mcp_apps", "web_chat"),  # adapter -> adapter
        ("mcp_skills", "superagent"),  # adapter -> adapter
        ("memory_provider", "gateway"),  # adapter -> adapter
        ("memory_provider", "model_api"),  # adapter -> adapter
        ("memory_provider", "personal"),  # adapter -> adapter
        ("model_api", "personal"),  # adapter -> adapter
        ("openmausbot", "model_api"),  # adapter -> adapter
        ("openmausbot", "runtime_discovery"),  # adapter -> adapter
        ("personal", "automation_mcp"),  # adapter -> adapter
        ("personal", "memory_provider"),  # adapter -> adapter
        ("personal", "relay"),  # adapter -> adapter
        ("pi_rpc", "runtime_discovery"),  # adapter -> adapter
        ("plugins", "model_api"),  # adapter -> adapter
        ("rate_limit_hold", "runtime_discovery"),  # core -> adapter
        ("relay", "execution_nodes"),  # adapter -> adapter
        ("relay", "personal"),  # adapter -> adapter
        ("run_approvals", "dcc_context"),  # core -> adapter
        ("run_options", "codex_app_server"),  # core -> adapter
        ("run_options", "pi_rpc"),  # core -> adapter
        ("run_options", "runtime_discovery"),  # core -> adapter
        ("runtime_discovery", "openmausbot"),  # adapter -> adapter
        ("runtime_discovery", "pi_rpc"),  # adapter -> adapter
        ("runtime_mcp", "plugins"),  # adapter -> adapter
        ("runtime_options", "codebuddy_acp"),  # core -> adapter
        ("runtime_options", "codex_app_server"),  # core -> adapter
        ("runtime_policy", "codex_app_server"),  # core -> adapter
        ("scheduler", "bots"),  # core -> adapter
        ("scheduler", "external_wakes"),  # core -> adapter
        ("scheduler", "personal"),  # core -> adapter
        ("session_runtime", "codex_app_server"),  # core -> adapter
        ("session_runtime", "pi_rpc"),  # core -> adapter
        ("session_runtime", "runtime_discovery"),  # core -> adapter
        ("steer", "codex_app_server"),  # core -> adapter
        ("steer", "model_api"),  # core -> adapter
        ("steer", "pi_rpc"),  # core -> adapter
        ("studio_mcp", "studio"),  # adapter -> adapter
        ("subagents", "codex_app_server"),  # core -> adapter
        ("subagents", "personal"),  # core -> adapter
        ("subagents", "superagent"),  # core -> adapter
        ("super_agent", "gateway"),  # adapter -> adapter
        ("super_agent", "memory_provider"),  # adapter -> adapter
        ("super_agent_mcp", "mcp_skills"),  # adapter -> adapter
        ("super_agent_mcp", "superagent"),  # adapter -> adapter
        ("super_agent_mcp", "work_trackers"),  # adapter -> adapter
        ("superagent", "mcp_skills"),  # adapter -> adapter
        ("superagent", "work_trackers"),  # adapter -> adapter
        ("surface_bridge", "hotspot_read_state"),  # adapter -> adapter
        ("surface_bridge", "superagent"),  # adapter -> adapter
        ("task_workspace", "automation_mcp"),  # core -> adapter
        ("task_workspace", "coding_run"),  # core -> adapter
        ("task_workspace", "execution_nodes"),  # core -> adapter
        ("user_schedules", "automation_mcp"),  # core -> adapter
        ("user_schedules", "personal"),  # core -> adapter
        ("work", "bots"),  # core -> adapter
        ("work_trackers", "model_api"),  # adapter -> adapter
        ("work_trackers", "superagent"),  # adapter -> adapter
    )
)

_IDENT_RE = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)")
_MOD_DECL_RE = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+([a-zA-Z0-9_]+)\s*;", re.M)
_CFG_TEST_RE = re.compile(r"#\[\s*cfg\s*\(\s*test\s*\)\s*\]")
_SUPER_GLOB_RE = re.compile(r"\buse\s+super\s*::\s*\*\s*;")
_CRATE_PREFIX_RE = re.compile(r"\bcrate\s*::\s*")
_SUPER_PREFIX_RE = re.compile(r"(?<!super::)\bsuper\s*::\s*")
_SUPER_SUPER_PREFIX_RE = re.compile(r"(?<!super::)\bsuper\s*::\s*super\s*::\s*")
_UNQUALIFIED_MOD_PATH_RE = re.compile(r"(?<![A-Za-z0-9_:.])([a-zA-Z_][a-zA-Z0-9_]*)\s*::")


def strip_comments_and_strings(src: str) -> str:
    """Replace Rust comments, strings, and char literals while preserving lines."""
    out: List[str] = []
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if src[i] == "/" and i + 1 < n and src[i + 1] == "*":
                    depth += 1
                    i += 2
                elif src[i] == "*" and i + 1 < n and src[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    if src[i] == "\n":
                        out.append("\n")
                    i += 1
            out.append(" ")
            continue
        if (
            (c == "r" or (c == "b" and i + 1 < n and src[i + 1] == "r"))
            and (i == 0 or not (src[i - 1].isalnum() or src[i - 1] == "_"))
        ):
            j = i + (2 if c == "b" else 1)
            hashes = 0
            while j < n and src[j] == "#":
                hashes += 1
                j += 1
            if j < n and src[j] == '"':
                end_pat = '"' + ("#" * hashes)
                j += 1
                pos = src.find(end_pat, j)
                if pos == -1:
                    break
                out.append('""')
                out.extend("\n" for _ in range(src[j:pos].count("\n")))
                i = pos + len(end_pat)
                continue
        if c == '"':
            i += 1
            while i < n:
                if src[i] == "\\":
                    i += 2
                    continue
                if src[i] == "\n":
                    out.append("\n")
                if src[i] == '"':
                    i += 1
                    break
                i += 1
            out.append('""')
            continue
        if c == "'" and i + 1 < n:
            if src[i + 1] == "\\":
                j = i + 2
                while j < n and src[j] != "'" and src[j] != "\n":
                    j += 1
                if j < n and src[j] == "'":
                    out.append("' '")
                    i = j + 1
                    continue
            elif i + 2 < n and src[i + 2] == "'" and src[i + 1] != "'":
                out.append("' '")
                i += 3
                continue
        out.append(c)
        i += 1
    return "".join(out)


def strip_cfg_test_items(code: str) -> str:
    """Remove items annotated with #[cfg(test)] from comment-stripped Rust code."""
    out: List[str] = []
    i = 0
    n = len(code)
    while i < n:
        match = _CFG_TEST_RE.search(code, i)
        if not match:
            out.append(code[i:])
            break
        out.append(code[i : match.start()])
        j = match.end()
        while j < n:
            while j < n and code[j].isspace():
                j += 1
            if code.startswith("#[", j):
                depth = 0
                while j < n:
                    if code[j] == "[":
                        depth += 1
                    elif code[j] == "]":
                        depth -= 1
                        if depth == 0:
                            j += 1
                            break
                    j += 1
            else:
                break
        while j < n:
            if code[j] == ";":
                j += 1
                break
            if code[j] == "{":
                depth = 1
                j += 1
                while j < n and depth > 0:
                    if code[j] == "{":
                        depth += 1
                    elif code[j] == "}":
                        depth -= 1
                    j += 1
                break
            j += 1
        i = j
    return "".join(out)


def extract_use_targets(code: str, prefix_re: "re.Pattern[str]") -> Set[str]:
    """Extract first path segments following a module prefix, including braces."""
    found: Set[str] = set()
    n = len(code)
    for match in prefix_re.finditer(code):
        j = match.end()
        while j < n and code[j].isspace():
            j += 1
        if j < n and code[j] == "{":
            depth = 1
            k = j + 1
            while k < n and depth > 0:
                if code[k] == "{":
                    depth += 1
                elif code[k] == "}":
                    depth -= 1
                k += 1
            group = code[j + 1 : k - 1]
            group_depth = 0
            start = 0
            for idx, ch in enumerate(group + ","):
                if ch == "{":
                    group_depth += 1
                elif ch == "}":
                    group_depth -= 1
                elif ch == "," and group_depth == 0:
                    item = group[start:idx].strip()
                    start = idx + 1
                    seg = _IDENT_RE.match(item)
                    if seg and seg.group(1) != "self":
                        found.add(seg.group(1))
        else:
            seg = _IDENT_RE.match(code[j:])
            if seg:
                found.add(seg.group(1))
    return found


def parse_lib_modules(lib_path: pathlib.Path) -> Tuple[Set[str], Set[str]]:
    """Return (all_top_modules, cfg_test_modules) declared in lib.rs."""
    raw = lib_path.read_text(encoding="utf-8")
    stripped = strip_comments_and_strings(raw)
    all_mods = set(_MOD_DECL_RE.findall(stripped))
    prod_stripped = strip_cfg_test_items(stripped)
    prod_mods = set(_MOD_DECL_RE.findall(prod_stripped))
    test_mods = all_mods - prod_mods
    return all_mods, test_mods


def is_test_only_file(rel_parts: Tuple[str, ...]) -> bool:
    """Return True if a file path under a module directory is test-only."""
    if "tests" in rel_parts:
        return True
    name = rel_parts[-1]
    return name == "tests.rs" or name.endswith("_tests.rs") or name.endswith("_test.rs")


def scan_module_edges(
    src_root: pathlib.Path,
    all_mods: Set[str],
    test_mods: Set[str],
) -> Tuple[Dict[str, Set[str]], int]:
    """Scan production files and return ({src_mod: {dst_mod, ...}}, super_glob_count)."""
    edges: Dict[str, Set[str]] = {}
    super_glob_count = 0
    prod_mods = sorted(all_mods - test_mods)
    for mod in prod_mods:
        files: List[Tuple[pathlib.Path, int]] = []
        mod_file = src_root / "{0}.rs".format(mod)
        mod_dir = src_root / mod
        if mod_file.is_file():
            files.append((mod_file, 1))
        if mod_dir.is_dir():
            for path in sorted(mod_dir.rglob("*.rs")):
                rel_parts = path.relative_to(mod_dir).parts
                if is_test_only_file(rel_parts):
                    continue
                depth = len(rel_parts) + (0 if rel_parts[-1] == "mod.rs" else 1)
                files.append((path, depth))
        mod_edges: Set[str] = set()
        for path, depth in files:
            raw = path.read_text(encoding="utf-8")
            code = strip_cfg_test_items(strip_comments_and_strings(raw))
            has_super_glob = bool(_SUPER_GLOB_RE.search(code))
            if has_super_glob:
                super_glob_count += 1
            targets = extract_use_targets(code, _CRATE_PREFIX_RE)
            if depth == 1:
                targets |= extract_use_targets(code, _SUPER_PREFIX_RE)
                if has_super_glob:
                    # With `use super::*;` at crate root depth, unqualified
                    # `<mod>::item` paths resolve to sibling top-level modules.
                    for seg in _UNQUALIFIED_MOD_PATH_RE.findall(code):
                        if seg in all_mods:
                            targets.add(seg)
            elif depth == 2:
                targets |= extract_use_targets(code, _SUPER_SUPER_PREFIX_RE)
            for target in targets:
                if target in all_mods and target != mod and target not in test_mods:
                    mod_edges.add(target)
        edges[mod] = mod_edges
    return edges, super_glob_count


def forbidden_edges(
    edges: Dict[str, Set[str]],
    module_layers: Dict[str, str],
) -> Set[Tuple[str, str]]:
    """Return all (src, dst) edges that violate core->adapter or adapter->adapter."""
    violations: Set[Tuple[str, str]] = set()
    for src, targets in edges.items():
        src_layer = module_layers.get(src)
        if src_layer not in ("core", "adapter"):
            continue
        for dst in targets:
            dst_layer = module_layers.get(dst)
            if src_layer == "core" and dst_layer == "adapter":
                violations.add((src, dst))
            elif src_layer == "adapter" and dst_layer == "adapter":
                violations.add((src, dst))
    return violations


def layer_violations(
    src_root: pathlib.Path = SERVER_SRC,
    module_layers: Optional[Dict[str, str]] = None,
    declared_exceptions: Optional[FrozenSet[Tuple[str, str]]] = None,
    check_stale: bool = True,
) -> List[str]:
    """Return explicit layer boundary violation messages."""
    layers = MODULE_LAYERS if module_layers is None else module_layers
    exceptions = DECLARED_EXCEPTIONS if declared_exceptions is None else declared_exceptions
    problems: List[str] = []

    for mod, layer in sorted(layers.items()):
        if layer not in VALID_LAYERS:
            problems.append("invalid layer {0!r} for module {1}".format(layer, mod))

    for src, dst in sorted(exceptions):
        if "*" in src or "*" in dst:
            problems.append(
                "wildcard exception ({0}, {1}) is forbidden".format(src, dst)
            )

    all_mods, test_mods = parse_lib_modules(src_root / "lib.rs")
    for mod in sorted(all_mods):
        if mod not in layers:
            problems.append(
                "{0}: top-level module needs an explicit layer assignment".format(mod)
            )

    edges, _ = scan_module_edges(src_root, all_mods, test_mods)
    actual_forbidden = forbidden_edges(edges, layers)

    for src, dst in sorted(actual_forbidden - exceptions):
        problems.append(
            "undeclared {0} -> {1} edge: {2} -> {3}".format(
                layers[src], layers[dst], src, dst
            )
        )

    if check_stale:
        for src, dst in sorted(exceptions - actual_forbidden):
            problems.append(
                "stale declared exception: {0} -> {1} (remove it from DECLARED_EXCEPTIONS)".format(
                    src, dst
                )
            )

    return problems


def main(argv: Optional[List[str]] = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--print-edges" in args:
        all_mods, test_mods = parse_lib_modules(SERVER_SRC / "lib.rs")
        edges, super_glob_count = scan_module_edges(SERVER_SRC, all_mods, test_mods)
        bad = forbidden_edges(edges, MODULE_LAYERS)
        print("top_mods={0} test_mods={1} super_glob_prod_files={2}".format(
            len(all_mods), len(test_mods), super_glob_count
        ))
        print("forbidden_edges={0}".format(len(bad)))
        for src, dst in sorted(bad):
            print("    ({0!r}, {1!r}),  # {2} -> {3}".format(
                src, dst, MODULE_LAYERS[src], MODULE_LAYERS[dst]
            ))
        return 0

    problems = layer_violations()
    if problems:
        for problem in problems:
            print("server layer boundary: {0}".format(problem), file=sys.stderr)
        return 1
    print(
        "server layer boundaries: ok ({0} modules, {1} declared baseline exceptions)".format(
            len(MODULE_LAYERS), len(DECLARED_EXCEPTIONS)
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
