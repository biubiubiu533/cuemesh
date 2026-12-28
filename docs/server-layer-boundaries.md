# Server Layer Boundaries (`crates/cuemesh-server`)

This document defines the intra-crate layer boundaries for `crates/cuemesh-server/src`, complementing the workspace-level crate boundaries enforced by `scripts/check_crate_boundaries.py`.

## Goal

Keep the scheduling core independent of concrete runtimes, DCC adapters, and delivery channels. New dependencies must move through explicit seams or the `assembly` composition root (`lib.rs`) instead of adding direct `core -> adapter` or `adapter -> adapter` edges.

## Enforcement

```sh
vx python -m unittest tests.test_server_layers -v
vx python scripts/check_server_layers.py
```

The checker is stdlib-only and Python 3.7+ compatible. It runs in the `static` job of `.github/workflows/quality-gates.yml` via `just check-server-layers`.

It enforces:

1. Every top-level `mod` declaration in `crates/cuemesh-server/src/lib.rs` has an explicit layer assignment (`core`, `adapter`, `shared`, `assembly`, or `test`).
2. No undeclared `core -> adapter` edge may be introduced.
3. No undeclared `adapter -> adapter` edge may be introduced.
4. Exceptions are exact `(source_module, target_module)` pairs with no wildcards.
5. Stale exception entries are flagged so the baseline only shrinks over time.

## Layer Definitions

| Layer | Responsibility |
| --- | --- |
| `core` | Scheduling, admission, leases, timeouts, fallback/policy, runtime options/registry, approvals, steering, checkpoints, workspaces, workflows, and task lifecycle. |
| `adapter` | Concrete runtimes, DCC bridges, external session providers, channels, MCP servers, model APIs, trackers, notification sinks, and UI bridges. |
| `shared` | Cross-cutting infrastructure and assembly-support modules used by both core and adapters (accounts, artifacts, conversations, settings, sync, privacy, recall, etc.). |
| `assembly` | Composition root (`lib.rs`) that wires concrete adapters into core orchestration. |
| `test` | `#[cfg(test)]` top-level test modules. |

## Implicit `use super::*;` Caveat

On baseline commit `5f3c0fe`, 111 production files detected by the checker still contain `use super::*;` (113 total including files scanned by broader text grep). Because `crates/cuemesh-server/src/lib.rs` also contains the glob import `use conversations::*;`, modules such as `scheduler.rs` implicitly gain access to `conversations::execute_task` without an explicit `crate::conversations::execute_task` path.

The checker resolves unqualified `<module>::item` paths inside depth-1 production files that contain `use super::*;` so direct sibling calls (for example `personal::tick_scheduler`) are captured accurately. Removing `use super::*;` and replacing implicit glob re-exports with explicit imports is deferred to later slices.

## Top-Level Module Classification (101 modules)

- **`test` (3)**: `node_contract_tests`, `runtime_fallback_tests`, `steer_tests`
- **`core` (26)**: `admission`, `engine_selection`, `handoff`, `quotas`, `rate_limit_hold`, `run_approvals`, `run_control`, `run_options`, `runtime_fallback`, `runtime_options`, `runtime_policy`, `runtime_registry`, `scheduler`, `session_provenance`, `session_runtime`, `steer`, `subagents`, `task_checkpoints`, `task_workspace`, `turn_admission`, `turn_timeouts`, `user_schedules`, `user_tasks`, `work`, `workflows`, `worktree_reclaim`
- **`adapter` (40)**: `audio`, `automation_mcp`, `bots`, `codebuddy_acp`, `codex_app_server`, `coding_run`, `dcc_context`, `engine_delivery`, `execution_nodes`, `external_import`, `external_sessions`, `external_wakes`, `feishu`, `gateway`, `harness_runtime`, `hotspot_read_state`, `integrations`, `live_call`, `local_recall`, `mcp_apps`, `mcp_skills`, `memory_provider`, `model_api`, `multica_feed`, `notification`, `openmausbot`, `personal`, `pi_rpc`, `plugins`, `relay`, `runtime_discovery`, `runtime_mcp`, `studio`, `studio_mcp`, `super_agent`, `super_agent_mcp`, `superagent`, `surface_bridge`, `web_chat`, `work_trackers`
- **`shared` (32)**: `accounts`, `agent_env`, `artifacts`, `backups`, `collaboration`, `command_receipts`, `companion`, `context_budget`, `context_recall`, `conversations`, `custom_agents`, `deployment`, `evolution_engine`, `federation`, `identity`, `images`, `inbox`, `isolation`, `issues`, `leader_recall`, `library`, `live_updates`, `manifest_changes`, `plugin_capability`, `resource_access`, `settings`, `stream_privacy`, `subscriptions`, `sync`, `thread_recall`, `tool_activity`, `tool_output_preview`

## Declared Baseline Exceptions (`main` @ `5f3c0fe`)

These 87 exact `(source, target)` edges already exist on `main` and are frozen here so Slice 1 does not bundle a wide refactor. When removing an edge, delete its entry from `DECLARED_EXCEPTIONS` in `scripts/check_server_layers.py` and from this list in the same PR.

### `core -> adapter` (26)

- `rate_limit_hold` -> `runtime_discovery`
- `run_approvals` -> `dcc_context`
- `run_options` -> `codex_app_server`, `pi_rpc`, `runtime_discovery`
- `runtime_options` -> `codebuddy_acp`, `codex_app_server`
- `runtime_policy` -> `codex_app_server`
- `scheduler` -> `bots`, `external_wakes`, `personal`
- `session_runtime` -> `codex_app_server`, `pi_rpc`, `runtime_discovery`
- `steer` -> `codex_app_server`, `model_api`, `pi_rpc`
- `subagents` -> `codex_app_server`, `personal`, `superagent`
- `task_workspace` -> `automation_mcp`, `coding_run`, `execution_nodes`
- `user_schedules` -> `automation_mcp`, `personal`
- `work` -> `bots`

### `adapter -> adapter` (61)

- `automation_mcp` -> `external_sessions`, `external_wakes`, `multica_feed`, `notification`, `personal`, `plugins`, `surface_bridge`
- `codex_app_server` -> `automation_mcp`, `plugins`
- `coding_run` -> `codex_app_server`, `model_api`
- `execution_nodes` -> `plugins`, `relay`
- `external_import` -> `personal`
- `external_sessions` -> `codex_app_server`, `external_import`, `model_api`, `openmausbot`, `runtime_discovery`
- `gateway` -> `external_sessions`, `model_api`, `multica_feed`, `personal`, `work_trackers`
- `hotspot_read_state` -> `surface_bridge`
- `integrations` -> `multica_feed`, `openmausbot`
- `live_call` -> `model_api`, `personal`, `runtime_discovery`
- `mcp_apps` -> `plugins`, `web_chat`
- `mcp_skills` -> `superagent`
- `memory_provider` -> `gateway`, `model_api`, `personal`
- `model_api` -> `personal`
- `openmausbot` -> `model_api`, `runtime_discovery`
- `personal` -> `automation_mcp`, `memory_provider`, `relay`
- `pi_rpc` -> `runtime_discovery`
- `plugins` -> `model_api`
- `relay` -> `execution_nodes`, `personal`
- `runtime_discovery` -> `openmausbot`, `pi_rpc`
- `runtime_mcp` -> `plugins`
- `studio_mcp` -> `studio`
- `super_agent` -> `gateway`, `memory_provider`
- `super_agent_mcp` -> `mcp_skills`, `superagent`, `work_trackers`
- `superagent` -> `mcp_skills`, `work_trackers`
- `surface_bridge` -> `hotspot_read_state`, `superagent`
- `work_trackers` -> `model_api`, `superagent`

## Retiring Exceptions

Future slices should retire exceptions one seam at a time—starting with `scheduler`, `runtime_policy`, `steer`, and `run_approvals`—without changing live runtime protocols or SQLite/PostgreSQL storage contracts. Each removal removes the matching entry from `DECLARED_EXCEPTIONS` in `scripts/check_server_layers.py`.
