# Run admission, runtime homes and resource access

A CueMesh worker admits a run under the service's explicit startup mode and
authenticated account. The scheduler persists a snapshot for each admitted
runtime in the task transaction. Each claim references its own snapshot by
runtime and lease generation. Retries and fallback do not edit earlier
receipts. This uses the existing account store and its revision checks.

## Choose the filesystem boundary

Single-user installations keep the existing host environment and workspace
behavior when `CUEMESH_ISOLATION_ROOT` is unset. For a shared service, set it
to an absolute path owned by the service before starting CueMesh. For example,
inside a tenant container with a private persistent volume, use

```sh
export CUEMESH_ACCOUNTS_DIR=/var/lib/cuemesh/accounts
export CUEMESH_ISOLATION_ROOT=/var/lib/cuemesh/isolated
export CUEMESH_RESOURCE_POLICY=/etc/cuemesh/access.yaml
cuemesh serve --mode local --bind 127.0.0.1:7474
```

The CLI uses `CUEMESH_HOME/accounts` unless `CUEMESH_ACCOUNTS_DIR` selects
a separate registry. Give each service a private home and a private registry.
Set both explicitly in fixtures, including for older binaries. A missing
registry location or an unreadable existing registry blocks provisioning.

Use an authenticated deployment for remote clients. Existing startup rules
still require a token in remote mode and on a non-loopback local bind.
Configure credentials through the existing secret mechanism and issue
separate account tokens. A caller with the service owner credential has
owner access. A tokenless loopback service trusts callers on that listener.

The service creates `account-<id>/work` and `account-<id>/home` under the
configured base for each authenticated account, including `default`. No
client field selects the account. Read the current account's
`workspace_root` at `GET /api/v1/accounts/me`. Relative session paths are interpreted
inside `work`. Pre-create project directories there before setting
`project_dir` or `worktree_path`. Both fields must resolve to existing
directories inside the account workspace. Worktrees take precedence. An
empty field clears it. Parent traversal, missing directories, out-of-root
links and redirected managed directories are rejected. Admission and launch
repeat the checks. Generated Git worktrees live under
`work/.cuemesh-worktrees`. The base should be outside any source repository.

The project registry stays in the agent's private application data. With
isolation enabled, `create_project` creates folders under `work/projects`
by default and resolves relative roots and attachments under `work`.
Selection, retries and name collisions revalidate the registered path.
New conversations and empty automation threads pin the selection at creation.
An existing unbound session pins its first selected project when a turn is
admitted. The task, deployment ledger and session pin commit together.
Explicit thread bindings take precedence over later selections. A missing
worktree blocks dispatch even if the project directory still exists. Rebind
the session explicitly after checking the target. A coding run always needs an explicit registered
project, write permission and a private worktree. It receives no automation
endpoint. Isolated automation cannot dispatch actions on the host desktop.

For isolated CLI processes CueMesh starts with only basic OS, executable
search, locale and certificate settings. It replaces host and manifest
environment overrides. Each home has its own `.codex`, `.claude`, XDG,
Windows profile, temporary, MCP, secrets and Pi state directories. Configure
the relevant CLI in that account's home. Host CLI login, keyring sockets and
provider keys are not automatically copied to it. Existing account-level
HTTP provider secrets and MCP token references are resolved separately.
Host-home transcript federation and external native resume are unavailable
in isolation mode. Normal local mode keeps the original behavior.

**This boundary controls CueMesh launch paths and configuration.** Processes
running under one OS identity can still access other readable absolute paths
and network destinations, execute tools outside CueMesh or use a system
credential manager. For mutually untrusted tenants, run one container or OS
sandbox per tenant, use different OS identities, mount only that tenant's
volume, limit network egress, and keep operator configuration read-only and
outside writable workspaces. Set the same isolation root and policy *inside*
each container. A service token, host profile, relay credential or other
tenant's volume must never be shared with an untrusted guest.

## Set resource ceilings

`CUEMESH_RESOURCE_POLICY` names an operator-managed YAML or JSON file.
Embedded hosts can use `AppState::with_resource_policy` and
`AppState::with_isolation_root` before enabling local discovery. Example
policy for one local worker and one paired client

```yaml
runtimes:
  claude-code: read_only
  retired-runner: disabled
tool_providers:
  dcc: read_only
mcp_servers:
  inventory: read_only
  retired-tools: disabled
  cuemesh_automation: read_only
read_only_tools:
  inventory: [list_assets, inspect_asset]
execution_nodes:
  local: allow
  "ssh:retired": disabled
allowed_execution_nodes: [local]
dcc_instances:
  studio-02: disabled
allowed_devices:
  - "mobile:mob_example"
  - "relay:default/lab"
  - "sync:worker"
  - "work:actor_example"
revoked_devices:
  - "relay:default/retired"
```

Use actual runtime IDs, MCP catalog IDs and connection IDs from the service.
The resource mode defaults to `allow`, which retains all existing
authorization, binding, policy and owner-approval checks. `disabled` refuses
operations, including reads. `read_only` accepts inspection and rejects
unclassified or mutating operations before dispatch. An action-level allow
rule or approval cannot widen the resource ceiling.

- Built-in MCP server IDs are `cuemesh`, `super-agent`,
  `cuemesh_automation` and `dcc`. The DCC gateway also honors
  `dcc-mcp-gateway`. A provider can be restricted by agent ID or provider
  identity. Cloned agents and local gateway aliases retain their source
  runtime's ceiling.
- For external MCP servers, classify exact read-only tool names under
  `read_only_tools`. The server ignores caller claims and tool-name prefixes.
  Native runtime mounts use temporary, fixed-target loopback endpoints under
  managed policy or account isolation. The endpoints recheck grants and
  effective bindings before forwarding a request, including every element of
  a JSON-RPC batch. The runtime does not receive an upstream bearer.
- An ordinary prompt may modify state. A run on a read-only runtime requires
  a native restrictive mode (`options.permission_mode` set to `read-only` or
  `plan` on native Codex or Claude). Arbitrary generic ACP prompts and
  write-capable mode changes are refused. Inspecting runtime options remains
  available. User prompts and task-class labels never confer read authority.
- Paired mobile sessions have a distinct signed ID, returned as `device_id`
  when creating a ticket. Add it to the allowlist before redeeming the ticket
  if the list is enabled. Relay IDs include the authenticated tenant and the
  registered node ID. Sync IDs come from the credential registry. Workspace
  device IDs are `work:<grant-id>` from `GET /api/v1/workspaces/{id}/grants`.
  The existing grant deletion endpoint also revokes the device permanently.
  A workspace credential never grants service-owner permissions. Existing
  authentication still applies. Do not distribute an operator credential
  among devices that need independent revocation.
- Omitting an admission list retains existing credential checks. An explicit
  empty list admits no members of that class. Revocation overrides membership.
  To revoke, add the device ID to `revoked_devices` or remove it from an
  enabled allowlist. Atomically replace the policy file. New requests reread
  the file, including on existing tunnels and MCP App handles. Already sent
  provider operations are not undone. Restarting the service preserves the
  file and invalidates existing browser sessions.

A configured file must be readable, valid and at most 1 MiB. Use `{}` for
an explicit empty policy. A missing or malformed configured policy blocks
access. The owner can inspect the declarations at
`GET /api/v1/resource-access`. Runtime, MCP, connection and node listings
include `access_mode` and `access_source`.

The automation endpoint checks its own mode and the calling runtime.
Under `tool_providers`, use `collaboration`, `github`, `multica` or
`shotgrid` to restrict collaboration adapters. A read-only grant permits
inspection and preview and prevents saving or disconnecting a binding.
Run receipts use opaque profile IDs in `accessible_resources.tool_providers`.
Adding a profile or credential does not grant it to a running turn.
Each exchange also checks the active turn, account credentials and current
policy. See [direct execution nodes](execution-nodes.md) for worker policy.

## Inspect a run

`GET /api/v1/runs/{id}` exposes `deployment_contract` and
`deployment_attempts`. A queued run has a contract before its first claim.
A typical isolated prompt includes these fields

```json
{
  "deployment_mode": "local",
  "host_kind": "shared_service",
  "execution_node": "local",
  "permission_boundary": {
    "scope": "account",
    "account_id": "editing",
    "access_level": "allow"
  },
  "accessible_resources": {
    "workspace_access": "account",
    "workspace_roots": ["/var/lib/cuemesh/isolated/account-editing/work"],
    "runtimes": {"worker": "allow"},
    "mcp_servers": {},
    "dcc_instances": {}
  }
}
```

`desktop_owned` identifies local startup with an owner PID. `shared_service`
identifies local startup without one. `remote_service` follows remote mode
regardless of bind address. A worker serving remote clients can execute on
its own `local` node. The mesh hub validates the exact advertised execution
target and worker receipt independently. There is no implicit SSH or sandbox
fallback. In legacy single-user mode, `unrestricted_host` and an empty root
list explicitly describe the absence of CueMesh filesystem confinement.

The process launch environment carries the same JSON in
`CUEMESH_DEPLOYMENT_CONTRACT`. ACP requests also carry
`params._meta["cuemesh/deployment_contract"]`. The model adapter receives
the scoped server state. No contract is inserted in user prompt text.
If an admitted binding changes while a task waits, dispatch fails and the
existing receipt remains available. Older unbound tasks cannot execute on
an inferred contract. Their run view reports a missing admission and the
operator can submit a fresh run after reviewing its intended scope.

## Offline verification

Run the focused Rust contracts and the black-box process test with a local
test executable. The latter starts private loopback services for all three
host kinds, checks a fixture child under two accounts and restarts each
service to verify the persisted contract and access policy.

```sh
vx cargo test --locked -p cuemesh-server --lib -- deployment::tests execution_nodes:: automation_mcp:: plugin_capability:: notification::
vx cargo build --locked -p cuemesh-cli --bin cuemesh
vx python -I -B tests/e2e/deployment-contract.py --binary target/debug/cuemesh
vx python -I -B tests/e2e/project-context.py --binary target/debug/cuemesh
vx python -I -B tests/e2e/node-deployment.py --binary target/debug/cuemesh
vx python -I -B tests/e2e/plugin-capability.py --binary target/debug/cuemesh
vx python -I -B tests/e2e/memory-providers.py --binary target/debug/cuemesh MemoryContracts.test_sqlite_local MemoryContracts.test_sqlite_remote
```

Use the chosen Cargo target directory and the `.exe` suffix on Windows.
