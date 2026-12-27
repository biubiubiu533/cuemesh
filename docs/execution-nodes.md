# Task-owned execution nodes

Use `POST /api/v1/mesh/dispatch` with `mode: "execution"` to run an explicit
command in a task-owned Git checkout. The same operations work with a local
worker, an OpenSSH host and a Windows Sandbox guest. Existing agent prompts
and relay dispatch keep their own execution paths.

## Trust boundary

* Set a nonempty service owner token and an absolute
  `CUEMESH_EXECUTION_NODES_FILE` before starting the controller. Send the
  owner token directly in the Authorization header. Anonymous loopback,
  account tokens, browser cookies alone, relay ingress, agent MCP and batch
  delegation cannot launch these workers. Use the default Mesh tenant.
* Protect the registry and its adjacent `node-state` directory from other
  users. Place them **outside** every repository. They are operator input.
  A request selects an exact registered ID and cannot supply a transport
  program, SSH options, repository, guest image, or credential.
* The owner authorizes arbitrary processes as the selected OS user.
  A worktree protects the starting checkout from routine edits. It does
  not restrict what a deliberate shell command can access. Use a dedicated
  least-privileged SSH account or a sandbox for isolation. Never put
  credentials in a command, argument, goal, URL or idempotency key.
* All three workers advertise headless operation only. The node protocol
  has no desktop-input dispatch. A CUA request reports
  `desktop_unavailable`. It cannot borrow the host's desktop.
* Inventory is passive. Configured remote entries in `GET /api/v1/mesh/nodes`
  have a degraded status because listing runs no probes. Use a successful
  prepare or status receipt as readiness evidence for that run.

## Admission and resource access

The controller and worker must both support the mandatory deployment
admission in the node request and its digest in the reply. Upgrade them
together. A missing or mismatched grant blocks work, including reconnects
to tasks created before this contract. Review old worktrees individually.
The controller stores one attempt with generation zero because explicit
node tasks have no scheduler lease. Inspect `GET /api/v1/runs/{run_id}` for
the contract sent to the worker and its command environment.

The [resource policy](deployment-contract.md) applies before transport and
again on the worker. Use the exact target under `execution_nodes` and
`allowed_execution_nodes`, the runtime ID `cuemesh.node.v1`, and the device
ID `execution:<node_id>/<instance_id>` reported by the mesh inventory.
For example, revoke `execution:ssh:lab-linux/worker-01` by placing that ID
in `revoked_devices`. A read-only node can report status and read files on
an existing attempt. Preparing a checkout, running a command, finishing,
reclaiming and tearing down all require write access. The selected loopback
URL is the MCP resource key. A bound DCC gateway also checks the shared
`dcc` mode and the exact `dcc_instances` entry. The worker's own named
tool grant and bearer remain mandatory. Narrowing a policy affects the next
operation. Broadening it cannot add resources to a previous admission.

In ordinary operation `node_repository` records the selected node's base
repository. The worker binds its generated task checkout in the workspace
receipt. Git ownership is checked separately from OS containment. With
`CUEMESH_ISOLATION_ROOT` enabled, only a local repository under the
authenticated owner's workspace is eligible. The local worker uses that
account's home and worktree root. The current wire protocol cannot attest
a matching tenant home on an SSH host or guest. CueMesh refuses these
targets before starting SSH or Windows Sandbox. A remote relay is also
ineligible for isolated runs.

The offline gate runs the shipping CLI against a temporary Git repository
and a loopback MCP provider. It checks the failed SSH attempt, then delivers
the controller's admission over local stdio to fresh worker processes. This
exercises reconnects and denial before dispatch without a live SSH host.

```sh
vx python -I -B tests/e2e/node-deployment.py --binary target/debug/cuemesh
```

## Provision the worker

Install the same CueMesh release on both machines. Substitute the output
version from `cuemesh --version` for the example version on each side.
Put Git and `cuemesh` on the noninteractive SSH user's PATH. Check the
server's host key through a trusted channel and enroll it with OpenSSH
before using this route. Configure the local OpenSSH alias `lab-linux` as
usual. The process runs `ssh ... lab-linux cuemesh node-worker` with a
fixed remote command and a bounded JSON request on stdin. It requires
strict host verification, uses existing authentication noninteractively,
disables agent, X11 and port forwarding and does not reuse a control master.

An example controller registry with two execution targets follows.

```json
{
  "nodes": [
    {
      "binding": {
        "node_id": "local",
        "instance_id": "controller-01",
        "runtime_version": "0.17.0",
        "repository": "C:\\work\\example"
      }
    },
    {
      "binding": {
        "node_id": "ssh:lab-linux",
        "instance_id": "linux-01",
        "runtime_version": "0.17.0",
        "repository": "/srv/work/example",
        "mcp_endpoint": "http://127.0.0.1:8700/mcp"
      }
    }
  ]
}
```

Use the exact repository root on the target. It must have a commit. No network clone,
credential transfer or runtime installation occurs. The optional per-node
`ssh_config` absolute path selects an operator-owned OpenSSH configuration
with `-F`. Omit it to use the system and user defaults. Change the stable
`instance_id` when replacing a worker or reassigning its repository.

On the SSH host create `$CUEMESH_HOME/execution-worker.json` (by default
`~/.cuemesh/execution-worker.json`) under the SSH account. Its binding must
match the corresponding registry entry exactly.

```json
{
  "binding": {
    "node_id": "ssh:lab-linux",
    "instance_id": "linux-01",
    "runtime_version": "0.17.0",
    "repository": "/srv/work/example",
    "mcp_endpoint": "http://127.0.0.1:8700/mcp"
  },
  "mcp": {
    "token_env": "LAB_MCP_TOKEN",
    "tools": ["inspect_build"]
  }
}
```

The worker reads the service bearer from its own environment. Local nodes
put this optional grant on the local registry entry. Omit both `mcp_endpoint`
and `mcp` when the worker has no MCP service. The worker forwards each
allowed call over the authenticated node channel to exactly
`http://127.0.0.1:<port>/mcp` on that node, with no extra listening port,
proxy, redirects or destination selection. The endpoint must implement
Streamable HTTP initialization, initialized notification and tools/call.
For a DCC Buddy gateway set `dcc_instance_id` on both bindings. An
instance-aware endpoint must confirm `_meta.dcc.instance_id` during
initialization and in the tool result. A missing or different identity
blocks dispatch or leaves the outcome unconfirmed.

## Run and reconnect

Send the following JSON bodies to the same dispatch endpoint. Every
response includes `local_fallback: false`. Keep the returned `task_id` and
`output.attempt`. Each new command or MCP call needs its own idempotency
key. Use short non-secret identifiers containing letters, digits, dots,
underscores or hyphens and start with a letter or digit.

```json
{
  "mode": "execution",
  "target_node": "ssh:lab-linux",
  "expected_instance_id": "linux-01",
  "goal": "Prepare a checkout",
  "idempotency_key": "build-71",
  "arguments": {"action": "prepare"}
}
```

The worker pins a branch, base commit and linked worktree. The original
checkout and any pending edits there stay in place. If the response was
lost, repeat prepare with the same key. For subsequent operations replace
`RUN_ID` with the returned ID and retain the original attempt.

```json
{
  "mode": "execution",
  "target_node": "ssh:lab-linux",
  "goal": "Write a small result",
  "idempotency_key": "check-1",
  "arguments": {
    "action": "command",
    "run_id": "RUN_ID",
    "attempt": 1,
    "argv": ["sh", "-c", "printf ready > result.txt && pwd"],
    "timeout_ms": 10000
  }
}
```

Commands use an argv array with no implicit shell. The timeout defaults to
30 seconds and accepts 1 to 120000 milliseconds. A bounded, redacted command
receipt records the exit or termination reason. The task remains available
for further actions even when an individual command exits unsuccessfully.

Keep `mode`, `target_node` and `goal` in subsequent requests. Use one of
these `arguments` objects. Only the MCP call below also requires a new
top-level `idempotency_key`.

| Operation | Arguments |
| --- | --- |
| Recover a disconnected run | `{"action":"status","run_id":"RUN_ID","attempt":1}` |
| Read up to 32 KiB of UTF-8 text inside the checkout | `{"action":"read_file","run_id":"RUN_ID","attempt":1,"path":"result.txt"}` |
| Call the granted service | `{"action":"mcp_tool","run_id":"RUN_ID","attempt":1,"name":"inspect_build","arguments":{}}` |
| Finish and evaluate cleanup | `{"action":"finish","run_id":"RUN_ID","attempt":1}` |
| Recheck a deferred cleanup | `{"action":"reclaim","run_id":"RUN_ID","attempt":1}` |
| Stop a reclaimed sandbox | `{"action":"teardown","run_id":"RUN_ID","attempt":1}` |

Optional top-level `execution_node`, `runtime_version`, `expected_instance_id`,
`mcp_endpoint`, `dcc_instance_id` and, after prepare, `workspace` (the exact
returned cwd) are assertions. Mismatches stop execution. The controller
treats target paths as opaque strings. Use `GET /api/v1/runs/RUN_ID/events`
with Last-Event-ID for the existing task stream and
`GET /api/v1/runs/RUN_ID/commands?attempt=1` for folded command receipts.

The worker checks its persisted attempt and Git ownership before actions.
A repeated command key returns the saved receipt. A changed payload under
the same key fails. Raw file and MCP response bodies are not cached. A
worker crash after reservation without a terminal record leaves the run
fenced for operator reconciliation. Inspect the existing worker and its
checkout before deciding how to recover. No restart automatically replays
a command or moves a run to a different machine.

Finish preserves untracked files such as the sample result above. Deliver
or remove the sample file explicitly before finish for a clean run.
Reclamation uses the same durable proof, base commit, ownership, report
and Git status checks as scheduled repository tasks. A deferral preserves
the checkout and exposes its reason. No forced Git removal is attempted.

## Windows Sandbox

Use a Windows host with Windows Sandbox and the `wsb.exe` CLI enabled.
Provision a dedicated seed directory containing only the matching
`cuemesh.exe`, Portable Git under `git/` with `git/cmd/git.exe`, an offline
`repository.bundle` and `execution-worker.json`. Review the exported Git
history before sharing a bundle. Include no secrets, host configuration or
live checkout in this directory. For a reviewed repository, run
`vx git bundle create C:\isolated\win-seed\repository.bundle HEAD` from its
root to export the current commit and its reachable history.

```json
{
  "binding": {
    "node_id": "sandbox:win-build",
    "instance_id": "win-seed-01",
    "runtime_version": "0.17.0",
    "repository": "C:\\CueMeshRepo"
  },
  "sandbox_seed": "C:\\isolated\\win-seed"
}
```

Add this entry to the controller's nodes array. Put only its `binding`
object wrapped as `{"binding": ...}` in the seed's worker file. Prepare
allocates one guest ID per task. Only the seed and request inbox are shared
read-only. A separate, task-private response directory is writable. The
guest clones the bundle locally, creates its worktree, and replies with the
same versioned receipt as SSH. Networking and clipboard sharing are disabled.
An unavailable guest login, missing CLI, or missing guest blocks the run.
The run context exposes the allocated `sandbox_guest_id`. Teardown stops
that exact guest only after successful reclamation.
Do not close a guest holding undelivered changes. Sandbox storage is ephemeral.
