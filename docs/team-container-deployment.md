# Running CueMesh for a team

Start with a separate account per user and keep the service owner credential
with the operator. Use separate containers, storage and OS identities for
tenants whose code must never share a process or filesystem. Choose the trust
boundary before enabling runtimes or synchronizing history.

**Baseline** below means the local account and single-owner hub contracts in
[ADR 0008](adr/0008-local-multi-account-isolation.md) and
[ADR 0005](adr/0005-hybrid-sync.md). **Additional features** require a server
build that implements the linked issue and an explicit deployment test.
An existing installation should not assume that installing PostgreSQL,
forwarding an identity header or enabling sync turns on tenant isolation.

## 1. Choose the topology

| Deployment | Persistent state | Trust boundary |
| --- | --- | --- |
| Desktop | Local SQLite and the user's CueMesh home | One workstation user by default |
| Shared service | A persistent volume with the account registry, private SQLite databases, workspaces and artifacts | One trusted operator, separate account credentials |
| Isolated tenants | One container and volume per tenant, independent owner credentials, dedicated runtime homes and database access | Separate OS and storage permissions |
| Hybrid | Each desktop retains SQLite, a hub holds shared data in PostgreSQL | Pair each node deliberately within a permitted trust domain |

**Baseline.** The [Containerfile](../Containerfile) runs `cuemesh` as UID
10001. Keep `/var/lib/cuemesh` writable and persistent. The default database
is `/var/lib/cuemesh/data/cuemesh.db`. Mount operator-controlled manifests
at `/app/manifests`. The CLI reads and writes the account registry in
`$CUEMESH_HOME/accounts`. An explicit `CUEMESH_ACCOUNTS_DIR` takes precedence.
Use separate directories for separate homes. Keep their credentials and any account encryption key
outside the image and checkout. Back up the volume and encryption keys
separately. Test a restore before onboarding users.

The [Compose example](../podman-compose.yaml) builds the image from a prepared
checkout with web assets and a Python wheel. Supply a private `CUEMESH_TOKEN`
through the operator's secret manager. The published port is loopback only.

```sh
podman compose -f podman-compose.yaml up -d
```

For a prebuilt image use a pinned tag or digest, the same volume mount and
`serve --mode remote --bind 0.0.0.0:7474` inside the container. Terminate TLS
at an authenticated proxy before accepting remote traffic. Do not expose the
owner token to browsers or place it in a query string. See the
[PostgreSQL guide](postgresql.md) for a central database. Keep the volume
even when the main database is remote.

**Upgrading an older service.** Older builds could write to a profile-level
`.cuemesh/accounts` even with a custom home. Stop the old service and back
up the entire account directory before migrating. Check the registry against
the expected account list and verify its ownership. Point
`CUEMESH_ACCOUNTS_DIR` at that verified location or copy the complete directory
to the new home. Never provision an existing user's ID over an unregistered
data directory. Restore missing or inconsistent registration data from a
trusted backup first.

**Additional features.** Verify tenant-scoped PostgreSQL, migration and
quotas against [#173](https://github.com/dcc-mcp/cuemesh/issues/173).
Until those checks pass, separate mutually untrusted tenants by deployment.

## 2. Bind identity on the server

| Credential | Baseline authority |
| --- | --- |
| Owner bearer token | Administers the service and accounts. Can explicitly target an account for human approval decisions |
| `cm_acct_` | Ordinary API calls in the provisioned account. No account administration or human approval decisions |
| `cmgw_` | Only the app, capabilities, tenant and workspace mapped in the [service gateway](service-gateway.md) |
| Super Agent endpoint secret | One server-configured surface, speaker and thread. Requires the normal admission credential as well |
| `cm_node_` | Only the paired node on hub sync routes |
| External identity | Additional feature under [#171](https://github.com/dcc-mcp/cuemesh/issues/171). Require a verified issuer and server-side mapping before enabling it |

Treat tenant, account, user and role as server decisions. Do not trust
client-provided identity headers, project names or prompt text. Remove
untrusted identity headers at ingress. Keep service credentials separate
from human credentials. Leave `inherit_host_secrets` off for isolated users.
Configure `CUEMESH_ACCOUNTS_KEY` and check `secrets_encrypted_at_rest` before
storing account secrets. The baseline fallback uses a permission-restricted
file.

## 3. Exercise the HTTP API

**Baseline.** Run the following examples in one trusted Python process on
an isolated test deployment. Use a fresh account name, a configured `maya`
agent and a test endpoint for the default account. Put the owner token and
endpoint secret in the process environment. The example keeps issued tokens
in memory. In production, deliver each token through your secret manager.

```python
import json
import os
import uuid
from urllib.request import Request, urlopen

base = "http://127.0.0.1:7474/api/v1/"
owner = os.environ["CUEMESH_TOKEN"]

def call(token, route, body=None, method=None, headers=None):
    request = Request(
        base + route,
        data=None if body is None else json.dumps(body).encode(),
        method=method,
        headers={"Authorization": "Bearer " + token,
                 "Content-Type": "application/json", **(headers or {})},
    )
    with urlopen(request, timeout=20) as response:
        return json.load(response)

alice = call(owner, "accounts", {"id": "alice", "inherit_host_secrets": False})["token"]
assert call(alice, "accounts/me")["account_id"] == "alice"
thread = call(alice, "sessions", {"agent_id": "maya", "title": "Lighting"})
assert thread["id"]
```

Configure the [Super Agent binding](super-agent.md) first. Use the server's
configured account credential for this endpoint. The example uses a
chatbot binding with `memory: true` and saves one private test fact. It
does not call a model or require a DCC process. Reuse the event ID only
for retries of the same request. A duplicate
can return HTTP 409. Check the event history before issuing new work.

```python
event = uuid.uuid4().hex
saved = call(owner, "super-agent/turns",
             {"event_id": event,
              "action": {"kind": "remember", "text": "Check the blue lighting"}},
             headers={"X-CueMesh-Endpoint": os.environ["CUEMESH_ENDPOINT_KEY"]})
assert saved["session_id"] and saved["run_id"]
```

For the baseline service, test the owner's default account from the
operator console. The shared personal routes in this version reject isolated
account credentials with HTTP 401. Never substitute an owner credential in
a user's client. Verify account-scoped records on builds that include
[#151](https://github.com/dcc-mcp/cuemesh/issues/151) before enabling them.
The returned source is the handle for exact reads and deletion.

```python
route = "personal/maya/memory/records"
ref = call(owner, route, {"op": "write", "source": "check-lighting-1",
                          "text": "Use warm lighting"})["source"]
assert call(owner, route, {"op": "search", "query": "lighting", "limit": 5})["hits"]
assert call(owner, route, {"op": "read", "source": ref})["hit"]
call(owner, route, {"op": "forget", "source": ref})
```

The following calls rotate and then revoke the disposable account.
Revocation retains its files. Purge is a separate destructive operation.

```python
fresh = call(owner, "accounts/alice/rotate-token", method="POST")["token"]
assert call(fresh, "accounts/me")["account_id"] == "alice"
call(owner, "accounts/alice", method="DELETE")
```

## 4. Share an agent safely

**Baseline.** Users can run the same agent definition from different accounts.
Each isolated account has its own database, personal workspace and artifact
store. Agent manifests and runtime definitions remain host-wide. Ordinary
sessions belong to an account. Use different accounts for different users.
A Super Agent binding also partitions private memory by speaker, surface,
channel, room, thread and target. Opt into a shared partition only when all
participants are allowed to read the same facts.

**Additional features.** Check [#172](https://github.com/dcc-mcp/cuemesh/issues/172)
before allowing shared execution. Derive workspace roots from trusted
identity, validate `project_dir` and `worktree_path` at storage and use, and
separate `HOME`, `USERPROFILE`, `CLAUDE_CONFIG_DIR`, `CODEX_HOME`, MCP files
and login state. A working directory alone cannot restrict what a process
can read. For hostile workloads, give each tenant a private sandbox with
only its own mounts and credentials.

## 5. Scheduling and approvals

**Baseline.** The scheduler visits active accounts with separate lane
semaphores. Check the configured lane quota and runtime limits for each
deployment. A pending approval stays pending after a denied attempt. Only
an authenticated human owner can decide it. The actor comes from that
credential. Never delegate the owner token to an agent.

**Additional features.** Before sharing capacity, verify request rates for
each user and tenant including model calls, plus fair access to execution
lanes. A lane quota controls concurrent runs, not HTTP requests per second.

## 6. Desktop and cloud memory

**Baseline.** A standalone desktop uses local SQLite without an external
database. Leave sync and provider bindings unset for local memory storage.
Model calls and connected channels have independent data flows. The
[hybrid sync guide](hybrid-sync.md) lists the data uploaded during initial
backfill. Review it before pairing. In the single-owner configuration,
sessions and usage may also leave the device. Do not use that configuration
for selective memory sharing across tenants.

An offline node queues changes and uploads after reconnect. Duplicate
deliveries are coalesced. Memory retirement wins over older writes. Resolve
subscription conflicts explicitly in the sync API. Removing a node's
credential stops future sync without erasing its local database.

**Additional features.** For [#174](https://github.com/dcc-mcp/cuemesh/issues/174),
verify the local account maps to one hub, tenant and user. Keep local-only
facts off the network until explicitly promoted. Personal cloud facts may
travel between that user's devices. Team-shared facts need a separate
authorized scope. Hybrid recall should return local hits during an outage,
identify incomplete remote results and reject wrong-scope or modified hits.

## 7. Optional providers

**Baseline.** [Memory providers](memory-providers.md) select a backend for
explicit records within an account. A bridge on `127.0.0.1` must be reachable
inside the service's network namespace. Use the same container or an
explicitly shared pod network namespace. A host's loopback is separate.
Keep the provider ledger, credentials and vector store private. Do not
assume the provider ledger participates in hub sync. Test exact reads and
search after deletion. A provider outage must be reported without silently
writing to a different store.

## 8. Preflight checklist

Use two disposable identities with the same agent ID and different
credentials. Run the checks against the intended container image and
repeat after a restart.

| Test | Expected result |
| --- | --- |
| Use Bob's token to read or update Alice's session and search her unique memory | No session data or matching fact, no update |
| Supply a conflicting tenant header | Rejected or scoped to the authenticated identity |
| Rotate Alice's token, then revoke the account | Old credentials receive 401 immediately. Bob can still use his account |
| Try to decide a pending approval with an agent credential | Refused, original approval still pending |
| Forget a unique note, restart, then repeat exact read and search | No active hit. With sync enabled, verify the same after offline reconnection |
| Stop the configured memory bridge and save a new test fact | Explicit failure, no copy in local or alternate storage |
| Try another user's path, a parent path and an escaping symlink on session creation and update | Rejected in a confined deployment. Replacing a path before execution must also fail |
| Start the same runtime for both users | Separate configuration and login state, no cross-user file access |
| Run one account at its quota | That account is throttled while the other can still make progress |

Treat any failed isolation check as a reason to keep tenants in separate
deployments until the boundary has been verified.
