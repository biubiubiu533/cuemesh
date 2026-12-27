# Retained memory providers v1

The service selects a backend for explicit facts. Unbound agents retain the existing SQLite `agent_memories` corpus with its live-source checks, FTS and local semantic retrieval. Unbound Super Agent scopes use a separate account-private SQLite ledger with literal search, so personal history tools cannot enumerate a room. Neither path requires Python. Historical transcripts, SQL, workspace Markdown, identity, topics, subscriptions and local hot memory stay local. Existing history tools and legacy local management routes keep their contracts. Selecting a bridge does not migrate past content or mirror writes to those routes.

## Call from a trusted client

`POST /api/v1/personal/{id}/memory/records` accepts the configured owner
token, an **isolated static account token** or an authorized
[mapped identity](external-identity.md) bearer. All operations require
`account:read`. Both `write` and `forget` additionally require `account:write`.
The owner's wildcard scope covers both. Anonymous loopback, browser cookies
and unscoped delegated tools cannot call this API. Never put the owner token
in a browser extension.

The existing personal memory file and SQL routes (`memory/file` and
`memory/query`) and Desktop routes (`memory/update` and `memory/recall`)
keep their owner or mapped-user checks. An isolated static account token
does not grant access to those routes. The optional
[Desktop bridge](#dcc-buddy-desktop-explicit-saves) also checks the record
permissions before contacting a provider.

The authenticated account is the data boundary. Static account tokens use
the default workspace. Mapped identities get tenant and workspace metadata
from the operator's grant. Use distinct accounts for private workspaces.
The agent ID selects a corpus inside that account, independent of device.
Use the same agent ID on both clients. Do not send account, provider,
tenant, workspace or scope overrides.

```python
import json, os, urllib.request

def record(**payload):
    req = urllib.request.Request(
        "http://127.0.0.1:7474/api/v1/personal/maya/memory/records",
        json.dumps(payload).encode(),
        {"Authorization": "Bearer " + os.environ["CUEMESH_TOKEN"],
         "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as response:
        return json.load(response)

ref = record(op="write", source="ticket-73-event-1", text="Use warm lighting")["source"]
hits = record(op="search", query="lighting", limit=5)["hits"]
fact = record(op="read", source=ref)["hit"]
record(op="forget", source=ref)
```

For MCP, use the owner or isolated static account token with `/mcp` and
`tools/call`. The `memory_records` tool takes the same arguments plus
`agent_id`.

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"memory_records","arguments":{"agent_id":"maya","op":"search","query":"lighting"}}}
```

Use a stable, non-secret event key for writes (up to 256 bytes). Retain the **returned** opaque source for read/forget. A hit has `source`, `text` and `created_at`. Search results can be previews. Text is bounded to 4096 bytes, queries to 256 bytes and results to 50. Reuse with different text conflicts. The first write pins the event to its destination, including across changes between local and external providers. Retiring the key blocks redelivery. Use a fresh event key for a correction.

The same facts are available through `GET /api/v1/contexts/search?scope=memory&clientId=maya&q=lighting` and the returned reference via `GET /api/v1/contexts/maya/memory/records/{recordId}?kind=memory`. A bridge owns ranking for that selection. There is no local fallback on an empty result, timeout or permission failure. Evolution replay data and learned alternative queries stay local. Historical facts never establish current permissions or live DCC targets.

Super Agent builds `ScopedMemory::super_agent(state, scope)` after validating a binding. Its `write`, `search`, `read`, and `forget` use the run ID as source. Empty query returns recent entries. Only trusted policy may construct a private or explicitly shared scope. For external routing use `kind: "super_agent"` and the exact opaque scope produced by `Binding::memory_scope`. Neither HTTP nor MCP record callers can supply this namespace.

## DCC Buddy Desktop explicit saves

An external binding alone leaves the Desktop client's local memory behavior
unchanged. To opt in, the operator sets `"desktop_explicit_facts": true` on
the selected `kind: "agent"` row in the account's `.memory-bindings.json`.
Keep `allow_egress`, `allow` and `capabilities` restricted to the intended
operations. Omission or `false` restores local handling on the two Desktop
routes. Switching the flag never migrates or deletes data.

Choose the exact agent ID sent by the client. Desktop 0.1.15 uses
`voxy-lead` when `agentId` is omitted. The example below selects `maya`
explicitly and assumes an approved binding for that agent.

Use the configured owner token or an authorized
[mapped bearer](external-identity.md) for the existing personal routes.
The provider path checks account read and additionally requires account
write for changes. A static non-owner account token, anonymous loopback
or a browser cookie alone cannot enable this path. Client labels convey
no permissions.

```ts
const saved = await desktop.updatePersonalMemory({
  agentId: "maya", action: "remember", content: "Use amber lighting",
});
if (saved.storage !== "memory.v1" || typeof saved.source !== "string") {
  throw new Error("Expected an external memory receipt");
}
const { results } = await desktop.recallPersonalMemory("amber", "maya");
await desktop.updatePersonalMemory({
  agentId: "maya", action: "forget", content: saved.source,
});
```

- `POST /api/v1/personal/{id}/memory/update` accepts a single plain-text
  `remember` with the client's explicit `desktop` source. Each save has a
  new event ID. Store the returned opaque `source` to forget that exact fact.
  A keyword cannot delete provider records. If a response is lost, look
  up the record through `memory_records` before submitting another save.
- Browser tracking, feed favorites, consolidation summaries, other or
  omitted source labels, topics, generated Markdown index links, expiring
  notes and local history references keep their local behavior. The
  client protocol cannot attest to a human click. Enable this option only
  for clients that reserve this request shape for explicit saves.
- `GET /api/v1/personal/{id}/memory/recall?q=...` sends only the explicit
  search terms and returns up to five verified text hits. It does not
  load local notes, histories or episodes. Normal turn context assembly
  and local memory files are independent of this option.
- Text and search limits are 4096 and 256 UTF-8 bytes. Multiline input,
  URL and document-shaped input, recognized secrets and scope overrides
  are rejected on the provider path. Treat all input as potentially
  sensitive. A missing credential, offline bridge or denied operation
  returns an error without writing to local memory or recalling it instead.

See the [headless Windows run](provider-conformance.md#desktop-client-module)
for evidence and host limits.

## Opt in to a bridge

1. Protect the account personal base directory on disk. Copy [bindings.json](../examples/memory/bindings.json) to `.memory-bindings.json` there (for the default account use `CUEMESH_PERSONAL_DIR`). Each row matches exactly one namespace kind and scope in that account. Duplicate matches, malformed configuration, unknown operations and missing credentials fail closed. The file is read on each new scoped operation. Update atomically. Only the host operator should have write access.
2. Use distinct instance names, private SDK data directories, ports, receipt databases and random bearer secrets. Resolve `token_env` through the same account-aware secret lookup as model adapters. The corresponding bridge process always receives its own matching value in `CUEMESH_MEMORY_TOKEN`. Credentials never appear in requests from the application to CueMesh beyond CueMesh authorization.
3. Run the optional bridge in a separate process. [Mem0 OSS](https://github.com/mem0ai/mem0/blob/main/mem0/memory/main.py) uses `mem0ai`, `Memory.from_config`, private on-disk Qdrant and `infer=False`. [TencentDB Agent Memory](https://github.com/TencentCloud/TencentDB-Agent-Memory) uses the MemoryCore v3 HTTP API described below. The separate [Hy-Memory](https://github.com/Tencent-Hunyuan/Hy-Memory/blob/main/docs/usage.md) adapter uses `hy-memory` in lite mode. Review model endpoints, telemetry and retention before enabling. **A loopback bridge can still send data to an embedding service.** Do not enable it for unapproved content.
4. Start the selected adapter from [bridge.py](../examples/memory/bridge.py). Example commands for separate environments

```sh
python examples/memory/bridge.py hy-memory --instance studio-hy --port 8129 --db /private/hy-receipts.sqlite
python examples/memory/bridge.py mem0 --instance studio-mem0 --port 8130 --db /private/mem0-receipts.sqlite
python examples/memory/bridge.py tencentdb --instance studio-tencentdb --port 8131 --db /private/td-receipts.sqlite --tencentdb-service studio --tencentdb-team lighting
```

5. Set only the approved binding's `allow_egress` to true. The sample denies both by default. The intersection of adapter `capabilities` and operator `allow` controls each operation. Search grants access to matching text. Revoke by disabling egress or clearing `allow`. Let in-flight operations finish before changing a deployment. Purge existing records while the old binding is available. Removing a binding selects the local corpus again. It does not erase the remote copy.

For isolated accounts, put the binding in
`<CUEMESH_ACCOUNTS_DIR>/<account>/personal/.memory-bindings.json`.
Keep the bridge secret in the account secret store or use the
[account environment mapping](adr/0008-local-multi-account-isolation.md#account-environment-variables).
For example, the TencentDB sample uses
`CUEMESH_ACCOUNT_ALICE_CUEMESH_MEMORY_TENCENTDB_TOKEN` for account `alice`.
The bridge receives the same value as `CUEMESH_MEMORY_TOKEN` in its own
environment. Use the reserved `CUEMESH_MEMORY_` prefix for new bridge variables
so spawned agents do not inherit them.

### TencentDB Agent Memory

Use a dedicated [MemoryCore standalone service](https://github.com/TencentCloud/TencentDB-Agent-Memory/blob/0854b0694f43bbcfc20496f7730b50a9f42c702a/MemoryCore/README.md)
on `127.0.0.1` with SQLite FTS5. The adapter defaults to port 8420.
Override it with `--tencentdb-port`. Set `V3_STRICT_ISOLATION=true` and a
private `TDAI_GATEWAY_API_KEY` on MemoryCore. Supply the matching key only
to the bridge as `CUEMESH_TENCENTDB_TOKEN`, separate from its CueMesh bearer.
The bridge uses the Python standard library. No MemoryCore SDK, proxy,
chat integration or model credential is required on the clients.

The operator sets the service and team. CueMesh's opaque namespace digest
selects both agent and user. Each explicitly saved fact becomes one L0
user message under its own opaque session key. No chat transcript is sent.
Before sending any content the bridge checks that a scope-free count is
rejected with the strict v3 isolation error. The
[v3 conversation API](https://github.com/TencentCloud/TencentDB-Agent-Memory/blob/0854b0694f43bbcfc20496f7730b50a9f42c702a/MemoryCore/v3-api-memorycore-doc.md)
may omit scope fields on search hits. The bridge takes only those candidate
IDs with a live receipt and re-queries their exact session. Team, agent,
user, session and native ID must all match. Forget uses one `message_ids`
entry and requires a provider deletion count of one. An unknown record ID
returns 404 for both local and bridged stores. An external ID must have a
receipt in the caller's namespace before any delete request leaves CueMesh.
The bridge retires a receipt before calling the provider. A failed purge
keeps the native ID and fingerprint for a verified retry. If an older
failed receipt has no fingerprint, or the upstream record changed, reconcile
it with the operator before purging. The bridge will refuse an unverified delete.

Configure MemoryCore extraction, model endpoints and observability according
to the deployment's data policy. Its standalone gateway can mirror L0 text to
JSONL. Purging the active record does not certify erasure of mirrors, derived
layers, SDK histories, traces or backups. Keep the data directory private.

## Bridge protocol and durability

Only `POST http://127.0.0.1:{port}/v1/memory` is used. No caller URL, redirects or system proxy. The client imposes a 15 second deadline and 512 KiB reply limit. Actual bridge requests use gateway attempt accounting with opaque identifiers. The body is never part of usage.

```json
{"instance":"studio-hy","scope":"<64 lowercase hex>","op":"write","args":{"id":"m_<64 lowercase hex>","text":"Use warm lighting"}}
```

Read and forget send only `id`. Search sends `query` and `limit`. Reply with HTTP 200 and `{"ok":true,"instance":"studio-hy","scope":"<same scope>","hits":[]}`. Read/search hits contain exactly `id` and `text`. Return the original text. The service verifies scope, instance, source and text digest against the live ledger before releasing results. Changed, foreign and retired records are discarded. Errors should return a non-2xx status without sensitive details.

Keep `.memory-v1.sqlite` and the bridge receipts durable. The server stores private local Super Agent text or external source metadata and fingerprints. It revokes before remote purge, even when the bridge is offline. Retry the same forget after recovery. The sample serializes requests in one process and records a pending receipt before SDK mutation. If the native write outcome is unknown, subsequent writes fail closed. Reconcile the native ID with the operator before clearing a pending receipt. No automatic migration, remote backup deletion, cross-server replication or exactly-once guarantee across an SDK crash is implied. Use one process per receipt database.

## Verification

The optional [offline SDK tests](../examples/memory/test_offline_sdk.py) exercise
Mem0 2.2.1 and Hy-Memory 2.0.17 across process restarts with local Qdrant
and simulated embeddings. Both SDKs can retain text in their native history
after deletion. Forgetting prevents retrieval through CueMesh and its bridge.
In these tests, `history()` still returned the original text after forget even when
exact read and search no longer returned the record after a restart. This does
not certify physical deletion of provider history, logs or backups.
Keep each bridge's receipt database, vector store and history private.
The Mem0 sample uses a sibling directory named after the receipt database
with a `.mem0` suffix. Migrate existing SDK data explicitly before switching paths.

```sh
python -B examples/memory/test_bridge.py
python -B examples/memory/test_tencentdb.py
vx cargo test -p cuemesh-server --lib memory_provider
vx cargo test -p cuemesh-server --lib context_recall
```

The Rust tests cover authenticated HTTP and MCP, a fake loopback upstream, namespace isolation, races, restart, rejected egress, stale replies, failed purge and redelivery after rebinding. Python unit tests use SDK doubles and a local HTTP double to inject unsafe isolation and deletion replies. PostgreSQL-only stores lack the local history embedding index used by retained-agent search and exact read.

See the [Windows process evidence](provider-conformance.md) for the common
SQLite, Mem0, TencentDB and Hy-Memory client contract and its host limits.
