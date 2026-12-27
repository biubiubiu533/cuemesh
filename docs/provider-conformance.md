# Provider conformance on Windows

The 2026-12-27 UTC run used a Windows x64 host (build 26100), CueMesh 0.17.0
built from the changes on top of `077493b`, Rust 1.98.1 and Python 3.12.12.
The local debug executable had SHA-256
`297b2cd4c960e601eba354a4c0c165a0ac9a2d5d1fe218b403e02f082d734f30`.
This identifies the tested binary. Local rebuilds may differ.
All services listened on loopback. The test accounts, keys, workspaces and
databases were disposable. Each service and independent MCP client had an
explicit private `CUEMESH_ACCOUNTS_DIR` in addition to `CUEMESH_HOME`.
Only a restart used the same service directory twice. No model account
or installed GUI host was used.

## Memory clients

[The process test](../tests/e2e/memory-providers.py) launches `cuemesh serve`.
It creates Alice and Bob with separate account tokens. Alice verifies her
account and creates a session, then saves “Use amber lighting 灯光” using only
the HTTP Bearer header. The owner rotates Alice's token. The old token gets
401. A separately spawned `cuemesh mcp --mode legacy` process authenticates
with the new token, initializes, lists tools and calls `memory_records`.
The HTTP client reconnects with the current credential. The two clients
use the same returned source for context lookup and deletion. Both stop
recalling the record. Neither client receives a provider key.

| Backend exercised | Evidence | Limits |
| --- | --- | --- |
| Built-in SQLite | Both `--mode local` and `--mode remote` reproduced the 401 on the original binary. Both passed the full record contract after the route fix. Personal files, SQL, identity, timeline and connector routes still denied account tokens. | Remote mode used a loopback listener. No installer or second machine was involved. |
| Mem0 OSS 2.2.1 | Real Python SDK, local Qdrant client 1.20.1, authenticated bridge and CueMesh process restart passed. | A deterministic loopback service supplied embedding vectors. No hosted Mem0, external inference or semantic-quality test. |
| TencentDB Agent Memory | Real standalone [MemoryCore](https://github.com/TencentCloud/TencentDB-Agent-Memory/tree/0854b0694f43bbcfc20496f7730b50a9f42c702a/MemoryCore) with Node 22.22.3, SQLite FTS5, v3 strict isolation, authenticated bridge and CueMesh process restart passed. A separate probe with its Python v3 SDK 1.0.1-beta.1 confirmed strict rejection, exact read, search, cross-user filtering and single-message delete. | Direct v3 HTTP in the bridge. No cloud backend, Proxy, Hub, embedding service or LLM extraction. |
| Hy-Memory 2.0.17 | The additional SDK passed the same contract with local Qdrant and simulated embeddings. | This is a separate project from TencentDB Agent Memory. |

The external runs also checked these gates with the same test body. These
are behavioral checks on the record API, with no second client API for
provider management.

| Gate | Observed effect |
| --- | --- |
| Declared | The binding had an unresolved secret. Search returned 503 without dispatch. |
| Unsupported | Search was absent from adapter capabilities. The service returned 400 without dispatch. |
| Authorized | The operator allowed egress, operation and credential. A wrong bridge bearer returned 503. |
| Callable | The bridge counted authenticated writes, exact reads, searches and deletes. A foreign account could neither retrieve nor forward a delete for the ID. Bob independently saved the same event key. |
| Disabled | Disabling egress denied fresh HTTP and MCP requests, with an unchanged bridge count before and after restarting CueMesh. Bob could still read his record. |

A closed provider port returned 503 for search and write. Removing the
binding exposed no fallback copy. A chat turn completed via the deterministic
ACP child during the outage. With the provider active, an ordinary chat
turn did not send any bridge request. The provider was available for deletion.
Separate SDK restart tests in [test_offline_sdk.py](../examples/memory/test_offline_sdk.py)
found that both Mem0 and Hy-Memory retained the sample in native history
after it disappeared from active reads and search. See [retention and setup](memory-providers.md).

## Desktop client module

A follow-up run on Windows x64 build 26100 used the changes on top of
`c451f62` and the original DCC Buddy Desktop 0.1.15
`src/api/cuemeshClient.ts` (SHA-256
`3f1221ba3191de0fd992437971784cb70c6be43080743de65d368bc867e74d2c`).
The [Node harness](../tests/e2e/fixtures/desktop_memory.mjs) used the
Desktop checkout's esbuild 0.25.12 to bundle that entry into an isolated
temporary directory. Node 22.22.3 invoked only the public constructor,
`updatePersonalMemory` and `recallPersonalMemory`. It used the module's
normal fetch transport without aliases, stubs or request interception.
The CueMesh debug binary had SHA-256
`2719c3334d40940796d590b6a07d9373fec84d18657a2262e3a5eb99a1d2c659`.

The [test](../tests/e2e/desktop-memory.py) used the client's default
`voxy-lead` agent and confirmed a different agent remained local.
It started a local issuer, signed
separate short-lived credentials for the Desktop module and an HTTP records
client, and verified both mappings through `/api/v1/accounts/me`. Both were
authorized for the same account, tenant and workspace. A third process used
the isolated account's own static token with `cuemesh mcp`. No credential
for a provider was placed in any client environment.

| Provider | Verified end to end | Test boundary |
| --- | --- | --- |
| Mem0 OSS 2.2.1 | Passed with the SDK, Qdrant client 1.20.1 and the loopback bridge. | Synthetic embeddings, no hosted model. |
| TencentDB Agent Memory | Passed with standalone MemoryCore 1.0.2-beta.1, SQLite FTS5 and v3 strict isolation. | No cloud backend, model extraction or external credentials. |

On both providers, the module saved one text fact and returned its opaque
source. The HTTP records and MCP clients found and read that source. Exact
deletion from Desktop removed it from those clients while a second fact survived.
Deleting the second fact via MCP left all searches empty. A different
account's delete returned 404. A keyword delete returned 400. Neither
attempt reached the provider. Revoking the workstation mapping returned
401 on its next save and search while the independent HTTP identity remained
authorized. Egress denial returned 403 and a closed bridge port returned 503.
The test compared the local memory file before and after remote changes.
Topics, generated index links, browser events, feed saves, summaries and
pre-existing notes produced no bridge writes.

On the original binary, recall returned a local topic despite the requested
opt-in. With the change, provider recall excluded the topic and returned
an empty list before the first external save. Turning the flag off restored
the local result. This verifies a client module running headlessly. It does
not test the installed Desktop UI, Tauri native HTTP transport, a browser
view, DCC panels, or the text of any confirmation shown to a user.

### Background Blender read-back

The optional [Blender probe](../tests/e2e/fixtures/blender_memory.py) ran
inside Blender **5.2.3 LTS** (build `e13b728c6880`, embedded Python 3.13.13)
on Windows with the same Desktop module and CueMesh binary identified above.
It used a distinct short-lived identity mapped to the same account, tenant
and workspace. The expected fact text stayed in the parent test process.

| Backend | After the Desktop save | Fresh Blender process after the Desktop delete |
| --- | --- | --- |
| Mem0 OSS with local Qdrant and synthetic embeddings | Provider search found the source and the exact text digest matched | Search excluded the source and the exact read returned 404 |
| TencentDB Agent Memory with local MemoryCore and SQLite FTS5 | Provider search found the source and the exact text digest matched | Search excluded the source and the exact read returned 404 |

Each launch used a fresh profile, factory startup, disabled auto-execution
and offline background mode. The script checked its profile paths before
reading the credential from stdin. It loaded this checkout's unmodified
Python SDK and made only GET requests to the loopback service. The SDK's
`token=` option sends two headers, so the fixture uses its internal
`_exchange` transport with the single Bearer header required for mapped
identities. Read-only describes the requests. The mapped account retains
its normal permissions. This exercised the real Blender runtime without a
panel, rendering or Desktop UI automation.

An additional Mem0 run used the already verified
P:/codex/cuemesh-1227/e5-isolated lab. The test copied no model assets and
did not alter that directory. A disposable Mem0 worker launched the lab's
venv/Scripts/python.exe and tools/context_recall/embed.py --stdio
against the lab's read-only model directory. A small in-process Mem0
embedder adapter forwarded only query and passage JSONL requests to
that worker. The Desktop save, Blender read-back and delete flow passed with
real multilingual-e5-small CPU vectors. The run observed 13 query and 2
passage vectors. Its provider and vector data stayed in the test's private
directory. The normal Mem0 test keeps its deterministic loopback embedder
and remains the default CI fixture, so it needs no model or shared cache.

With the local provider dependencies from the reproduction steps below,
set `$desktopCheckout` to an unmodified Desktop checkout with its dependencies
installed. Omit either provider argument to run only the other one. Omit
`--blender` to run the Desktop, HTTP and MCP checks without a DCC host.

```powershell
vx python -IB -X utf8 tests/e2e/desktop-memory.py --binary $binary `
  --desktop $desktopCheckout --node $nodeExecutable `
  --mem0-python $mem0Python --memorycore $memoryCoreDirectory `
  --blender 'C:\Program Files\Blender Foundation\Blender 5.2\blender.exe'
```

To add the already verified offline E5 run, append
--mem0-e5 P:/codex/cuemesh-1227/e5-isolated. The harness requires
--mem0-python as well. It reads the existing model and venv and never
writes to that directory.

## Plugin hosts

[The plugin test](../tests/e2e/plugin-capability.py) starts an authenticated,
read-only [MCP fixture](../tests/e2e/fixtures/plugin_runtime.py). It counts
all MCP requests and successful tool calls separately.

| Host or surface | What the run established |
| --- | --- |
| Spawned CueMesh MCP Apps host | An anonymous management read returned 401. All five [effective states](plugin-effective-capability.md) were observed. An MCP tool error left the binding authorized. A real open and follow-up call reached the provider. Disabling denied the old handle, a fresh open and a new session with zero new provider requests. Re-enable did not restore the handle. Restart preserved the preference and a peer could still call. |
| Claude CLI adapter | CueMesh launched a fixture process that read its stream-json input and projected MCP config, then called the provider independently. The isolated account used its own credential. An account without a grant received no binding or host token. After disable, fresh child processes had no binding before or after restart. The peer still called. Claude Code itself was not launched. |
| Legacy generic MCP management adapter | Listing returned `unknown` and dispatch returned 501 with no upstream requests. Neither served as evidence of revocation. |
| External MCP client | The separate stdio process exercised `memory_records` on the full `/mcp` surface. This does not expose arbitrary plugins on the Super Agent surface. |
| Codex and generic ACP | Rust configuration tests only. No live host dispatch claim. |
| CueMesh Desktop, Web UI, DCC Buddy panels, Motik and other installed hosts | No GUI or installed-host acceptance was performed. The HTTP and stdio clients exercise the service boundary only. A Desktop-to-Web or Desktop-to-panel round trip still requires authorized host verification. |

## Reproduce

Start in the repository root. The default runs need the binary and Python.
The optional tests skip backends whose paths are omitted.

```powershell
vx cargo build --locked --bin cuemesh
$target = if ($env:CARGO_TARGET_DIR) { $env:CARGO_TARGET_DIR } else { 'target' }
$binary = Join-Path $target 'debug/cuemesh.exe'
vx python -IB -X utf8 tests/e2e/plugin-capability.py --binary $binary
vx python -IB -X utf8 tests/e2e/memory-providers.py --binary $binary
```

Install
`mem0ai==2.2.1 qdrant-client==1.20.1` and
`hy-memory==2.0.17 qdrant-client==1.20.1` in separate Python 3.12 environments.
Use the pinned upstream MemoryCore checkout with its Node dependencies
installed and a Node build supporting SQLite FTS5. The test launches its own
gateway using `node --import tsx src/gateway/server.ts`. Set the four paths
below to these local installations.

```powershell
vx python -IB -X utf8 tests/e2e/memory-providers.py --binary $binary `
  --mem0-python $mem0Python --hy-memory-python $hyPython `
  --memorycore $memoryCoreDirectory --node $nodeExecutable
& $mem0Python -IB examples/memory/test_offline_sdk.py mem0
& $hyPython -IB examples/memory/test_offline_sdk.py hy-memory
vx python -B examples/memory/test_bridge.py
vx python -B examples/memory/test_tencentdb.py
```

The SDK workers use Python socket guards and synthetic local embeddings.
The [wire tests](../examples/memory/test_tencentdb.py) inject malformed or
foreign responses, a permissive isolation policy and a failed purge with a
local HTTP double. They complement the standalone service run.
