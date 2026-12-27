# Plugin effective capability and revocation

`GET /api/v1/connections` reports what the authenticated account can do on
the **session MCP Apps surface**. A row describes one declared binding. The
result does not prove a native CLI or a different adapter made a call.

| `effective_capability` | Evidence |
| --- | --- |
| `unsupported` | The agent declares MCP or tools unsupported, or its catalog transport is not Streamable HTTP. |
| `disabled` | The stored preference is off, or the binding defaults to off and has no override. |
| `declared` | The endpoint is unusable or a required credential cannot be resolved for this account. |
| `authorized` | Local policy and configuration allow an attempt. Upstream authentication and availability are still unproven. |
| `callable` | A successful `tools/call` opened an app for this account, agent, plugin, endpoint and credential. |

Rows use the first applicable restriction. Only a row with a live successful
observation has `health_status: callable`. Other rows have `health_status: unknown`.
The additive `can_toggle` flag distinguishes bindings managed by CueMesh's
existing preference API from read-only entries. Use it before offering a toggle.
A provider's `isError: true`, an invalid result, a tool listing or a projected
config cannot establish callability.

## How the grant works

The [classifier](../crates/cuemesh-server/src/plugin_capability.rs) uses the
same preference snapshot and connection projection as the session surface.
An override read failure propagates. The account's own
[app registry](../crates/cuemesh-server/src/mcp_apps.rs) retains at most 64
open records for 20 minutes. Eviction, expiration or a process restart removes
the observation. A fresh successful call can establish it again.

Both `DELETE /api/v1/connections/{id}` and
`POST /api/v1/agents/{id}/plugins/{plugin_id}` with `{"enabled":false}`
revoke existing app handles for that binding. Opening an app rechecks
the current grant after discovery and before dispatch. A success that arrives
after revocation cannot issue a new handle, even after re-enable. A tool
already sent to an upstream cannot be recalled.

The service resolves `token_env` through the [account secret lookup](adr/0008-local-multi-account-isolation.md#account-environment-variables).
A bearer requires HTTPS or a literal loopback address. Service credentials
are withheld. Missing credentials omit the binding. The CLI launch environment
removes catalog token variables and supplies only the allowed bindings.
Direct mounts are limited to the default account without isolation or an
operator resource policy. Claude and Codex arguments contain variable names.
ACP receives a bearer in the HTTP descriptor only after negotiation.
Credential rotation changes the warm Codex reuse key. A process that already
received a credential can retain it until closed. Revoke it at the provider
when needed.

For other accounts, isolated homes or a configured policy, the runtime gets
an expiring loopback URL. CueMesh keeps the upstream URL and bearer, checks
the admitted and current grants on every call and resolves the current
account credential before forwarding. Disabling a binding invalidates old
mounts even after re-enabling. Native traffic never serves as proof of a
successful MCP Apps call. Diagnostics and connections include the effective
`access_mode` and `access_source`. A read-only binding permits only the
operator's exact tool names. Independent host configs and other installations
are outside CueMesh's grant.

## Verification

```sh
vx cargo test --locked -p cuemesh-server --lib -- plugin_capability mcp_apps plugins::
vx python -IB tests/e2e/plugin-capability.py --binary path/to/cuemesh
```

The [router suite](../crates/cuemesh-server/src/plugin_capability/conformance.rs)
covers all five states, sibling agents, old handles, fresh sessions, preference
persistence and a delayed provider response. The
[standalone fixture](../tests/e2e/plugin-capability.py) starts the shipping
binary and a read-only MCP provider. It counts successful calls and all
upstream requests, then checks that fresh probes cannot even start discovery
after disable. The [Windows matrix](provider-conformance.md) records exactly
which processes were run, including the separate memory contract.
