# Surface action extension contract (vNext candidate)

This is a versioned catalog for host-authored actions. It is transport-neutral
and independent of Desktop UI or any particular DCC. The Rust boundary parser is
`cuemesh_core::surface_contract::SurfaceCatalog::parse`. The candidate connects this catalog to the authenticated Surface Bridge;
official host SDK migration and release qualification remain outstanding.

A host can describe a new action without adding a product-specific action enum:

```json
{
  "contract": "cuemesh.surface-actions.v1",
  "provider": "studio.tools",
  "revision": 1,
  "actions": [
    {
      "id": "studio.tools/set_marker",
      "requestedAccess": "change",
      "requiresLocalApproval": true,
      "available": true,
      "inputSchema": {
        "type": "object",
        "properties": {
          "enabled": { "type": "boolean" }
        },
        "required": ["enabled"],
        "additionalProperties": false
      },
      "outputSchema": {
        "type": "object",
        "properties": {
          "confirmed": { "type": "boolean" }
        },
        "required": ["confirmed"],
        "additionalProperties": false
      }
    }
  ]
}
```

- The contract identifier must match exactly. Unknown or old versions are
  rejected, with no fallback to a previous parser.
- Provider IDs use the existing harness identifier syntax. Each action ID must
  use the provider's namespace and a unique local name. The revision is
  positive, action IDs are at most 64 bytes, and a catalog contains at most 64 actions.
- Both schema fields contain JSON objects. The parser validates the catalog
  envelope, not the host's business rules or full JSON Schema semantics.
- `requestedAccess` maps to the existing read/change operation; it is neither
  a grant nor proof of completed local approval. Authorization must come from the
  already authenticated sender and independently granted scope. The server
  cannot treat host-declared "read" or `available` as permission.
- `available: false` preserves discovery metadata but prevents action lookup.
  The host must supply a fresh revision when its registration changes. The private registration has its
  own correlation ID, changed on revision, withdrawal, or connection/session
  change. An invocation and its receipt are bound to that registration.

The sample is deliberately generic. No new scheduler, dynamic code loader or
legacy UI transport is introduced by this contract.

## Candidate transport and continuous test

Publish the example as `extensionCatalog` in the existing authenticated
`POST /api/v1/client/state` payload, with the connection header from the
targeted SSE stream. The catalog is private to that connection, not included
in the account-wide snapshot. The operator must first mount and enable the
matching provider in the harness with "contract": "cuemesh.surface-actions.v1" in its config. Advertising an ID that matches a built-in or unrelated enabled plugin cannot opt that plugin into this protocol. In the candidate the generic
`surface_actions` automation MCP tool requires the existing change grant for
both discovery and invocation, plus the existing provider-specific policy and deployment grants; a provider cannot downgrade this by declaring
a read operation.

Call `surface_actions` with `{"operation":"discover"}`. Invoke with
`{"operation":"invoke","catalogId":"<from discovery>","action":"studio.tools/set_marker","params":{"enabled":true}}`.
The host receives the action and `catalogRevision` on its authenticated
stream, validates the schema and performs any required local approval, then
returns a typed receipt with the same action ID, sequence, action and catalog
revision. A verified transport receipt is **not** an independently verified
host effect or approval. The generic caller reports `receiptVerified`
separately and does not automatically retry uncertain actions.

A changed catalog needs a newer revision on a live connection. Withdrawing the
catalog, changing session or reconnecting invalidates old bindings. The host
SDK must negotiate before dispatch and the coordinated release removes the
old Desktop-specific entrypoint; the isolated candidate is incremental.

The existing Linux Rust contracts job runs the workspace tests. The Windows
Rust contracts job also runs the surface catalog, private Surface Bridge and
Desktop action regression filters. These fixtures exchange actual in-process
HTTP/MCP/SSE frames with simulated hosts; PC8 installed Desktop and official
DCC host acceptance remain separate.
