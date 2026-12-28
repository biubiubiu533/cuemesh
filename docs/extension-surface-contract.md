# Surface action extension contract (vNext candidate)

This is a versioned catalog for host-authored actions. It is transport-neutral
and independent of Desktop UI or any particular DCC. The Rust boundary parser is
`cuemesh_core::surface_contract::SurfaceCatalog::parse`. Integration into the
authenticated Surface Bridge and official host SDKs is a separate migration;
this candidate does not yet enable third-party action execution.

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
  positive, and an advertised catalog contains at most 64 actions.
- Both schema fields contain JSON objects. The parser validates the catalog
  envelope, not the host's business rules or full JSON Schema semantics.
- `requestedAccess` maps to the existing read/change operation; it is neither
  a grant nor proof of completed local approval. Authorization must come from the
  already authenticated sender and independently granted scope. The server
  cannot treat host-declared "read" or `available` as permission.
- `available: false` preserves discovery metadata but prevents action lookup.
  The host must supply a fresh revision when its registration changes. Invocation
  and receipt binding to the live connection/revision will be added at the
  existing Surface Bridge boundary.

The sample is deliberately generic. No new scheduler, dynamic code loader or
legacy UI transport is introduced by this contract.
