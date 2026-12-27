# Sync selected memories between a desktop and a hub

Use this opt-in mode for an account that needs to work offline and share
selected notes with its other devices or team. The desktop keeps its own
SQLite database. The hub uses the service's central PostgreSQL or SQLite
store. Each device has its own node ID, durable queue, push position,
personal pull position, team pull position and error state per local account.

The [single-owner protocol](hybrid-sync.md) still works with its original
settings and grant format. It uploads more than memories and automatically
backfills existing data. The scoped protocol **never backfills private data**.
Its node credentials cannot use the single-owner routes, or vice versa.

| Scope | Visibility and behavior |
|---|---|
| `local_only` | Default for writes and searches. Private to this local account. No upload, even of the key when deleted. Existing notes start here. |
| `personal_cloud` | This hub account, tenant and user across authorized devices. New notes and retirements replicate both ways. Personal notes are also available to existing local agent recall. |
| `team_shared` | A separate collection keyed by tenant. A grant needs `read` or `write` to download or recall it, and `write` to add or retire a team note. Team notes stay out of personal agent prompts. |

## Pair a desktop account

1. Set `CUEMESH_ACCOUNTS_DIR` to a persistent private directory on each
   service before provisioning accounts. Keep that setting across restarts.
   Create the isolated accounts on the desktop and hub using the
   [account API](adr/0008-local-multi-account-isolation.md). For this example
   the desktop account is `work` and the hub account is `alice`. Each has its
   own account credential. The hub account must be active and non-default.
   The desktop may also map `default` if it is not running single-owner sync.
2. On the desktop, set `CUEMESH_SYNC_ACCOUNTS_FILE` to a private JSON file.
   Supply a fresh high-entropy `cm_node_` bearer in the environment variable
   named by `token_env`. Use 32–128 URL-safe letters, digits, underscores or
   hyphens after the prefix. Only `CUEMESH_SYNC_TOKEN_*` names are accepted.
   Use one token per device and local account. Keep raw tokens out of files,
   logs and command history.

```json
[
  {
    "local_account": "work",
    "hub_url": "https://hub.example.com",
    "token_env": "CUEMESH_SYNC_TOKEN_WORK",
    "binding": {
      "account_id": "alice",
      "tenant_id": "studio",
      "user_id": "user-42"
    },
    "team": "read"
  }
]
```

3. Start the desktop service. Authenticate with the **work account** and read
   `GET /api/v1/sync/memory/status`. Copy its `node_id` and check
   `mapping.binding`. The origin must use HTTPS except for tests on literal
   loopback IPs. The database pins the local account, origin and remote
   identity. A different pairing requires a separate account database. This
   protects queued records and downloaded notes from accidental reassignment.
4. Start the hub with `CUEMESH_SYNC_NODES_FILE` set to a private file
   (initially `[]`). Add a row using the desktop node ID and the 64 lowercase
   hex digits of SHA-256 over the entire bearer. The following placeholders
   must be replaced. Publish the file atomically.

```json
[
  {
    "node_id": "<desktop account node UUID>",
    "token_sha256": "<lowercase SHA-256>",
    "memory": {
      "binding": {
        "account_id": "alice",
        "tenant_id": "studio",
        "user_id": "user-42"
      },
      "team": "read"
    }
  }
]
```

5. For a second device, add its own node ID and digest with the same
   `memory` grant. Use identical binding and permissions for all devices
   belonging to one hub account. To share team notes with a coworker,
   provision another hub account and user in the same tenant. Set `team`
   to `none` (default), `read` or `write` on each side. The desktop can
   restrict access further. The hub always enforces its own grant.

A service can run several desktop mappings plus the existing default-account
node. A hub cannot also be a node. Never enable the original single-owner
node setting on a database reserved for scoped sync. Keep the original
single-owner setup for databases that already use it.

## Write, promote, recall and retire

Use the account token on the desktop. All examples below use the base path
`/api/v1/sync/memory/agents/maya`. Replace `maya` with the agent namespace.
Scope and authorization come from the authenticated account and local
configuration. Requests cannot supply a bearer, origin, account or tenant
in their JSON.

| Request | JSON or behavior |
|---|---|
| `POST` to the base path | `{"memory":{"source":"notes","event_key":"asset-1","content":"Use centimeters","priority":2}}` creates a local note. Read `memory.id` from the response. |
| `POST /promote` | `{"local_id":7}` explicitly enrolls an existing local note in personal sync. Repeating it is safe. |
| `POST` to the base path | `{"scope":"personal_cloud","memory":{"source":"notes","event_key":"asset-2","content":"Use frames"}}` writes a new personal cloud note. Use `team_shared` for a team write. |
| `POST /recall` | `{"scope":"personal_cloud","query":"frames","limit":12}` searches local private and personal notes, then the matching remote personal space. The limit is 1–32. Team recall searches only team notes. A `local_only` query never contacts the hub. |
| `DELETE /local/7` | Forget the local note with this native ID. A promoted note also queues a personal retirement. |
| `POST /retire` | `{"scope":"personal_cloud","source":"notes","event_key":"asset-2"}` retires the scoped key even if the add has not yet arrived. Team retirement requires write access. |

On the hub the authenticated `alice` account uses the same scoped add, recall
and retire requests to work directly in its assigned central collection. A
current grant for that account defines the binding and team permission.
Promotion is a desktop operation. The original owner-only feed, hot memory
and sync administration routes keep their existing access rules on SQLite.
Account sync uses the actual account credential. An individual member
credential or an external role label does not authorize changing that pairing.

On a PostgreSQL hub, each account has a private schema for local data.
The operator's scoped collections use the verified binding's exact personal
key, plus the team key only when permitted. They have a separate database
policy for reads and writes. Polls and uploads by several devices sharing
one user grant count against the same account and user request budgets.

A hybrid response labels every item with `origin` (`local` or `remote`) and
`scope`. A downloaded replica counts as local. The node checks each remote
candidate's space, agent, query and stored SHA-256 digest, including its
natural key and content. A recorded local digest takes precedence. Local
tombstones suppress stale server results and verified server tombstones
suppress stale local matches. The query and already-shared matching keys
go to the designated hub. Private keys and private note contents do not.

| `remote_status` | Interpretation |
|---|---|
| `not_requested` | A private search or a direct hub read. |
| `available` | The authorized hub responded. |
| `remote_unavailable` | Connection, authorization, timeout or protocol failure. Local results are returned with `complete:false`. |
| `disabled` | The mapping is paused or absent. A personal search returns cached results with `complete:false`. |
| `invalid_results` | Unverified results discarded. The remaining page has `complete:false`. |

Always check `complete`, including when the page is full. The remote phase has
a three-second deadline and never switches to another backend. Digests detect
changed records. They are not signatures from an independent authority. Use
a trusted hub and TLS.

## Pause, revoke and troubleshoot

- `PUT /api/v1/sync/memory/enabled` with `{"enabled":false}` pauses this
  account after in-flight requests finish. The pause survives restarts.
  Send `{"enabled":true}` to resume. Local writes remain available and
  pending changes retain their sequence numbers. To disable a mapping at
  startup, remove the row or set `"enabled":false` and restart the desktop.
- Remove a node's row from the hub grants file to revoke its next request.
  Revocation stops delivery and remote reads. It cannot erase content already
  downloaded by an authorized device. A malformed or ambiguous file fails
  closed. Revoking the local account also stops its worker.
- Check `GET /api/v1/sync/memory/status` for `enabled`, `status.pending`,
  `status.last_error_code`, `status.pull_after` and `mapping.team_after`.
  Verify the mapping and credentials for `unauthorized`, `node_mismatch` or
  `memory_binding_mismatch`. A changed hub lineage or reused upload sequence
  with different content stops transfer. Investigate restored databases
  before re-pairing.
- Read `GET /api/v1/sync/memory/conflicts` and acknowledge an informational
  conflict with `POST /api/v1/sync/memory/conflicts/{id}`. Memory keys are
  immutable per space and agent. A different value needs a new event key.
  A queued team change denied after a permission downgrade stays local and
  is reported as `team_write_denied`.

## Storage and transport boundaries

Local mutations and outbox entries commit together. The hub stores one latest
value or permanent tombstone per space, agent, source and event key. Replayed
uploads return their durable receipt for the same principal, node and origin
sequence. Pull cursors advance with applied records in a single transaction.
A private key collision never grants permission to upload or retire that
private row. Team and personal collections can use identical natural keys.

Scoped node bearers work only on `/api/v1/sync/hub/memory/` with `GET hello`
and `POST push`, `POST changes`, `POST recall`. Each POST reasserts the
identity and lineage from the handshake. The hub checks these against its
current grant and database. It does not use tenant headers for routing.
Legacy node grants omit `memory` entirely. Explicit null or partial grants
do not enable legacy access.

The [memory provider ledger](memory-providers.md) (`.memory-v1.sqlite`),
provider bindings, bridge credentials and external records stay local.
A native agent note created through a provider can be explicitly promoted
by its local ID. This copies just the selected note. The bridge remains
loopback-only. Scoped memory sync does not replicate sessions, feed history,
subscription settings, personal files, provider configurations or execution
state.
