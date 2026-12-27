# ADR 0008: Local Multi-Account Isolation on a Single CueMesh Service

- **Status**: Accepted
- **Date**: 2026-12-10
- **Related**: [ADR 0001](0001-local-first-enterprise-middleware-boundaries.md), [ADR 0002](0002-bitter-lesson-memory-and-personal-agent-mesh.md)

## Context

CueMesh is designed local-first: a single `cuemesh serve --mode local` daemon runs on a user's machine with zero-login loopback access for the default local owner.

However, as CueMesh is embedded into desktop apps, CLI integrations, and external tools, a single local CueMesh service increasingly needs to serve **two or more distinct accounts** (for example, `work` and `personal`, or two external client accounts) on the same host without running duplicate daemons or risking cross-account data leakage.

In the previous single-owner architecture, all sessions, messages, runs, events, usage records, settings, SQLite FTS5 indexes (`messages_fts`), read-only SQL queries (`query_memory_readonly`), personal memory files (`personal/<agent_id>`), interactive artifacts (`artifacts.sqlite3` + `blobs/`), and in-memory session/approval state lived in one shared store, and `x-cuemesh-tenant-id` in Relay/Mesh was trusted directly from request headers.

## Decision

### 1. `AccountScope`: One Arc, Not Thirteen Field Assignments

Every account-private resource lives on a single `Arc<AccountScope>` (`crates/cuemesh-server/src/accounts.rs`); `AppState` holds one `scope` field and derefs to it, so `state.store`, `state.acp_sessions`, `state.account_secrets` and friends resolve through the active account without any call-site change.

- `AppState::for_account_id(id)` is a **single `Arc` swap**. A newly added account-private resource cannot be forgotten in one place and leaked in another.
- Host-global resources (manifest directory, adapters, relay hub, process master key, audit sink, account registry) stay on `AppState` itself and are shared by every account.
- A regression test asserts that two scopes share no `Arc` allocation and derive different artifact capability keys.

### 2. Fail-Closed Scoping

`accounts::ScopedState` is the only extractor that yields an account-scoped `AppState`, and it **requires** a `ScopedAppState` request extension produced by an authentication middleware. Without one the request is rejected with `401 Unauthorized`; it never silently falls back to the `"default"` account.

Two middlewares produce that extension:

- `authenticate` — the global layer for `/api/v1/*`.
- `accounts::artifact_scope` — for the sandboxed artifact viewer/runtime routes, which are intentionally mounted outside the global layer so opaque-origin iframes can load them.

### 3. Principal-Scoped Authentication & Credential Separation

- Every authenticated request resolves to a `cuemesh_core::platform::Principal` injected into Axum request extensions alongside its `ScopedAppState`.
- **Default local owner (`"default"`)**: Existing zero-login loopback mode (when `state.token.is_none()`) and the instance owner token continue to resolve to `Principal::local_owner()` (`tenant_id = "default"`, `roles = ["owner"]`). Existing installations require zero configuration or migration.
- **Isolated account tokens (`cm_acct_<id>_<secret>`)**:
  - Provisioned by the instance owner via `POST /api/v1/accounts`, rotated via `POST /api/v1/accounts/{id}/rotate-token`, and revoked via `DELETE /api/v1/accounts/{id}` (purging data additionally requires `confirm=<id>`).
  - Stored on disk (`<accounts_dir>/accounts.json`, permissions restricted on every platform) only as SHA-256 digests and verified in constant time.
  - Any request presenting an invalid or revoked `cm_acct_` credential is **always rejected with `401`** and never falls through to anonymous local mode.
  - Non-owner accounts (`roles = ["account-user"]`) are denied (`403 Forbidden`) access to `/api/v1/accounts` administration endpoints; they may only inspect their own identity at `GET /api/v1/accounts/me`.
- **Anti-spoofing in Relay**: a non-default account is bound to its authenticated `Principal.tenant_id`. In the relay hub handshake, a client-supplied `x-cuemesh-tenant-id` only selects a tenant the presented credential already authorizes — the relay operator token may register any tenant, a `cmfed1` federation peer is pinned to its own local `relay.json` tenant, and a mismatching header is rejected with `403`.
- **[External identity](../external-identity.md)**: an optional operator file binds verified OIDC and gateway subjects to existing isolated accounts. The internal subject `account:<id>` selects the account even when its mapped tenant ID differs. Configuring the file disables anonymous owner access. Token rotation also invalidates earlier external assertions.

### 4. Physical Storage & Runtime Partitioning

Each non-default account gets a separate workspace under `<accounts_dir>/<account_id>/`.
On SQLite the files follow this layout. PostgreSQL replaces both metadata
databases with [a private schema](#9-shared-postgresql).

| Surface | `"default"` (Legacy Root) | Isolated Account `<id>` |
| --- | --- | --- |
| Relational DB (sessions, messages, runs, events, usage, settings, FTS5) | `<CUEMESH_HOME>/data/cuemesh.db` | `<accounts_dir>/<id>/cuemesh.db` |
| Personal workspace (`IDENTITY.md`, `MEMORY.md`, `episodes.json`, `trace.jsonl`) | `<personal_dir>/<agent_id>/` | `<accounts_dir>/<id>/personal/<agent_id>/` |
| Interactive Artifacts (`artifacts.sqlite3` + CAS `blobs/`) | `<CUEMESH_HOME>/artifacts/` | `<accounts_dir>/<id>/artifacts/` |
| In-memory runtime state (ACP sessions, hot memory, approvals, SSE channels, identity locks) | Root `AccountScope` | Dedicated `AccountScope` |
| Artifact capability HMAC key | `HMAC(master, "default")` | `HMAC(master, "<id>")` |
| Scheduler lane quota | Root scope semaphore | Per-account semaphore |
| `model-api` provider secrets (`token_env` / `headers_env`) and OpenMausBot keys | Process environment | Per-account secret store → [account environment variable](#account-environment-variables) → host env **only when `inherit_host_secrets: true`** |

The background scheduler claims and executes queued tasks, dispatches bot schedules and ticks the personal scheduler for the root scope **and** every active isolated account, each inside its own scoped `AppState` and its own lane quota. The personal scheduler's 10s throttle is keyed by `account_id` so one account's tick never suppresses another's.

### 5. Artifact Capability Tokens Are Account-Bound

Capability tokens are minted and verified with the **account's derived key** (`accounts::derive_capability_key(master, account_id)`), not the process master key, and their payload is `(account_id, artifact_id, version, expiry)`. A token minted for one account therefore cannot verify under another, even for an identical artifact id. `/_blob/{sha256}` and `/a/{id}/v/{version}/{file}` additionally require host credentials or a capability token whose artifact version actually references the requested blob.

### 6. Secrets at Rest

Per-account `model-api` secrets are stored as an AES-256-CBC + HMAC-SHA256 (encrypt-then-MAC) bundle keyed from `CUEMESH_ACCOUNTS_KEY`, resolved once per process so a mid-process change cannot encrypt with one key and decrypt with another. When no master key is configured, the bundle falls back to the permission-restricted plaintext file and the API reports `secrets_encrypted_at_rest: false`; an authenticated-but-undecryptable bundle fails loudly instead of silently degrading to "no secrets".

#### Account environment variables

The account secret store takes precedence over `CUEMESH_ACCOUNT_<ID>_<VAR>`.
For lowercase alphanumeric account IDs, use the uppercase ID as before.
For IDs containing `-` or `_`, use a leading underscore followed by the
uppercase hexadecimal encoding of the entire ASCII ID. The leading underscore
separates encoded IDs from all valid plain IDs.

| Account | Environment variable for `API_KEY` |
| --- | --- |
| `studio` | `CUEMESH_ACCOUNT_STUDIO_API_KEY` |
| `team-a` | `CUEMESH_ACCOUNT__7465616D2D61_API_KEY` |
| `team_a` | `CUEMESH_ACCOUNT__7465616D5F61_API_KEY` |

Both punctuated IDs previously mapped to `TEAM_A`. Move that credential
to the intended account's secret store or rename its variable before upgrading.
CueMesh ignores the old ambiguous spelling for both IDs.

### 7. Audit

`AppState::audit` is a pluggable `cuemesh_core::platform::AuditSink` (no-op by default, replaceable via `AppState::with_audit_sink`). Account creation, token rotation, secret updates, revocation and purge emit structured `AuditEvent`s carrying the acting `Principal`.

### 8. Host-Global vs. Account-Private Boundaries

- **Account-private** (physically isolated per `AccountScope`): sessions, messages, runs/tasks, events, usage, personal memory & identity, FTS5 search, `query_memory_readonly`, settings, artifacts, approvals, capability keys and per-account `model-api` secrets.
- **Host-global** (shared read-only capabilities on the local machine): installed CLI binaries, base team manifests (`AppState.directory`), and local DCC-MCP Gateway processes. Future host-level process/DCC mutations can be further gated by `PolicyEngine` + `Principal.roles`.

### 9. Shared PostgreSQL

We chose **one schema per storage account**. For local credentials the
account is also the tenant. [External identity](../external-identity.md)
can map several separate accounts to the same organization. Its tenant and
workspace labels never choose the schema, event registry or quota bucket.
This preserves account-local primary keys, immutable memory source keys,
transactional Inbox triggers, synchronization cursors, foreign keys and
advisory locks. The DSN's original schema remains the default owner's namespace.
For another account the root store derives a bounded schema name from the
root namespace and the full account ID. Only a principal resolved from an
active registry record can select it during service operation.

Every handle pins its schema. One bounded pool serves all handles, including
private artifact metadata and a separate catalog for tool output. Each operation
sets a single-schema search path and a tenant setting. Workers clear both after
use and discard connections that fail cleanup. Forced row security on every
CueMesh table compares the setting with a schema literal, including on a
qualified table reference. An unbound application session cannot see tenant
rows. The service requires a trusted, non-bypass database role for shared use.
No untrusted SQL can reach the driver. The read-only memory API translates a
small projection grammar into parameterized queries. Native search indexes
and the substring fallback both use the same scoped connection.

The [scoped sync hub](../scoped-memory-sync.md) is the exception to ordinary
account-local storage. It keeps personal and shared records in the operator's
central sync tables. A verified node or account grant obtains only a memory
view. A second restrictive policy permits the exact personal key and, when
granted, the team's key. A read grant cannot write team records. The view
cannot see operator sessions, coding receipts, notifications or private
memories. Node-side outboxes and cursors stay in each node account's store.

For PostgreSQL, an approval's optional `account_id` can only confirm the
authenticated account. The instance owner may decide default-account
approvals. An isolated account needs a member explicitly granted approval
authority. Ordinary member and automation credentials cannot decide approvals.
An external role label such as `approver` carries no human approval grant.
The existing SQLite owner workflow remains available locally.

### 10. Resource sharing

The admission identity is `Principal.subject_id` within its tenant. Operator
provisioned members have distinct identities. An account token represents
one shared subject. External mappings can name a stable internal `user_id`
to split that account's budget. The gateway uses its authenticated app grant. Request
and model attempts have separate per-minute budgets. Both counters are
checked and updated atomically in the tenant store.

The scheduler rotates across accounts after every successful claim. Within a
shared account the least recently served eligible subject goes first. A
private task column preserves attribution across retries and restarts. The
existing session, host and runtime fences still apply. An independent user
can progress even behind an older, saturated user's backlog. This policy
does not reorder turns sharing the same session.

See [PostgreSQL operations](../postgresql.md#shared-accounts) for role
requirements, the offline import procedure and limits.

## Consequences

- **Isolated queries**. Separate SQLite files isolate local SQL and FTS5
  searches. PostgreSQL uses a pinned schema, forced row policies and
  restricted projections for read-only SQL.
- **Fail-closed by construction**: forgetting a scope on a new route produces a `401`, not a silent cross-account read; adding a new account-private resource means adding one field to `AccountScope`, not touching a hand-written assignment list.
- **Zero migration for single-user mode**: Users who never create additional accounts experience identical file paths, endpoints, and zero-login loopback ergonomics.
- **Clean cloud/external extension**: External tools, Desktop profiles, or multi-account bridges can share one local CueMesh daemon simply by provisioning an account token and passing `Authorization: Bearer cm_acct_...`.

## Known Gaps

- Schema migrations run per account. Metadata is shared on PostgreSQL, while
  the account registry, CAS blobs and personal workspaces still need persistent
  storage mounted consistently across service instances.
- The audit sink defaults to no-op; a durable local JSONL sink is a follow-up.
