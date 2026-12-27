# PostgreSQL persistence

To give offline workstations their own local SQLite database while a PostgreSQL-backed hub aggregates and distributes data, see [hybrid local/hub sync](hybrid-sync.md). Point workstations at the hub's HTTPS API, never directly at this database.

CueMesh uses SQLite in its configured home by default. Set `CUEMESH_DATABASE_URL`
(or pass `--database`) to a `postgresql://` or `postgres://` URI to use a
separate PostgreSQL database. A PostgreSQL startup verifies the connection and
applies versioned migrations before binding the HTTP listener.

Set the URI through the deployment's secret environment, especially for
`daemon start` or `supervise`. Use a database and schema dedicated to CueMesh.
Set the role's database search path to the default account's CueMesh schema
and use the same root schema in every instance of this deployment.
The service's role needs to create and update schema objects for migrations and
read and write CueMesh tables afterwards. For example, configure
`postgresql://cuemesh:ENCODED_PASSWORD@db.example.com:5432/cuemesh?sslmode=verify-full`
and then launch the service with its normal command.

```sh
cuemesh serve --mode remote --bind 0.0.0.0:7474 --dir ./manifests
```

Use `CUEMESH_TOKEN` for remote access, as with SQLite. The normal CueMesh image
can connect to a separate container, an on-prem server, or a managed instance.
For Docker, inject the configured environment and keep your CueMesh files on
a separate volume.

```sh
docker run --rm -p 127.0.0.1:7474:7474 \
  -e CUEMESH_TOKEN -e CUEMESH_DATABASE_URL \
  -e CUEMESH_POSTGRES_POOL_SIZE=4 \
  -v cuemesh-runtime:/var/lib/cuemesh \
  "$CUEMESH_IMAGE"
```

## Direct upgrades from older releases

Stop all writers and back up the database and CueMesh home. Start the new
service on the same database. No intermediate binaries are needed. For the
primary store, SQLite uses `PRAGMA user_version` (zero for legacy files) and
PostgreSQL uses `cuemesh_schema_migrations`. Each backend locks the database
or schema, runs pending steps in order and commits them together. After a
failure, correct the cause and restart. A newer schema or a gap in PostgreSQL
history stops startup. Use a compatible binary or restore a consistent backup.
Older SQLite builds without this check cannot enforce downgrade protection.

SQLite completes its versioned steps before feature migrations run. On every
start it verifies that the subscription revision counter covers all active
subscriptions. If the counter is missing or behind after a partial restore,
recover a consistent snapshot instead of resetting the counter or editing
the schema version.

The CLI migrates before binding and publishes its endpoint only after sync
configuration succeeds. Embedded `serve` and `serve_until` use the same
startup sequence with a listener supplied by the host. An already pending
shutdown skips migration. If shutdown arrives during an upgrade, an embedded
host waits for the database operation to finish before returning without
starting workers. Hosts using the synchronous `router` alone must await
`store.migrate()` first. Isolated account databases upgrade on first open.
These steps leave manifests, personal files and external client databases in place.

### Rollback and recovery

A binary rollback does not reverse migrations. Never run different versions
against one writable database. Even if an old binary reads recent messages,
it can change data or omit newer records. Keep the upgraded home and database
intact and take a second snapshot before testing recovery.

1. Stop all services, supervisors and embedded writers. Keep credentials and
   outbound jobs isolated while checking a restored copy.
2. Restore the [pre-upgrade SQLite snapshot](inbox-and-settings.md#backup-and-restore)
   with `cuemesh backup restore --from before.cuemesh.sqlite --home ./recovery`.
   Use a new directory. For PostgreSQL, restore to a separate database.
3. Point the matching binary at the recovered home and check the database URL
   and manifest paths before starting. Verify sessions, pending work and
   external receipts before reconnecting. Post-snapshot writes remain in the
   upgraded database and must be reconciled separately. Restoring a snapshot
   cannot undo external actions. Check queued jobs for duplicate effects.

To exercise the SQLite boundary with synthetic data, run
`python tests/e2e/migration-roundtrip.py --legacy <v0.8.0-cli> --current <new-cli>`.
It tests session and message retention on separate restores, including a
legacy write on a disposable copy and byte-for-byte rejection of a future schema.
With a v0.12.0 legacy CLI, add `--with-issues` to verify the original issue ID
and comments after upgrade, separate restore and reopening with the new CLI.
Older clients reading the original settings document can miss later issue
edits once issue storage has moved to indexed tables.

## Connection budget

`CUEMESH_POSTGRES_POOL_SIZE` accepts an integer from 1 through 32 and defaults
to 4 per CueMesh service process. SQLite continues to use its local connection.
PostgreSQL opens the configured pool during startup and applies migrations
before listening. Each connection can run one operation at a time. A shared
queue holds up to 64 pending operations. Asynchronous callers wait for space.
Synchronous artifact catalog operations and task probes fail fast when the
queue is full.
Allocate enough database client slots for the pool size multiplied by the
number of CueMesh service processes, with capacity left for migrations and
administration. Start with the default and measure query and lock wait times
before raising it.

## TLS and failures

The default PostgreSQL mode requires TLS and checks the server certificate and
hostname using the platform trust store. Explicit `sslmode=require` and
`sslmode=verify-full` use the same checks. Add `sslrootcert=/mounted/ca.pem`
for a private CA. Explicit `sslmode=prefer` permits a plaintext connection
when the server does not offer TLS. Use `sslmode=disable` only for an
isolated development or test database.

CueMesh reports a redacted PostgreSQL failure and exits when the selected
backend cannot connect or migrate. The daemon state identifies the backend
without writing the connection URI. The supervisor passes it through the
service environment, and CueMesh removes it from spawned agent processes.
Workers reconnect closed database sessions for subsequent operations. An
operation interrupted by a disconnect can return an error and is never replayed
by the pool. Use the normal request idempotency key when retrying supported
operations after an uncertain outcome.

## Storage and recovery

The PostgreSQL schema stores sessions, messages, events, run/task history,
settings, Inbox, Bot schedules, Work and Work artifact versions. Write
transactions take one transaction-level CueMesh advisory lock per schema,
across every pool and service instance. That serializes migrations, single
statement writes, event and Inbox cursor allocation, revisioned updates,
deduplication, and queue and schedule admission. Claiming a task also recovers
expired leases, which can write events, and checks blockers across tasks sharing
a session or team instance. Row locking on the selected task alone would let
two claimers select different queued rows for the same session before either
running state is visible. Reads use independent connections. A burst of
writers can occupy the whole pool waiting on the schema lock, so larger pools
can improve read overlap while write throughput remains bounded by lock hold
time. An expired lease fences the old worker's database writes; it does not
prove a provider stopped. A prompt that expired before its dispatch marker
can still follow its retry policy. After `prompt.started`, an unconfirmed
outcome [requires reconciliation](activity-and-recall.md#desktop-restart-sequence)
instead of automatic re-dispatch. Other external side effects still need their
own idempotency. Keep service clocks synchronized for lease expiry and schedules.

Per-instance runtime files and Cuefiles stay on disk. Coordinate those files
and upstream integrations separately if you run several instances. The queue
and schedule checks cover database dispatch, while process-local resources
such as live ACP worker connections remain tied to their originating service.
Keep the same manifests and authorization configuration when restarting a
service against the same database.

The CueMesh snapshot/restore API uses the SQLite file format. For PostgreSQL,
use your database backup tooling, such as `pg_dump` or managed snapshots,
along with separate backups of the Cuefiles and any required local files.
Existing SQLite files retain their own data. Selecting a PostgreSQL URI starts
with the records in that database. Before switching a populated account, use
the [offline migration procedure](#offline-import-from-sqlite).

## Shared accounts

Use a dedicated database and a dedicated login with `NOSUPERUSER NOBYPASSRLS`.
Have a database administrator give that role ownership of the root schema
and permission to create schemas in this database. A fresh deployment could
use the following SQL while connected to the intended database.

```sql
CREATE ROLE cuemesh_service LOGIN NOSUPERUSER NOBYPASSRLS;
GRANT CREATE ON DATABASE cuemesh TO cuemesh_service;
CREATE SCHEMA cuemesh_root AUTHORIZATION cuemesh_service;
ALTER ROLE cuemesh_service IN DATABASE cuemesh SET search_path TO cuemesh_root;
```

Provision authentication through the database's usual secret management.
For an upgrade keep the existing root schema and transfer ownership of its
CueMesh objects to the service role if needed. PostgreSQL always exempts
superusers and roles with `BYPASSRLS` from row policies. Such logins can still
run a legacy single-owner database but cannot provision isolated accounts.

Keep database login access exclusive to the service and trusted operators.
An operator who owns the schema can change its policies or set database
session variables. Give users CueMesh credentials only. Use direct or
session-pooled PostgreSQL connections. Transaction pooling cannot preserve
the binding for a multi-statement operation.

The account registry, secrets and CAS blobs stay on disk. Use an explicit
private `CUEMESH_ACCOUNTS_DIR` and persist it alongside `CUEMESH_HOME`.
Every additional active account opens a private schema on first use. All
accounts share the configured connection pool. Revocation blocks future
opens. A confirmed account purge also drops its owned schema. Stop writers
and back up the database and files before a purge.

For an external login the physical namespace is the mapped account. Keep
the operator-configured tenant and workspace labels for identity and audit.
Independent deployments sharing a PostgreSQL database must use different
root schemas. The [sync hub](scoped-memory-sync.md) holds its shared
collections centrally. A node grant cannot access ordinary operator data,
and receipts are bound to that grant's account, tenant, user and node.

### Extending the schema

Keep both migration lists append-only. Notification policy is SQLite 4
and PostgreSQL 18. External wakes, checkpoints, the task journal and run
controls occupy SQLite 5–8 and PostgreSQL 19–22, in that order. Scoped
memory follows at SQLite 9 and PostgreSQL 23. SQLite 10 and PostgreSQL
24–28 add quota attribution and budgets. The PostgreSQL steps also record
imports and add the two artifact catalogs. The position in the migration
list determines the version. SQL file prefixes reflect older names.

The migrator guards new tables before commit, including tables added by
later migrations. In the original root schema it leaves unrelated existing
tables alone. For a table that also lives in SQLite, add it after its parents
in the transfer manifest in `postgres_store/tenant.rs` and cover it with the
import contract. Coding receipts and notification metadata travel with the
existing tasks, settings, bot schedules and Inbox records.

### Offline import from SQLite

1. Stop all CueMesh writers and supervisors. Keep the existing home, account
   registry, artifact directories and blobs. Back up both the source and
   destination. Ensure the temporary directory can hold a private copy of
   the largest SQLite file.
2. Use the original `CUEMESH_HOME` and `CUEMESH_ACCOUNTS_DIR`. Supply
   `CUEMESH_DATABASE_URL` through the secret environment. The operator
   command takes the home service lock, verifies the account against
   `accounts.json` and reads the source belonging to that account.
3. Import the default account and each active account with local data.

```sh
cuemesh backup import-postgres --account default
cuemesh backup import-postgres --account studio
```

The default file is `$CUEMESH_HOME/data/cuemesh.db`. Named accounts use
`$CUEMESH_ACCOUNTS_DIR/<account>/cuemesh.db`. If the variable is unset,
the import command looks only under `$CUEMESH_HOME/accounts`. Use
`--accounts-dir` to select another existing registry. The matching `artifacts/` and
`artifacts/tool-outputs/` catalogs are included when present. Use
`CUEMESH_ARTIFACTS_DIR` for an overridden default artifact directory.
For an existing PostgreSQL root with old local artifact catalogs, use
`cuemesh backup import-postgres --account default --artifacts-only`.
Blobs stay in their original directories. Copy those directories separately
if the new service runs on a different host.

The importer upgrades a private SQLite backup, checks integrity and foreign
keys, then copies relational tables in dependency order. It preserves
terminal receipts, retired memory keys, Inbox history, subscription revisions,
Work bytes and synchronization high-water marks. Local derived search indexes
are rebuilt by the destination's native search path. The command checks copied
row counts, resets database sequences and prints a count per table. A populated
destination or an earlier successful import blocks merging. A failed data
transaction leaves no partial account data. Correct the cause and retry.

Start the service only after comparing counts and checking representative
sessions, pending work and approvals. To roll back before accepting new writes,
stop the service and select the original SQLite configuration. Reconcile
subsequent writes and external effects separately.

### Members and approvals

Create an isolated account through the existing account API. Its automation
token has no approval authority. For individual access, set
`CUEMESH_MEMBERS_FILE` to a private, operator-managed JSON file and restart
the service when grants change. Each member belongs to an active, non-default
account. Use a unique random bearer token consisting of `cm_acct_u.` followed
by at least 32 random characters. Store only the lowercase SHA-256 hex digest
of the complete token in this file. Replace the placeholders before use.

```json
{
  "members": [
    {"account":"studio","id":"alice","token_sha256":"<digest-of-alice-token>","approver":true},
    {"account":"studio","id":"bob","token_sha256":"<digest-of-bob-token>"}
  ]
}
```

Members share the account's conversations. Use separate accounts for private
histories. The subject recorded for Alice is `member:alice`. An approver
may decide only within that account. Specifying another `account_id` returns
403, including for the instance owner. Without that assertion a foreign ID
is absent from the caller's store. The pending decision is unchanged.
Revoking the account blocks all its member tokens.

### Admission and fairness

PostgreSQL and deployments with mapped identities or member grants enable these defaults. A
single-user SQLite deployment keeps its existing behavior unless limits
are explicitly configured. All values must be positive integers.

| Setting | Default | What consumes it |
| --- | ---: | --- |
| `CUEMESH_TENANT_REQUESTS_PER_MINUTE` | 600 | Authenticated API, MCP, artifact and service gateway requests |
| `CUEMESH_USER_REQUESTS_PER_MINUTE` | 120 | Requests by one subject in an account |
| `CUEMESH_TENANT_MODEL_REQUESTS_PER_MINUTE` | 120 | Outbound model attempts, including retries |
| `CUEMESH_USER_MODEL_REQUESTS_PER_MINUTE` | 30 | Model attempts by one subject |
| `CUEMESH_TENANT_LANES` | 3 | Simultaneous claimed tasks per account |
| `CUEMESH_USER_LANES` | 2 | Simultaneous claimed tasks per subject |

The user lane limit must be below the tenant limit, which must be below
the six global execution lanes per process. Multi-account SQLite also
reserves capacity for other accounts. Claims count running and cancelling
tasks transactionally, including those held by other service processes on
the same schema. Queued tasks retain zero attempts when held by a limit.
They can report `waiting_for_user_capacity` or `waiting_for_tenant_capacity`.
The scheduler endpoint lists the configured lane limits. Promoted steering
inputs retain their sender. Bot schedules charge the last authenticated
editor. Background work without a submitting principal and older tasks
share the `system` subject.
Sending another user ID or tenant in headers, prompt context or JSON never
changes attribution.

Rate counters are durable and reset at the UTC minute boundary. A rejection
does not debit either bucket. HTTP 429 includes `Retry-After`,
`tenant_rate_limited` or `user_rate_limited`, and the resource name.
Queued model work reports the reason on its task and waits for the next
window when its retry policy allows another attempt. A local quota denial
does not trigger a provider fallback.

For read-only memory SQL, PostgreSQL supports a single SELECT of named
columns, `*`, or `COUNT(*)` from `sessions`, `messages`, `events`, `tasks`,
`runs`, `approvals` or `agent_memories`. An equality filter, single-column
ordering and a row limit are optional. Schema names, joins, arbitrary
functions, CTEs and writes are rejected. For example,
`SELECT content FROM messages WHERE session_id = 'thread' ORDER BY seq DESC LIMIT 10`.

## Integration check

Run the isolation and import contracts against a disposable local PostgreSQL
16 cluster with `pwsh -File tests/e2e/feed-postgres.ps1 -TenantsOnly -UseVx`.
The harness tests with a non-bypass role and removes the cluster on exit.
Pass `-HybridCli <path-to-cuemesh>` to also start independent CLI processes,
restart their isolated account registries and exchange selected memories
between a SQLite desktop and a PostgreSQL hub.

Build the normal CueMesh image, then run the same integration recipe used by CI.

```sh
docker build -f Containerfile -t cuemesh-pg-check .
CUEMESH_E2E_IMAGE=cuemesh-pg-check node tests/e2e/postgres.mjs
```

Set `CONTAINER_ENGINE=podman` to run the same recipe with Podman. It starts the
app image and a pinned PostgreSQL 16 image on an isolated network with disposable
storage and credentials. It verifies the configured and default connection
counts, overlapping reads, queue dispatch, and recovery.


### Upgrading task workers

Stop existing CueMesh processes for the database before enabling the lease
generation migration. Start the new version against the same database. Each
claim gets a new generation, including a deferred task reclaimed by the same
worker. Only the current claim can renew, checkpoint or finish the task. Existing
tasks keep their IDs. An old failed/cancelled terminal receipt is **not** proof that the provider took no action. Before re-enabling a legacy workspace, inspect historical failed/cancelled prompts that crossed `prompt.started` and compare them with actual upstream receipts. This migration does not retroactively reconcile historical operations. Do not run old and new scheduler versions against this database at the same time.
