# Resume a run when an external job finishes

Bind a signed [event source](automation.md#one-event-many-automations-event-sources)
and one external job ID to a CueMesh run. A render-farm adapter can publish
progress without starting a model. Its first matching result schedules a report
on the original session, agent and thread. No bot or trigger is required.

## Bind the job

During an active owner turn with `cuemesh_automation` tools, call
`bind_external_task` with the three fields below. The connection supplies
the run ID. `list_external_bindings` takes no arguments and
`unbind_external_task` takes only `binding_id`. These tools operate on the
current run while its lease is live. The signed workspace event source must
already exist. Never give the agent a signing secret or service token.

From a host integration, call these HTTP routes as the owner of the run.
Get the run ID from
`POST /api/v1/sessions/{id}/runs` and the source ID from
`POST /api/v1/workspaces/{workspace}/event-sources`. Register the binding before
the producer can publish a completion. Use a unique external ID for each job
attempt, including a generation or export version for reusable resources.

```http
POST /api/v1/runs/{run_id}/external-bindings
Content-Type: application/json

{
  "source_id": "source_...",
  "external_id": "shot_010/render-v3",
  "terminal_events": ["render.completed", "render.failed", "render.cancelled"]
}
```

- `external_id` is case-sensitive and limited to 240 UTF-8 bytes. List 1 to 16
  exact event names of up to 96 bytes each. Omit surrounding whitespace and
  control characters. The producer defines when a state is stable, for
  example when a DCC export has been flushed to disk.
- The target must be a queued, running, retrying or successfully completed
  prompt in an open session. A report cannot bind more work. Unknown runs
  and disabled or unknown sources return 404. An invalid target returns 409.
- The response includes `binding_id`, the target identifiers, the normalized
  event list, `created_at`, and initially null `event_type`, `received_at`
  and `wake_run_id`. Repeating the same request returns the same binding,
  including after delivery. Changing the event list returns 409 until unbound.

## Publish and inspect

Send a regular [signed webhook](automation.md#one-event-many-automations-event-sources)
to the source's `publish_url`. The timestamp must be current. Sign the exact
body bytes. The source credential only authorizes event delivery.
Use a distinct signing secret for each trust boundary. Per-trigger ingress
and personal watcher logs do not publish to bindings.

```http
POST /api/v1/work/events/{source_id}
Content-Type: application/json
webhook-id: shot-010-render-v3-complete
webhook-timestamp: <unix-seconds>
webhook-signature: v1,<signature>

{"event_type":"render.completed","external_id":"shot_010/render-v3","title":"Render ready"}
```

A source must use a different webhook ID for different payloads. Replaying an
ID and body returns the original `wakeups` count, even after unbinding. It
cannot wake a replacement binding. Reusing that ID with different bytes
returns 409. For each binding the first matching event wins, including when
later notifications have new webhook IDs or different terminal names.
The same event can still reach configured workspace triggers independently.
The local receipt stores the source, hashed webhook ID, payload digest and
match count for each verified publication. It retains no webhook body.

`GET /api/v1/runs/{run_id}/external-bindings` returns `{"bindings":[...]}`.
A recorded `event_type` with no `wake_run_id` means the result has arrived
but the scheduler has not admitted a report. Durable state survives restart.
The scheduler waits for the origin to complete successfully, an idle session,
resolved approvals and any outstanding prompt or rewind reconciliation.
It rechecks the binding, source, original target and session before admission,
at claim and before dispatch. The report inherits the originating run's
explicit [notification policy](notification-policy.md). The producer cannot
override that policy.
A failed or cancelled origin, deleted or reset conversation, closed session,
changed agent or revoked source cannot receive a stale report.

The original run keeps its receipt. Its continuation is a single
`handoff_wake` child with `on_parent_cancel: "request_cancel"`. Inspect
`GET /api/v1/runs/{run_id}/children` for lineage and
`GET /api/v1/runs/{wake_run_id}` for report status. Normal goal, capacity
and claim checks apply. Failed or cancelled reports are not resubmitted.
This guarantees at most one admission per binding. A provider can still fail.

The report labels its small JSON record as untrusted data. It contains only
the binding ID, original run ID, external ID and matched event name. Webhook
titles, descriptions and headers stay out of this prompt. The event never
decides an approval, supplies a live DCC target or delegates another task.

## Unbind

`DELETE /api/v1/runs/{run_id}/external-bindings/{binding_id}` returns 204.
It removes the binding from the list and cancels its waiting or queued
report in one transaction. A claimed but unsent report stops at its next
dispatch check. This leaves dispatched turns, unrelated bindings, ordinary
delegations and the external job alone. A new POST after removal
creates a fresh binding. Explicitly cancelling the origin stops its pending
bindings even if the origin has already completed. Admitted reports follow
the ordinary child cancellation policy.

[Rewinding](task-checkpoints.md) the origin retires its bindings. Register a
new job on the replacement attempt if needed. Rewinding the report itself
keeps the original binding receipt. Repeating a provider call still requires
owner reconciliation and a live binding. Unbinding also cancels any queued
or held report replacement.

## Local checks

```sh
vx cargo test --locked -p cuemesh-server --lib handoff::tests
vx cargo test --locked -p cuemesh-persist --test external_wakes
vx cargo build --locked -p cuemesh-cli
vx python tests/e2e/fanout-lineage.py --binary target/debug/cuemesh
```

Use the actual binary path if you set `CARGO_TARGET_DIR`. On Windows include
the `.exe` suffix. The server tests use signed requests, a temporary database
and a loopback model fixture. The process test launches a fixture agent that
calls the per-run MCP endpoint, then sends duplicate signed results.
Run `vx cargo test --locked -p cuemesh-server --lib automation_mcp::wake_tools`
for the live-turn capability checks. With PostgreSQL 16 installed,
`pwsh -NoProfile -File tests/e2e/feed-postgres.ps1 -ExternalWakesOnly -UseVx`
starts a disposable loopback cluster, runs the shared contract and tears
the cluster down. Pass `-PgBin` if the server binaries are outside PATH.
