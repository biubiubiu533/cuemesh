# Managed handoffs and parent reports

A managed assignment, a child in a `cuemesh-subagents` plan, or a managed
follow-up creates a handoff alongside its queued run. The parent's existing
subagent index is committed with that run. The ledger is local to the owning
account. There is no separate roster.

For a render job, export or other out-of-process result, use an
[external binding](external-wakes.md). Its report uses the same scheduler
and approval checks and has its own cancellation and delivery record.

## Try it offline

From the repository root in PowerShell, run the loopback model fixture and
temporary SQLite database through the real scheduler.

```powershell
$env:CARGO_TARGET_DIR = Join-Path $PWD 'target/handoff'
$env:CARGO_BUILD_JOBS = '3'
$env:CARGO_PROFILE_TEST_DEBUG = '0'
$env:CARGO_PROFILE_DEV_DEBUG = '0'
vx cargo test --locked -p cuemesh-server --lib handoff:: -- --nocapture
vx cargo test --locked -p cuemesh-persist --test handoff --test handoff_sender --test goals
```

The first command prints the child run, handoff and parent report IDs.
The [server recovery tests](../crates/cuemesh-server/src/handoff_tests/recovery.rs)
exercise HTTP and MCP retries, cancellation and the approval checks around
a provider send. The [store tests](../crates/cuemesh-persist/tests/handoff/guardrails.rs)
check competing SQLite writers and verify the same sender, ancestor and
rolling-window rules on both backends.

For the same recovery and lineage contract on PostgreSQL, point
`CUEMESH_TEST_POSTGRES_DSN` at an empty disposable test database and run
`vx cargo test --locked -p cuemesh-persist --test handoff postgres_handoff_contract -- --ignored --exact`.

## Read a live handoff

On a running server, an ordinary assignment uses
`POST /api/v1/sessions/{id}/subagents/assign`. Reuse the same key within
the parent session when retrying. Replaying an assignment returns its original
run ID even after a follow-up. The subagent list still shows the latest run.
If a follow-up replaced an older assignment and the original receipt cannot
be verified, replay returns 409. An assignment may run a real model and a
second parent turn.

```json
{
  "key": "count-v1",
  "recipient": {
    "agent_id": "configured-worker",
    "label": "Count",
    "task": "Count the odd integers from 1 through 10."
  }
}
```

For a follow-up, send `POST /api/v1/sessions/{id}/subagents/{child_id}/messages`
with a stable `Idempotency-Key` header or a JSON body such as
`{"message":"Check the second sample.","idempotency_key":"sample-2"}`.
If both keys are present they must match. The MCP `cuemesh_subagent` action
`send` accepts the same `idempotency_key`. Reuse it on the same child to get
the original run, even after a later follow-up or a restart. Changed content
or options with an admitted key return 409. Another child can use the same
key independently. Omitting the key requests a new turn each time.

For MCP `spawn`, a `parent_run_id` identifies its own session. An explicit
`parent_session_id` must match it. Only a spawn without either identifier
can create an implicit parent. For a keyed standalone spawn, CueMesh stores
that parent binding before making the child runnable. A failed binding
write leaves no child to duplicate on retry.

- `GET /api/v1/sessions/{id}/handoffs` returns `{"handoffs":[...]}` for
  incoming and outgoing runs in creation order.
- `GET /api/v1/handoffs/{handoff_id}` returns the record and ordered
  `audit` entries. A root has depth zero. A direct assignment without a
  source run has a null `source_run_id`. A workflow prompt step has a
  source run and no source conversation. Such steps chain within the workflow
  and never start a chat report.
- `result_ref` points to the child assistant message or a child session
  event when there is no message. `subagent.result` retains its success
  payload. `handoff.updated` reports failure, cancellation and input requests.
- `wake_run_id` identifies the ordinary parent run with source
  `handoff_wake`. Inspect its status with `GET /api/v1/runs/{id}`.
  Admission does not guarantee a successful model response.

## Scheduling

The scheduler groups unreported terminal results and current input requests
by parent. Queued, running, retrying or cancelling parent work, a pending
approval or a closed parent defers admission. Progress never wakes the parent.
Only the approval flow can decide a request. If a parent approval arrives
after claim and before the provider send, CueMesh releases the claim and
keeps the same report queued. If a child's question is resolved before
that send, CueMesh cancels the unsent report and batches its other results
again. This includes recovery after a worker lost its lease. Once a report
has a durable `prompt.started` marker, its results are never reissued just
because the question was resolved.

The wake key hashes sorted handoff IDs and their revisions. A single transaction
rechecks the batch, admits one normal turn and records its ID. After restart,
unsent results remain eligible and admitted turns use normal lease recovery.
A failed or cancelled report is not automatically sent twice. The model gets
bounded excerpts as untrusted data and each result reference. A backlog over
128 results is drained in successive turns. Report output cannot start a new
subagent plan. The ledger does not backfill older assignments or reconstruct
historical status changes.

## Handoff limits

The root has depth 0. CueMesh allows depths 0 through 3, at most three
assignments per unordered pair of agent IDs per tree, and at most 16
admissions in a rolling ten-minute window per root. Each assignment reserves
one round trip. Reporting a result consumes no slot. A session cannot send
work to itself or back to an ancestor session or agent. A direct assignment
may use the same runtime in a fresh child session.

Children of one source turn share a root, even if the first request was
returned. The source run identifies the sending agent even if the session
owner changed. With no source turn, a new direct assignment starts a tree.
Follow-ups retain the child's root and depth.
Checks run again under the admission write lock. Rejected work creates no
task, prompt request, cancellation link or child index update. Existing goal
limits still apply independently at claim time.

An input delivered to a running agent stays within its existing handoff.
If the [steering queue](steer.md) promotes the input to a new child turn,
it checks the original branch's limits before creating that run. Repeat
the input request with its key to read the final receipt. A blocked input
returns `outcome: "refused"`, a typed `reason`, the `handoff_id` and a null
`next_run_id`. The main conversation receives one note for that return.

HTTP assignment refusals return 409 with `code: "handoff_returned"`,
`handoff_id` and `return_reason` (`depth_limit`, `ancestor`, `round_trip_limit`,
`total_limit` or `missing_owner`). Provide an explicit `agent_id` for a handoff
from an existing parent. MCP spawn also accepts `"auto"` to request routing.
A standalone MCP spawn without a parent retains its automatic selection
default. Reusing a rejected key in the same session returns its original
decision. Use a new key for a new request.

The failed ledger entry and its final audit revision expose the reason.
Declined entries omit the target session and run IDs and reference the
main conversation note. A dispatched child failure uses `child_failed` and
retains the original child event reference. The source remains the immediate
sender. `returned_to` identifies the main session receiving the note and
the ordinary approval-gated summary. A workflow without a chat returns
control to the owning workflow run and creates no chat or wake.
