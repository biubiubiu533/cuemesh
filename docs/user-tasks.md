# User tasks and live call recovery

A user task describes a person's request. Execution runs, tool receipts and
calls can end while a request is still open. CueMesh keeps their IDs in a
separate account-local journal in the existing SQLite or PostgreSQL store.

## Submit, revise and find work

Send actionable text through `POST /api/v1/sessions/{session}/runs` or
`POST /api/v1/personal/{agent}/runs`. Supply an `Idempotency-Key` for retries.
A direct request returns `user_task_id` alongside the execution ID. A direct
final live utterance returns `userTaskId` and `runId`. Registration, the run,
its idempotency receipt and its request link commit together. An ordinary
new turn does not need extra metadata.

For a typed request, a client can provide a concise summary and a temporary
spoken name.

```json
{
  "content": "Prepare the handoff report for the animation team",
  "user_task": {"intent":"new","alias":"A","summary":"Animation handoff"}
}
```

A second request can be spoken independently. For example, send
`{"utteranceId":"voice-b","text":"Read the current scene"}` to
`POST /api/v1/live/sessions/{call}/utterances`. The following final
utterance changes A in the same conversation.

```json
{
  "utteranceId": "voice-c",
  "text": "Keep the report to one page",
  "userTask": {"intent":"correct","targetAlias":"A","summary":"One-page handoff"}
}
```

Use `targetId` for an exact task ID. Snake case also works. An alias expires
after 30 minutes and cannot be silently reassigned. Explicit forms such as
“correct task A” and “修改任务 A” resolve against the same alias table. If the
target is ambiguous, expired or missing, ask the user to select the intended
task. A conflict does not enqueue a run. Free speech cannot establish a
reliable correction target in general, so clients should send explicit intent.

An unsent queued version of A is superseded atomically. A same-lane running
version can finish before the new instruction executes. Use the existing run
input route for in-flight steering. Accepted steering and promoted follow-ups
remain linked to the same user task. Corrections never cancel B. Use
`intent: "resume"` to continue an open request or `intent: "reopen"` to
explicitly restart a done request with a new instruction and fresh event ID.

An existing request keeps its execution directory. If the session or active
project now resolves to another directory, a correction, resume or reopen
returns 409 before superseding any queued work. Restore the original project
or make a new request. A [separate coding thread](coding-threads.md) requires
its own explicit registered project ID. Its child keeps an independent run
and approval scope. The originating journal exposes `coding_runs` with the
child and project IDs and status. A delegated child does not create a second
user task or receive the parent's task notes.

Send partial speech with `final: false`. Send `addressedToAgent: false` or
`background: true` for speech that does not address the agent. Such input
must not authorize, interrupt or create work. Host speaker attribution is
required to distinguish arbitrary background speech from a directed request.
CueMesh also drops common ASR noise markers. Reuse the same utterance ID and
unchanged input on reconnect. An ID with different content conflicts.
Scheduled, delegated and proactive executions do not constitute new direct
requests. The personal memory commands retain reusable preferences separately.

[Call controls](live-calls.md#control-feedback-and-quiet-runs) have their own
small receipts in the conversation. A delayed stop or approval cannot act on
a different pending run. Controls have no task history, prompt or spoken model
request. The retention operation also prunes old control receipts.

All HTTP paths below are relative to `/api/v1`. They use the authenticated
account's store. The API never accepts a target account in a request body.

| Operation | Route |
| --- | --- |
| List or search | `GET /user-tasks?session_id=…&status=queued&q=handoff&limit=30&offset=0` |
| Inspect a request | `GET /user-tasks/{id}` |
| Read the stored, redacted request behind a specific revision | `GET /user-tasks/{id}/requests/{run}` |
| Change state, add a note or bind an alias | `PATCH /user-tasks/{id}` |
| Export a versioned JSON journal | `GET /user-tasks/{id}/export` |
| Erase a resolved journal | `DELETE /user-tasks/{id}` |
| Prune completed journals | `POST /user-tasks/retention` with `{"completed_older_than_days":30}` |
| Refresh task and action checkpoints | `POST /sessions/{session}/user-tasks/recover` |
| Inspect a durable action | `GET /user-actions/{id}` |
| Check the actual outcome with the host | `POST /user-actions/{id}/reconcile` |
| Approve or cancel a Skill plan | `POST /user-actions/{id}/decision` |

For example, a human can add evidence at revision 2.

```json
{"revision":2,"change":{"op":"note","kind":"evidence","text":"review-42"}}
```

Note kinds are `progress`, `constraint`, `decision`, `evidence` and `next_step`.
Other changes are `{"op":"queue","blocker":"Waiting for review"}`,
`{"op":"activate"}`, `{"op":"complete","outcome":"Verified review-42"}`,
`{"op":"reopen"}` and `{"op":"bind_alias","alias":"A"}`. A stale revision
returns 412. Fetch the current record before editing again. Changing a task
label does not start or cancel an execution. New execution requires a fresh
user turn. An unblocked completed run records its run reference as the outcome.
A provider reply alone cannot verify an external change. Check the action
receipt and its evidence separately. Use `set_task_blocker` if a turn finishes
while work remains.

The journal stores bounded summaries and notes together with references to
original runs, steering inputs and evidence. It never treats an excerpt or a
supplied summary as the original transcript. Export omits the original prompt.
Deletion and retention remove this journal, aliases, links and action records.
Existing transcripts, execution history, idempotency keys, audit receipts and
backups keep their own lifecycle. Running, pending or uncertain work cannot be
erased. Pruning takes 1–3650 days and removes up to 500 completed records per
call, so repeat if a batch fills. Only an explicit deletion or retention request
purges task history.

## Reconnect an existing conversation

Use the exact same `sessionId` on a new live offer. Only a prior connection in
that account and conversation can set `reconnected` to true. A fresh call
never guesses a conversation from an agent, a transcript, a title or a device.
The response includes `recovery`, and a reconnect also emits `live.recovery`.
Check `active_runs`, `pending_actions`, `unresolved_run_ids`, `checkpoints`
and `needs_reconciliation`. The service reattaches observers to matching
live runs and checks pending host receipts. It never restarts an execution
during recovery. Use the event cursor for subsequent deltas and the task
detail route for older history.

Check `coding_runs` in each checkpoint for delegated work that outlived its
parent. Active or unconfirmed children prevent a resume offer. A filtered
notification remains visible to account-authorized reads and is omitted from
the optional reconnect greeting.

Opt into a brief greeting with `reconnectGreeting: true`. The server emits
`live.greeting` after a short quiet interval. The client controls playback and
can decline it. Suppress playback as soon as the user speaks and send partial
input or an interrupt promptly. Stop any greeting on
`live.greeting.cancelled`. A resume offer requires `can_offer_resume: true`.
A positive user decision is still necessary. The server does not start work
from a greeting. A plain spoken “continue” only resumes a single unambiguous
open request with no pending work or uncertainty. Otherwise identify a task
explicitly, for example “resume task A”. A correction or continuation supplies
the execution runtime with a bounded, request-specific checkpoint. It marks
prior notes and summaries as historical data and excludes window grants.

If the execution itself is uncertain, follow the
[owner reconciliation procedure](activity-and-recall.md#desktop-restart-sequence).
Checking a manager receipt does not acknowledge the entire execution.
Reconciliation permits fresh work, never automatic replay. Other requests
remain listed even when the existing session-wide safety fence prevents
execution on that transcript. A session reset returns `task_recovery`.
Neither a reset nor bulk acknowledgement clears the evidence requirement
for a registered request.

## Automation tools

The automation endpoint exposes task tools only to a live, claimed, registered
turn. It derives the account, conversation, agent, run and lease generation
from the server. `list_user_tasks` and `read_user_task` stay inside that
conversation. `record_task_note` and `set_task_blocker` affect only the current
request. `inspect_application`, `control_application`, `install_skill` and
`read_user_action` use the [DCC Buddy host protocol](dcc-buddy-automation.md).
The host must support that protocol for verified control and installation.
Without a configured peer, those calls return a specific unavailable reason.
No generic computer automation, shell installer or package download is used.

## Local verification

The task schema is appended after notification policy in both migration
lists. SQLite advances from user version 4 to 5. PostgreSQL advances from
ledger version 18 to 19. The shared SQL file is applied once per store.

These tests run against disposable stores and a synthetic loopback host.
They do not require a microphone, window grant, paid service or installed
Skill. The client needs separate playback and real host validation.

```sh
vx cargo test --locked --offline -p cuemesh-persist --lib -- user_tasks:: user_task_migration user_tasks_upgrade
vx cargo test --locked --offline -p cuemesh-server --lib -- live_call:: automation_mcp:: notification::tests thread_recall::tests
pwsh -NoProfile -File tests/e2e/feed-postgres.ps1 -UseVx -UserTasksOnly
```

For the other task store contracts, run the same script with `-UseVx` and
`-TaskStoreContract Channel`, `DccLock`, `Lease` or `Issues`. Each invocation
owns a fresh local PostgreSQL cluster so queued work cannot affect another
test.
