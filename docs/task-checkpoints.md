# Rewind a scheduler task

Use a rewind to continue a prompt or team workflow from a recorded boundary.
It creates a linked run with its own lease and event history. The original run
remains readable. [Crash recovery](adr/0004-recovery.md) never requests a rewind.

**External changes stay in place.** Check the actual files, DCC scene,
deployment or provider job before authorizing another call. Stopping the old
lease prevents further scheduler commits. It cannot recall an external request
that has already left CueMesh.

## Find a boundary

```http
GET /api/v1/tasks/{id}/checkpoints?after=0&limit=100
```

The account-scoped response includes the stable `task_id`, `current_attempt_id`,
`latest_rewind`, `checkpoints` in ascending sequence order and `next_after`.
Pass a non-null `next_after` as `after` to continue. The limit is 1–200.
Use the original task id or any of its attempt ids for this read. A task that
predates recording may have no checkpoints. CueMesh does not synthesize
historical receipts.

Each checkpoint contains a `checkpoint_id`, `seq`, `attempt_id` (run id),
`attempt` (retry number within that run), `step`, `created_at`, agent and worker
identity, available session and workspace references, execution node and
confirmed receipt references. The list excludes prompts, tool outputs and
approval contents. Retrieve the original run and its events to inspect them.

| Checkpoint name | Position |
| --- | --- |
| `before_side_effect` | The scheduler reserved a provider turn or team step, or observed a provider tool starting. A reservation alone cannot establish whether the operation ran. |
| `waiting_for_child` | The team saved a child run id. Recovery can poll that id. A rewind uses a new child id for any explicitly authorized replacement. |
| `waiting_for_input`, `waiting_for_approval` | A runtime reported a pending decision. No previous approval is applied to the new attempt. |
| `step_completed` | A team result, tool receipt or terminal prompt result was committed. `complete: true` means the scheduler has no remaining steps. |

## Start a replacement

```http
POST /api/v1/tasks/{id}/rewind
Idempotency-Key: review-42
Content-Type: application/json

{"checkpoint_id":"cp_team_example_2"}
```

Use the root id or the current attempt id. The current id also guards against
acting on a superseded replacement. A caller may supply `idempotency_key` in
the JSON body instead. If both keys are present they must agree. Retrying a
key for the same checkpoint returns the same attempt and its current status.
A different checkpoint with that key returns HTTP 409. A checkpoint outside
the task or account returns HTTP 404.

The HTTP 202 receipt includes `task_id`, `previous_attempt_id`, `attempt_id`,
`checkpoint_id`, `created_at`, `status`, `needs_reconciliation`, `reason` and
`decided_at`. Use `GET /api/v1/tasks/{attempt_id}` for current execution state.
The earlier attempt is still available at `GET /api/v1/tasks/{previous_attempt_id}`.
Use `GET /api/v1/runs/{attempt_id}/children` to inspect the parent and children.
For a workflow, read each step at `GET /api/v1/team-runs/{attempt_id}`.
The replacement shares the original goal budget. The old dispatch key and
retry counter stay with the old run.

A rewind detaches [external jobs](external-wakes.md) from the superseded
attempt. Late completions cannot start a report on that attempt or migrate
to its replacement. Pending reports in the same conversation wait for a
rewind decision. When a managed subagent needs another provider call, its
replacement must pass the original [handoff limits](handoff.md#handoff-limits)
at authorization. Restoring a completed receipt consumes no delegation slot.

- `queued` means the next normal scheduler claim can continue from the saved
  prefix. Only confirmed step outputs are carried forward.
- `completed` means the selected result was already final. CueMesh reuses its
  receipt without sending another prompt or appending a second answer.
- `needs_reconciliation` is a durable hold. A missing receipt or a call which
  may have changed external state requires the owner's decision, including
  when the selected boundary is the reservation immediately before that call.
  A successful receipt proves an operation completed. Check separately
  whether it is safe to repeat.

## Decide whether another call is safe

Inspect the original run, its child and tool receipts and the external target.
If it is unsafe or still uncertain, leave the hold in place or cancel the
replacement with `POST /api/v1/tasks/{attempt_id}/cancel`. To authorize the new
attempt after verifying the outcome, the owner sends the **replacement** id
and the exact checkpoint. This decision requires a configured owner token or
its authorized browser session. Anonymous loopback access cannot release it.

```http
POST /api/v1/tasks/{attempt_id}/rewind/reconcile
Content-Type: application/json

{"checkpoint_id":"cp_team_example_2","decision":"verified_safe_to_retry"}
```

Repeating the decision does not dispatch twice. This decision can acknowledge
the previous prompt's uncertainty for this session. It cannot clear another
run's fence. A session reconciliation alone cannot release a held rewind.
An instance owner can set `account_id` in either POST body or the list query
to act in an isolated account. Other callers operate only in their own scope.

Before any new execution, the scheduler rechecks the runtime definition,
permissions, execution node, session ownership and workspace. Team workflows
also recheck the workflow definition and exact live DCC instance. Missing or
changed bindings stop execution. A managed worktree is prepared for the new
run using the normal isolation rules. Rewind never resets or cleans the old
checkout.

The scheduler can resume between team steps. A provider's internal tool loop,
hidden reasoning and live approval cannot be reconstructed. An unfinished
prompt therefore requires reconciliation and starts a fresh provider turn
with the original input and up to 128 earlier messages before the saved user
position. Later turns and later compaction summaries are excluded. Current
policy and permitted memory still apply. Native external threads cannot be
rewound. Use a separate session fork for a different conversation.

## Verify locally

```sh
vx cargo test --locked -p cuemesh-persist --test task_checkpoints
vx cargo test --locked -p cuemesh-persist --test scheduler_integration
vx cargo test --locked -p cuemesh-server --lib task_checkpoints::tests
```

The HTTP tests count calls to isolated loopback fixtures. The
[PostgreSQL gate](testing-and-gates.md) runs the same prompt and team storage
contracts in a private schema so unrelated recovery queues stay untouched.
With PostgreSQL 16 installed, run
`pwsh -NoProfile -File tests/e2e/feed-postgres.ps1 -SchedulerOnly -UseVx`
to verify the scheduler migrations, notifications, handoffs, external
reports and rewind contracts on a temporary loopback cluster.
