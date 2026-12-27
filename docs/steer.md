# Steering active runs

The [run control inbox](run-control.md) records targeted inputs, structured
answers, approval decisions, takeover, hand-back and cancellation. The legacy
input response keeps its changing provider delivery view and includes the
immutable admission receipt under `control`.

## Personal dispatcher

Use `POST /api/v1/personal/{agent_id}/runs/{run_id}/steer` for an owner message about a run in that personal session. The run in the URL supplies context for a normal message. It becomes the execution target only for explicit actions.

| Request body | Effect |
| --- | --- |
| `{"note":"What is still running?","idempotency_key":"question-1"}` | Default `dispatch`. Send the dispatcher the message and up to 64 active background run previews. Reuse a live dispatcher or a steerable frontdesk, otherwise use the dedicated dispatcher lane. |
| `{"mode":"forward","note":"Use the smaller sample","idempotency_key":"adjust-1"}` | Deliver to the selected run via the run input contract. |
| `{"mode":"stop"}` | Request cancellation of the selected run and its `request_cancel` descendants. |
| `{"mode":"preempt","note":"Restart with the smaller sample"}` | Explicit compatibility operation. Request cancellation and enqueue a replacement turn. |

The response and `personal.run.steered` trace report `dispatcher_turn`, `steered_dispatcher`, `forwarded_to_run`, `queued`, `refused`, `stopped_run` or `preempt`. A stop is a request. Check the run status for final confirmation. The standard `POST /api/v1/runs/{id}/cancel` remains available.

Use one stable `idempotency_key` per dispatcher message. The key is scoped to the personal session. Retry with the same referenced run, note, mode, source and options. Changed request data returns 409. The server-generated preview list can change between attempts. A retry returns the original coordination turn or refreshes the original input receipt, even after the dispatcher finishes. Omit the key only when each request should count as a new message.

Routing and persistence share one transaction with the scheduler's write lock. A message arriving while older follow-ups await promotion joins the end of their queue. This also applies after a restart and while the first follow-up is running. Each queued note retains its own receipt. The `id` on a queued response identifies the receiving run. Once scheduled, `next_run_id` identifies the turn that will execute the note.

To create an independent worker use `POST /api/v1/personal/{agent_id}/runs` with `{"lane":"worker","content":"Check the sample","parent_run_id":"<dispatcher-run-id>"}`. Personal parent links use `abandon` and are committed with admission.

Managed subagents assigned with a personal dispatcher or frontdesk turn as `parent_run_id` also use `abandon`. Stopping that turn leaves the children running and preserves their result routing. To stop one child, cancel its run or use `POST /api/v1/sessions/{id}/subagents/{child_id}/cancel`. Other managed parent links and team workflow steps keep `request_cancel`. An ordinary message grants no permission to perform a stop, forward, or approval. Clients select those actions explicitly.

When an interrupted provider request has an unknown outcome, the session still requires reconciliation. Independent personal lanes retain their queued work. They cannot start another provider request until the operator has verified the outcome and acknowledged the fence. Explicitly cancelled tasks remain stopped.

## Run input

`GET /api/v1/runs/{id}` reports `steer` as `native` for Codex app-server and Pi RPC, `next_step` for Claude CLI and `none` for ACP v1 and model-api. Live admission ignores caller capability hints and checks the actual running agents, including a runtime selected by fallback. If active lanes have mixed capabilities, query the specific run before sending an adjustment. Hypothetical admission with a state override remains a simulation.

`POST /api/v1/runs/{id}/inputs` accepts text only.

```json
{"content":"Use the smaller sample","idempotency_key":"adjust-1"}
```

Read `outcome` and `reason`. A successful HTTP response may report `refused` for an inactive run or a reconciliation fence. A `queued` input can be waiting for a step, awaiting confirmation or assigned to a later turn. Repeat the same request on the same run to refresh the receipt. The `input_id` stays stable. Reusing a key for different content returns 409. Run inputs and targeted forwarding share a per-run key space. Dispatcher messages use a separate key space. Explicit preemption is a separate cancel-and-restart operation.

Tools finish before native delivery. Codex tracks overlapping calls by item ID, including dynamic tools. Approval requests require an explicit `approval_decision` control or the approval route. Pending structured questions require an `answer`. Both defer steering to a later turn. Claude receives a UUID and priority `next`. An explicit result UUID takes precedence. When the result has no UUID, the CLI's matching top-level user-message replay can confirm the input. A different session, child message or tool result cannot confirm it.

Codex receives the current `expectedTurnId` with `turn/steer`. A mismatch or explicit rejection queues the input without interrupting the original turn. CueMesh checks for a late RPC response if the completion notification arrives first. The receipt distinguishes two ways to deliver the next turn.

| Receipt | How to find the result |
| --- | --- |
| `queued` with `reason: "next_turn_accepted"` | With run-scoped automation tools, CueMesh can start the next native turn on the same Codex thread before releasing the process. Follow `delivered_run_id` for its final reply. The `prompt.input.continued` event records the input, thread, old turn and new turn IDs. |
| `queued` with `reason: "next_turn_scheduled"` | Follow `next_run_id` for the scheduler's new run on the original CueMesh lane. This path preserves fresh DCC checks, approval deferral and goal limits. |

The same-process continuation requires a current lease, a complete tool boundary, an open session and an unchanged permission policy. A takeover blocks both native steering and continuation. A new delegated or budgeted turn goes through ordinary admission so it still observes [handoff limits](handoff.md) and goal checks. It never transfers a run's automation grant to another run. For stable configurations the scheduler can reuse a warm thread with a matching account, lane and runtime contract. A cold start may reconstruct conversation history on a new upstream thread.

The account database retains FIFO order and delivery state across restarts. An explicit stop discards unsent inputs. Revoking a session's policy blocks new run inputs while existing input receipts remain readable. If a provider write has no confirmation, the receipt reports `refused` with `provider_outcome_unconfirmed` after the run settles. A completion notification alone cannot confirm whether Codex consumed the input. CueMesh does not resend an ambiguous write. Inspect the original run and follow normal reconciliation before deciding whether to resubmit.

## Offline verification

With `vx`, the repository Rust toolchain and Node.js on PATH, run the following in PowerShell. The tests use temporary SQLite databases and local stdio peers. They need no provider credentials.

```powershell
$env:CARGO_TARGET_DIR = Join-Path (Get-Location) 'target-steer'
$env:CARGO_BUILD_JOBS = '3'
$env:CARGO_PROFILE_TEST_DEBUG = '0'
$env:CARGO_PROFILE_DEV_DEBUG = '0'
vx cargo test --locked -p cuemesh-server --lib -- --test-threads=2 steer_tests turn_admission::tests
vx cargo build --locked -p cuemesh-cli --bin cuemesh
$exe = Join-Path $env:CARGO_TARGET_DIR 'debug/cuemesh.exe'
vx node tests/e2e/dispatcher/proof.mjs --fast --exe $exe
vx node tests/e2e/dispatcher/parallel.mjs --exe $exe
vx node tests/e2e/dispatcher/followups.mjs --exe $exe
```

The HTTP fixtures launch an isolated, headless CueMesh service and a loopback model. The follow-up test holds the worker and dispatcher independently, retries concurrent submissions, then checks the model call order and the absence of duplicate deliveries.
