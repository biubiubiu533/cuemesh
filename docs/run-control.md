# Run control and structured questions

A control addresses an existing run. Starting a job, chatting with a dispatcher
and sending an ordinary channel message remain separate intake operations.
Never infer an approval, answer, stop or forward from the content of a message.

## Send and inspect

Send `POST /api/v1/runs/{run_id}/control` with a fresh key for each intentional
action. Reuse the key and the same payload when retrying that action.

```json
{
  "kind": "steer",
  "source": "web-chat",
  "idempotency_key": "edit-74",
  "payload": { "content": "Use only the February sample." }
}
```

| Kind | Payload | Expected outcome |
| --- | --- | --- |
| `steer` | `{"content":"Use only February."}` | `queued` on FIFO admission or `steered` for an already acknowledged input |
| `answer` | `{"request_id":"question_…","content":{"region":"west","overwrite":false}}` | `answered` |
| `approval_decision` | `{"approval_id":"apr_…","decision":"allow"}` or `{"approval_id":"appr_…","option_id":"decline"}` | `approved`, `denied` or `resolved` |
| `takeover` | `{}` | `taken_over` |
| `hand_back` | `{}` | `handed_back` |
| `cancel` | `{}` | `cancel_requested` for a worker, `cancelled` before dispatch |

A receipt contains `id`, `run_id`, the run-local `seq` starting at 1, `kind`,
`actor`, `source`, `received_at`, the safe `payload`, `idempotency_key_hash`,
`outcome` and `reason`. Steering receipts also identify `input_id`.
Inspect the outcome even on HTTP 200. Terminal runs, pending cancellation,
a stale question and invalid ownership transitions return `refused` with a
reason. Missing runs return 404. Invalid field values return 400 and leave
the question open. Malformed envelopes fail before admission.

`GET /api/v1/runs/{run_id}/control?after=0&limit=50` returns `events` in
sequence order, `next_after`, `status`, `taken_over` and current `questions`.
The separate `deliveries` array reports the latest steering outcome for
each `input_id` on that page. Provider acknowledgements emit
`prompt.steer.delivery` without changing the original receipt. After a native
Codex rejection, `delivered_run_id` identifies a successful same-run continuation.
A refused child promotion reports its `handoff_id` and the handoff limit.
An explicit stop publishes its control before the cancellation event so a client
that closes on the terminal event still receives the receipt.

A hold changes the current reason for queued inputs to `taken_over`, including
inputs waiting for a non-steerable runtime's next turn. Hand-back restores the
delivery reason. Retrying a control always returns the original admission
receipt, even when the delivery has since changed. A dispatcher message has its
own session-scoped key and never creates a control on the referenced worker.
Use the last `next_after` as the next exclusive cursor. The limit is 1–100.
For a run with a session, subscribe to `GET /api/v1/runs/{run_id}/events`
for `prompt.control`, `prompt.input.requested` and `prompt.input.resolved`.
The SSE id is a session event cursor. It is independent of the control sequence.

The authenticated principal determines the actor. A source is a transport or
client label and grants no rights. Owner credentials are required for answers,
approvals, takeover and hand-back. An account credential can read its own
questions and approvals, steer and cancel work in its scope. An owner may
select an isolated account with `account_id` in the HTTP body, read query or MCP
arguments. An agent cannot select another account or claim an owner identity.
Existing approval option, call, risk and DCC instance checks still apply. A
runtime text option can carry `value` only when the card advertises it.

## Transport adapters

- For Super Agent MCP, use `sa_run` with
  `{"action":"control","run_id":"run_…","kind":"takeover","idempotency_key":"hold-1","payload":{}}`.
  Read with `{"action":"controls","run_id":"run_…","after":0}`.
  `status` exposes pending questions, and `needs_you` lists actionable items.
- Web Chat exposes `api.control(runId, signal, key)`, `api.controls(runId, after)`
  and structured events on `watchRun`. The workspace tracks the pending run,
  question, approval and last control separately from assistant text. An
  embedded desktop client can use the same HTTP contract.
- An authenticated channel adapter can submit a selected action to
  `POST /api/v1/channels/{channel_id}/runs/{run_id}/control?conversation_id=…`.
  The channel, conversation and agent must already own the run's session.
  A mismatch returns 404 without opening a conversation. Keep platform delivery
  IDs stable as keys. Channel messages and webhook bodies grant no approval rights.
- Live Call keeps voice intent, risk and bound-call checks for spoken approvals
  and stops. Its event follower reports `live.control`, `live.input.requested`
  and `live.input.resolved`. Submit structured actions for a call with
  `POST /api/v1/live/sessions/{call_id}/runs/{run_id}/control`. Voice decisions
  require a matching card and explicit `allow` or `deny`. Free speech never fills a form.
- Existing input, personal forward/stop, approval and cancellation routes still
  return their legacy views. They use the same control ledger. The cancellation
  part of preemption targets the old run. Its replacement is a new admission
  validated before stopping the worker. The replacement lane and intake key
  derive from the run and the caller's stable request key. On legacy HTTP cancellation routes, send
  `Idempotency-Key` as a header. On personal routes use `idempotency_key` in the
  request. Without a client key, each explicit action receives a new key.
  Fan-out cancellation records each addressed child in that child's inbox.
  Standalone PolicyGuard requests without a run stay on the approval route.

## Form lifecycle

A Codex app-server `mcpServer/elicitation/request` with fields publishes a
question containing the run, session, attempt, request id, question text,
`requested_schema`, creation time and deadline. The task retains its lease
and scheduler status `running`, with `waiting_reason: "waiting_for_input"`.
The originating handoff moves to `needs_input`, and the parent gets a bounded
question preview and request id. A waiting Super Run returns promptly with
`waiting_for_input: true` and the question in its child receipt. Inspect it in
`GET /api/v1/inbox/needs-you` (kind `input_request`) or in the run view.
URL prompts and fieldless confirmations still use the approval card.

Send a nonempty object containing the required fields and only declared keys.
The flat schema supports strings, numbers, integers, booleans, string choices
and multi-select arrays. Bounds and choices are checked before release. A
boolean `false` and numeric zero are meaningful answers. Prefills and examples
are removed from the projection. Unsupported schemas emit `prompt.input.rejected`
and decline. Answer values and approval text never appear in control receipts.
Avoid asking for credentials in forms.

The maximum wait is five minutes. A positive provider `timeoutMs` may shorten
it. On expiry the worker records `expired`, returns `decline` with null content
and resumes the protocol. Only a validated answer can produce an accepted
structured response. Cancellation, superseded attempts and lease recovery
withdraw the question. An abandoned dispatched turn follows the normal
reconciliation policy. A second process can inspect the durable question but
cannot answer on behalf of the disconnected JSON-RPC worker. It returns 409
until the worker or recovery resolves the question.

## Ordering and recovery

The local dispatcher serializes preparation for a run. SQLite and PostgreSQL
order admissions at the write reservation. The effect, immutable receipt and
session event commit together. The same key, authenticated actor, kind and
payload return the original receipt even across transports and restarts.
Changing any of those inputs for a used key returns 409. Store only the key
digest and request fingerprint. Acknowledgement covers CueMesh admission.
Provider execution can still become unconfirmed after a transport failure.

Takeover survives a restart. It prevents a fresh claim, prompt dispatch,
native steering reservation, provider permission or form reply, and writes
through the turn-scoped automation MCP service until hand-back. Cancellation
stays available. Hand-back releases the recorded hold without resending the
prompt. Existing provider work, autonomous actions outside CueMesh's permission
and tool boundaries, and already-issued external calls cannot be suspended
retroactively. Provider timeouts and worker lease fencing continue to apply.
An already-dispatched standalone MCP tool call supports linked approvals and
refuses unsupported scheduler operations.

See [steering](steer.md) for FIFO promotion and uncertain delivery.

## Offline checks

```sh
vx cargo test --locked -p cuemesh-persist --test run_control
vx cargo test --locked -p cuemesh-server --lib -- run_control_tests run_control_owner_tests control_integration conversations::live_tests
vx just test-web
vx cargo build --locked -p cuemesh-cli --bin cuemesh
vx node tests/e2e/dispatcher/control.mjs --exe target/debug/cuemesh
```

The [PostgreSQL harness](../tests/e2e/feed-postgres.ps1) runs the same
storage contract against a disposable cluster. In PowerShell, run
`./tests/e2e/feed-postgres.ps1 -UseVx -ControlsOnly` for migrations, the inbox
and handoff guardrails, and `-UseVx -SubscriptionsOnly` for local notifications.
Use the actual target directory and platform executable suffix for `--exe`.
Each dispatcher fixture sets separate accounts and personal directories
under a unique temporary home. All providers are local test peers.
