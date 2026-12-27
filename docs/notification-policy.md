# Background notification policy

Set `notification` on a schedule or run to choose when CueMesh should
interrupt you. For example, this check runs every minute. A routine result
stays in history, a failure creates an inbox item, and a request for a decision
appears immediately.

```http
POST /api/v1/personal/watch/schedules
Content-Type: application/json

{
  "name": "Check the queue",
  "schedule_expr": "* * * * *",
  "prompt": "Report the queue status.",
  "notification": "silent"
}
```

## Choosing a policy

| Value | When an outcome appears |
| --- | --- |
| Omitted or `"always"` | Existing routing applies. Background replies can update both the conversation and the run outcome. Interactive sources retain their existing exclusions. |
| `"silent"` | Terminal failures only. Successful and cancelled runs stay in history. |
| `{"mode":"on_condition","conditions":["failed"]}` | Terminal failures only. Add conditions to include other outcomes. |

For either filtered mode, a matching outcome produces one `run_outcome`.
The run's messages stay in the transcript without creating or refreshing a
conversation inbox item. Intermediate retries do not count as failures.
An input or approval request always needs attention, even when the list
omits `needs_input` and `needs_approval`. These requests have their own
inbox items and clear their pending state on resolution or run completion.
A channel delivery failure remains a separate `delivery_issue`.

A conditional policy matches **any** listed condition. For example, set this
on a task to include cancellations and successful results containing
the word `ALERT` in addition to failures.

```json
{
  "notification": {
    "mode": "on_condition",
    "conditions": ["failed", "cancelled", {"result_contains": "ALERT"}]
  }
}
```

Use 1–16 conditions. Each is `"failed"`, `"cancelled"`, `"needs_input"`,
`"needs_approval"`, or `{"result_contains":"text"}`. A literal is case-sensitive
and must contain 1–256 printable characters with at least one non-space
character. Choose a non-sensitive marker. CueMesh checks the final assistant
reply or the string values in a completed workflow's step outputs. Prompt
text, workflow inputs, step labels, errors and streamed fragments never
select a policy or satisfy a result condition. A missing result cannot match.

## Where to set it

Paths below use the `/api/v1` prefix.

| Entry point | Field |
| --- | --- |
| `POST /personal/{agent}/schedules`, automation MCP `create_schedule` | `notification` alongside the prompt. Automatic and manual runs use the saved setting. |
| `PUT /bots/{bot}`, `PUT /bots/{bot}/schedules/{schedule}` | `config.notification`. A schedule overrides the bot, including an explicit `"always"`. An omitted override inherits the bot setting. |
| `POST /team-workflows/{id}/runs`, `cuemesh_dcc` MCP action `run_workflow` | Top-level `notification` in the workflow arguments. |
| `POST /tasks`, `POST /sessions/{id}/runs`, `POST /personal/{agent}/runs` | Either `notification` or `options.notification`. Supplying both is an error. |
| `POST /live/sessions/{call_id}/utterances` | Top-level `notification` applies to an actionable voice turn. A filtered result stays in history. See [Live Call delivery](live-calls.md#control-feedback-and-quiet-runs). |
| `POST /integrations/{id}/tasks` | Top-level `notification`. |
| Personal autonomy tasks, proactive check-ins and script watchers | `notification` on the saved configuration. For a watcher, it applies to a turn started by `wake_agent`. |

For example, a bot schedule can override the bot setting while keeping its
existing interval.

```http
PUT /api/v1/bots/checker/schedules/queue
Content-Type: application/json

{
  "revision": 0,
  "config": {
    "interval_seconds": 300,
    "start_at_unix": 1893456000,
    "enabled": true,
    "notification": {"mode":"on_condition","conditions":["failed"]}
  }
}
```

Use the saved revision and full configuration for subsequent bot or schedule
updates. Changing only the notification setting preserves the next occurrence.
Personal prompt schedules, autonomy tasks and proactive settings preserve an
omitted policy on edit. Send `null` to clear it. An admitted run keeps its
policy across schedule edits, restarts and runtime fallback. Use a new
idempotency key when submitting a different policy.

Filtered workflows report the parent result once. Individual prompt steps
still raise requests for input or approval. Ordinary default workflows
retain the existing per-step routing. The personal heartbeat
`silent_when_ok` setting and zero-token watcher checks keep their existing
meaning.

## Channels and history

On a configured Feishu HTTP or WeCom WebSocket reply route, set
`route.notification` in the channel manifest to apply the same policy to
the admitted turn and its automatic replies. A bridge route can set it for
the admitted run and inbox. Inbound message text and payload fields cannot
override the route. For filtered WeCom notifications, the active connection
must receive a matching acknowledgement within 10 seconds. Rejection,
timeout and disconnect produce a delivery issue. Filtering uses the existing destination and grants no
permission to send results to a new channel. Schedules without a channel
destination continue to use the inbox.

Read `GET /runs/{run_id}` for status, policy and final output (a prompt
reply or the completed workflow's steps),
`GET /runs/{run_id}/events` for its event stream, or
`GET /team-runs/{run_id}` for workflow steps. Prompt schedules expose
`last_run_id`. Silent runs preserve messages, receipts, usage and execution
events. Unmatched outcomes leave the [inbox](inbox-and-settings.md) unread
counts and change cursor untouched.
