# DCC Buddy automation host protocol

CueMesh provides an opt-in adapter for the DCC Buddy Skill manager and an
already authorized DCC-CUA window. This document describes the **host
contract required by this adapter**. A Desktop release needs a matching
integration. Configuring an ordinary MCP server, a client state mirror or
a DCC gateway with only skill discovery does not provide these operations.

The service operator can set `CUEMESH_DCC_BUDDY_AUTOMATION_ADDR` to the
trusted host's numeric loopback address and port, for example
`127.0.0.1:7854`. This is an example port. There is no default listener.
Only the owner account can use the host. Keep the socket inside a trusted
local user boundary. The nonce below correlates responses. It cannot
authenticate the peer. Do not expose the listener to untrusted processes.
CueMesh accepts no model-supplied URL and follows no redirects. It sends
no CueMesh credentials and limits each response to 32 KiB. The host owns
catalog trust, artifact verification, application grants and input fencing.

Use JSON POST on the paths below. Wrap each request and receipt as shown.

```json
{"protocol":"dcc-buddy/automation-v1","nonce":"unique-request-id","request":{}}
```

```json
{"protocol":"dcc-buddy/automation-v1","nonce":"unique-request-id","receipt":{}}
```

The host echoes the exact nonce and protocol. The host stores operation
receipts by action ID and fingerprint before it mutates anything. A repeated
action ID must return the original receipt. A different payload with the
same ID must fail. A stop must fence the ID even if it arrives before the
operation. Status and authorization checks never perform a write, select
a new window or approve an installation. Missing or contradictory evidence
leaves a dispatched change unconfirmed.

## Skill manager

The agent requests `install_skill` with a registry source ID, Skill name,
pinned version and agent scope. The target agent comes from the current
turn. Source and name are identifiers, never URLs, scripts or paths.

```json
{"source":"studio","name":"review","version":"1.2.3","scope":"agent"}
```

1. `/v1/skill-manager/inspect` takes `action_id`, `agent_id` and the
   `package` above. Return the pinned plan, trust and verification results
   and the target agent's current inventory. Verify source ownership,
   version, scope and artifact bytes according to manager policy. An
   `evidence_ref` is a short non-secret reference. It must not confer access.
2. CueMesh records a pending action and returns its fingerprint and plan.
   The authenticated owner reviews that exact plan, then sends
   `{"approve":true,"fingerprint":"…"}` to
   `POST /api/v1/user-actions/{id}/decision`. The owner can decline or cancel
   with `approve: false`. An anonymous loopback caller or a model cannot
   approve. Changed source, scope, version or SHA-256 invalidates review.
3. After another inspection, CueMesh atomically claims the pending action
   and sends one `/v1/skill-manager/install` with `action_id`, `fingerprint`,
   `plan` and `approval` containing `actor` and `approved_at`. The manager
   checks the supplied package against its pinned plan again before writing.
   `/v1/skill-manager/cancel` takes `action_id` and `fingerprint`.
   Both actions return `action_id`, `fingerprint` and boolean `accepted`.
4. Only a matching fresh inventory with both `installed` and
   `available_to_agent` true confirms availability. The agent can call
   `read_user_action` with the action ID. A lost response or a reconnect
   triggers inventory reads only. A separate request for an already
   installed package also checks availability before any installation.

An example inspection receipt before approval follows.

```json
{
  "action_id": "act_example",
  "plan": {
    "agent_id": "artist",
    "package": {"source":"studio","name":"review","version":"1.2.3","scope":"agent"},
    "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  },
  "trusted_source": true,
  "verified": true,
  "installed": false,
  "available_to_agent": false,
  "operation": "not_started",
  "evidence_ref": "catalog-42"
}
```

Operation values are `not_started`, `installing`, `completed`, `cancelled`
and `failed`. The manager must already have evidence of any terminal outcome.
An absent operation after dispatch does not establish failure.

## Exact-window inspection and control

The application tools require a live voice turn. The host owns a fresh
user-selected DCC-CUA grant. No tool can supply a PID, HWND, permission or
arbitrary UI script. `inspect_application` takes a stable `key`.
`control_application` takes a stable `key` and a single host-approved
`element_ref` for invocation. Reuse the same key on replay. Start a
different observation with a new key.

- `/v1/ui-control/authorization` receives `provider` equal to `dcc-cua`,
  `action_id`, `agent_id`, `session_id`, `call_id`, `run_id` and `operation`.
  Return the same request identity, `authorized`, RFC 3339 `expires_at` and
  `window` with `provider`, `runtime_version`, `app`, positive numeric `pid`
  and `hwnd`. Revalidate the authorization for this exact conversation,
  call, run, operation and window. A reconnect cannot inherit the old grant.
- CueMesh reports the binding in `live.action.progress`, checks it again,
  then records a durable reservation. `/v1/ui-control/inspect` takes
  `operation` equal to `ui_control__snapshot` with `read_only` true.
  `/v1/ui-control/act` takes `ui_control__act` and `element_ref`. Both
  include `action_id`, `fingerprint`, `binding_digest`, `window`,
  `session_id`, `call_id` and `run_id`. Check that the current grant and
  exact binding still match atomically with the authorized operation.
  Reject changed processes, retired calls or stopped actions.
- `/v1/ui-control/status` and `/v1/ui-control/stop` take only `action_id`,
  `fingerprint` and `binding_digest`. Status reads the existing receipt.
  Stop immediately fences input to the original window. Acknowledge
  cancellation only when input has actually stopped. Report any already
  applied change accurately.
- All four return those three identifiers plus `verified`, `read_only`,
  `state`, `evidence_ref`, `input_stopped` and a short, non-sensitive
  `summary` for a completed result. Valid states are `running`,
  `completed`, `failed` and `cancelled`. An unverified observation cannot
  be reported as success. CueMesh records dispatch latency since run creation
  in milliseconds. The first tool progress event includes
  `timeToFirstActionMs` from observed run start. The live stop event and
  durable `live.action.stop` receipt include `stopLatencyMs` for the host
  exchange and `stopConfirmed`. A timeout does not prove the input stopped.

The loopback fixture exercises the actual CueMesh MCP endpoint and the HTTP
contract with a synthetic host. It performs no real application input,
installation, audio playback or provider request. Qualify a matching Desktop
host separately with an authorized exact-window recording.
