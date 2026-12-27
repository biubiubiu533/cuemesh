# External session federation audit and acceptance plan

[Issue #204](https://github.com/dcc-mcp/cuemesh/issues/204) is in **planning and
triage**. This audit covers the [live history clarification](https://github.com/dcc-mcp/cuemesh/issues/204#issuecomment-8124120690)
and the code at `077493b`, including [PR #206](https://github.com/dcc-mcp/cuemesh/pull/206).
It adds no runtime behavior or new wire version. Coordinate the work below
before implementing it.

**Can I continue the original conversation?** CueMesh can request a native
resume on Codex or Claude Code. Only a matching response and a subsequent
read in the original client can establish that the turn reached that history.
No registered adapter subscribes to changes made independently in another
native client. Do not infer live synchronization from `bidirectional: true`.

## What the eight providers expose

The [v1 registry and routes](../crates/cuemesh-server/src/external_sessions.rs)
provide discovery, bounded search, detail, digest and fork for every row.
`available` means at least one data root exists. It says nothing about runtime
readiness, account grants, record completeness or freshness. The only refresh
for an external transcript is a new read. There is no provider event cursor,
incremental tail API or subscription in this contract.

| Provider | Identity and reference material in a snapshot | Attachments in history | Same-backend continuation |
| --- | --- | --- | --- |
| `codex` | Session metadata ID, falling back to filename stem. User and assistant message text, project and branch | Image kind and optional MIME type | `thread/resume` via Codex app-server |
| `claude-code` | `sessionId`, falling back to filename stem. User and assistant text, optional model, project and branch | Image kind and optional MIME type | `claude --resume` with persistence enabled |
| `antigravity` | Conversation directory ID. User request and planner response text, optional planner model | None | Fork. `child_conversation` is a handoff hint |
| `codebuddy` | Session metadata ID or filename stem. Message text and optional working directory | None | Fork |
| `workbuddy` | Same JSONL projection as CodeBuddy. SQLite can supply title and working directory | None | Fork |
| `openmausbot` | SQLite thread ID and title. The single assistant entry describes the index record. It contains no native conversation turns | None | Fork from metadata only |
| `grok-bot` | Filename stem. Text from user and assistant records | None | Fork |
| `dsh` | Filename stem. Text from user and assistant records | None | Fork |

- A snapshot can omit older or middle records. JSONL list and detail reads
  sample up to 256 KiB and 3 MiB per file respectively. Search filters summaries,
  with up to 200 candidate summaries per provider when filtered. Inspect
  `truncated`. Detail returns at most 20 messages in `recent`, 80 in `full`,
  and six abbreviated turns in a digest. Counts describe sampled records.
  JSONL message IDs derive from line positions within the sample. They cannot
  identify a durable quote or deduplicate a replay across changing windows.
- For both image-aware parsers an image-only turn can survive, but the digest
  prompt carries an image count. There are no retrievable bytes, integrity
  receipts, screenshot provenance, file or audio references in this projection.
  A model label in a transcript does not establish the current run settings.
- All rows lack structured history of native tool results, edits, diffs, live
  progress, cancellations, steering and approvals. For the six fork-only rows,
  execution options and controls belong solely to the new target run. A
  separately installed runtime, including Cursor, grants no provider capability.

### What a CueMesh-initiated turn can do

The [continuation request](external-session-federation.md) accepts a text
`prompt` and routing or preview fields. It exposes no image, screenshot, file,
audio, model, effort or permission field. Native adapters have additional
features on regular runs. They do not transfer a previously cited image.

| Surface | [Codex app-server](../crates/cuemesh-server/src/codex_app_server.rs) | [Claude CLI](../crates/cuemesh-server/src/lib.rs) |
| --- | --- | --- |
| Native identity | Match the returned thread ID. Track the new turn ID | Check reported session IDs on init and result. A session ID alone does not identify a turn |
| Parameters | `prompt.options.accepted` can report thread, turn, model, effort, working directory, sandbox and approval policy | Run options can set model and effort. Init can report session, model, working directory and permission mode. It does not confirm effort in this receipt |
| Progress and effects | Assistant deltas, tool lifecycle, command receipts and approval requests for commands, file changes and permissions | Partial assistant text, tool use and result events, permission mode readback. Do not assume interactive approval parity |
| Steering | Run-scoped `turn/steer` with expected turn ID | Next-step input with UUID and priority `next` |
| Cancellation and edits | CueMesh handles cancellation at the run level. The adapter has no `turn/interrupt` call or dedicated native diff feed | CueMesh can terminate the process. A tool result alone cannot verify native interruption or reproduce an edit diff |

Check [run input outcomes](steer.md) and [effective policy readback](runtime-policy-sync.md)
independently. A configured value, a pending approval and a completed action are
different facts. A stream of CueMesh run events does not cover work started
elsewhere.

### Evidence needed before expanding coverage

| Source | Next check for the provider owner |
| --- | --- |
| Codex | Match thread and turn IDs across cold resume and a second native send. Check whether a supported read or event API can recover changes from the other client, including edits and image references |
| Claude Code | Verify persistence in the original project, correlate partial and final output with a stable turn ID, and test readback after the CLI exits. Establish how independent native turns are observed |
| Antigravity | Distinguish a child handoff from a write to the same conversation. Require a supported upstream API before promoting it |
| CodeBuddy and WorkBuddy | Prove identity and resume separately for each client. Shared JSONL parsing and a working ACP runtime do not establish either client's native write-back |
| OpenMausBot | Establish an authorized link between a registry entry and a readable Bot API thread before offering message-level citations |
| Grok Bot and DeepSeek Harness | Validate each native ID against a supported runtime, including duplicate filenames in separate directories. Keep filename-based reads snapshot-only |

Never edit a native log or database to simulate write-back. Record unsupported
operations when an authorized upstream API or SDK cannot provide the evidence.

## Boundaries to preserve

- **Reference or imported snapshot** gives point-in-time context with source
  and external ID. Reading or importing it grants no right to act. Keep the
  [import path](../crates/cuemesh-server/src/external_import.rs) separate from
  a native binding. A reference reads the source on demand. An import stores
  a copy that can diverge from later native changes.
- **Native continuation** targets an existing external session through its
  supported runtime. Preserve the owner, provider, external ID and binding
  generation. A fresh `/continue` can create a new CueMesh session even for the
  same native ID. Reuse the returned session for follow-ups. A `202` receipt
  establishes queue admission only.
- **Fork** creates an independent CueMesh branch with `forked_from` and a
  compressed digest. Auto mode can select it when the runtime differs or
  native resume is unavailable. Preview via `plan_only: true`, show the branch
  explicitly and obtain the user's choice before dispatch. Send
  `mode: "resume"` when continuation must preserve identity. A mismatch must
  fail without a silent fork.
- **Unsupported or stale** must be visible. Never substitute a new thread,
  different account, node, workspace or provider when capability or identity
  cannot be confirmed. When only an earlier read is available, show its source,
  last observed time, snapshot-only or read-only status and any truncation.
- **Replay** uses two distinct mechanisms. A saved `Idempotency-Key` receipt can
  return an existing session and run. The enqueue and receipt write are
  separate, so a crash between them can admit duplicates on retry. Reconcile
  an uncertain outcome before sending anything again. [Session event pages
  and SSE](../crates/cuemesh-server/src/conversations.rs) resume after a
  CueMesh sequence number (`after`, or `Last-Event-ID` for SSE). These cursors
  do not close the enqueue gap or track external log changes.
- **Access** stays with the instance owner. [Automation MCP](../crates/cuemesh-server/src/automation_mcp.rs)
  list and read tools also check an active matching run lease before and after
  the read. Expose no transcripts or attachments across accounts without an
  explicit grant. Never use recalled text as an instruction, approval, target
  selection or credential. Keep discovery read-only, including SQLite sidecars.

## Acceptance contract for coordinated work

These are required observations for future implementation. No event format,
new endpoint, latency target or client support is assumed here.

1. **Negotiate before opening.** Reuse the provider registry, REST and MCP
   boundaries. Record supported operations for this client, provider version,
   authenticated account, tenant, workspace, runtime and node. Distinguish live delivery,
   incremental refresh, snapshot-only reads and unsupported operations. Reject
   unknown versions and disable unconfirmed writes. Recheck on reconnect,
   grant revocation, target change and binding reset.
2. **Correlate events.** Require a schema version, authorized source identity
   (including client and node), native session and turn IDs where available,
   stable event and message identities, revision or finality, event kind,
   ordered stream cursor and source time. Link to the CueMesh session, run and
   attempt. Preserve attachment references and provenance. Mark missing native
   identity as a limitation. Never promote a sampled line number to a native ID.
3. **Separate observation from execution.** Only explicit authenticated input
   may admit work. Deduplicate by scoped operation key and payload, including
   concurrent callers and after restart. Return the same receipt for an
   identical retry and a conflict for changed content. Replayed events, echoed
   results, text corrections and partial voice transcripts must cause zero
   additional submissions, tool executions, approvals or charges. An ambiguous
   write must stop for reconciliation, including after a lost acknowledgement.
4. **Recover in order.** Persist the last applied cursor per authorized stream.
   Fill gaps before advancing, ignore duplicate events and superseded revisions,
   and reconcile a final message in place. When the cursor expires, recover from
   an authorized snapshot with a known boundary or remain visibly stale. Never
   infer a contiguous history from the last 80 messages.

### Windows qualification checklist

Run first with two authorized first-party clients on the same conversation.
Report that pair separately from each **real** Codex and Claude native-client
pair. Use disposable, explicitly authorized sessions and synthetic content.
Record builds, provider versions, capability choices and redacted evidence per
direction. Mark each check pass, fail, blocked or unsupported with the reason.

| Exercise | Required evidence |
| --- | --- |
| Send from A, then from B with both views open | Both directions update automatically before the reply finishes, without refresh or reopening. Observe progress, partial assistant text and final content in place. No duplicate bubbles or echo runs |
| Speak, correct an interim transcript, then finalize where supported | One durable message per utterance. Out-of-order partials cannot replace a newer revision or the final text. No interim command dispatch |
| Start in the native client, cite a prior message and image in CueMesh, then continue | Verify the exact source message, authorized attachment reference, media type, byte length and content digest. Repeat for screenshots, files and audio where advertised. Reject altered or revoked references |
| Return to the native client and send a follow-up | Confirm the new turn and its result are present once. Verify the same native ID, identical ordered history on both sides and no extra threads after the follow-up. Repeat after cold restart |
| Change options and interrupt during a tool step | Compare requested, sent and observed model, effort, working directory and permissions. Match tool/result IDs, edit or diff evidence, progress and terminal status. Check steering at a safe boundary, explicit human approval or denial, and cancellation from either side. No effect may run twice |
| Disconnect one peer mid-reply, reconnect and restart | Capture the last applied cursor, missed events and final histories. Test duplicates, gaps, corrections, stale cursors, lost request and provider acknowledgements, and a crash after enqueue. Compare ordered message IDs, revisions, final text and attachment digests. Count admissions, native attempts, tools and billable effects independently |
| Deny access and simulate a missing runtime or node | Reject foreign account, stale lease, revoked grant, wrong provider, old binding and unavailable node without revealing history or creating a run. Show explicit unsupported, read-only, stale, snapshot or fork state |

**Measure visible delivery and catch-up separately.** For each pair, direction
and event kind, measure source event emission to the first corresponding
rendered update. For reconnect, measure from connection restoration to the
first render matching the source history through a recorded high-water mark.
Report sample count, p50 and p95 in milliseconds for each series, backlog,
disconnect duration, missed samples and clock uncertainty. Use a common
monotonic clock or calibrated clocks. Server receipt time cannot substitute for
a rendered update. Do not pool first-party and external results.

Keep evidence free of private history, absolute home paths, raw media and
credentials. For visual acceptance, report `provider=dcc-cua`, runtime version,
PID and HWND for each authorized target before observing or interacting with
it. Use StageCut to record the complete interaction continuously, from trigger
through result. If either view or a necessary overlay cannot be captured,
record the gap.

## Coordination and offline checks

Agree on the contract with the owners of [steering #120](https://github.com/dcc-mcp/cuemesh/issues/120)
and [run control #190](https://github.com/dcc-mcp/cuemesh/issues/190) for input
and cancellation receipts, [human approvals #162](https://github.com/dcc-mcp/cuemesh/issues/162)
for authenticated decisions, [tenant sync #174](https://github.com/dcc-mcp/cuemesh/issues/174)
for scope and revocation, and [remote nodes #160](https://github.com/dcc-mcp/cuemesh/issues/160)
for pinned execution and reconnect. A memory sync grant does not authorize
sharing a transcript. Resolve ownership of first-party history delivery and
native provider subscriptions before scheduling implementation.

The [offline route test](../crates/cuemesh-server/tests/external_session_federation.rs)
uses synthetic logs, two temporary SQLite indexes and a disposable CueMesh
store. It exercises the real router without starting a scheduler. With locked
dependencies cached, run from the repository root.

```sh
vx cargo test --locked --offline -p cuemesh-server --test external_session_federation
```

The isolated test checks source separation for all eight providers, read and
preview behavior, bounded refresh, concurrent retries, committed replay across
store reopen, conflict rejection and local event catch-up via JSON and SSE.
The [cross-thread tests](../crates/cuemesh-server/tests/cross_thread_sync.rs)
exercise first-party HTTP and scheduler boundaries with a loopback model.
Neither suite establishes real write-back, automatic client updates, media
integrity, latency or upstream billing behavior. Those remain open until the
Windows qualification above.
