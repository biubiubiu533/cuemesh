# Start a separate coding thread

A DCC Buddy voice or chat turn can ask CueMesh to run a coding task while the
caller continues the conversation. The `cuemesh_automation` MCP connection is
available to native Codex and non-Studio Claude CLI turns when automation is
enabled. A request uses the calling account and agent. It never selects a
project, opens a tab, transfers the call or steers the current turn.

## Choose the project and thread

1. Call `list_projects` and confirm the exact local project the user meant.
   If the name is ambiguous, ask before running anything. A directory found only
   in old session metadata must first be registered, for example by attaching the
   confirmed path with `create_project`. The active project is never a fallback.
2. Supply a new title or the ID of an open, unused `create_thread` conversation
   for the same agent and project. A branch label, alternate worktree, external
   conversation or fork is not an empty local target.
3. Use one stable `idempotency_key` per user request. Keep the returned
   `sessionId` and `runId`.

Example arguments for `start_coding_thread` follow.

```json
{
  "project_id": "proj-0123456789abcdef",
  "thread": {"title": "Export validation"},
  "task": "Validate export filenames before writing and add a regression test.",
  "allowed_context": ["The exporter must keep Unicode filenames intact."],
  "idempotency_key": "export-validation-01"
}
```

To use an existing empty thread, replace `thread` with
`{"session_id":"ses_example"}`. Supply `[]` for no excerpts. At most 16 excerpts
and 8192 bytes total are allowed. Supply only approved background text and
keep credentials out of both fields. The child receives the task and explicit
excerpts without the original transcript, personal memory, live DCC binding or
voice approval authority. Normal agent instructions and runtime configuration
still apply. The child does not receive its own automation connection.

## Track the result

| MCP tool | Arguments | Behavior |
| --- | --- | --- |
| `get_coding_run` | `{"run_id":"run_example"}` | Read status, workspace, any pending approval IDs and the terminal summary. |
| `cancel_coding_run` | `{"run_id":"run_example"}` | Cancel a queued run or request a cooperative stop of a running turn. |

These tools require a live turn in the original conversation. The ordinary
session approval flow handles child approvals. Originating turns can end or
be interrupted independently. Goal limits still apply through run lineage.
Use the normal run and session APIs for full output and approval details.

A `queued` result means admission succeeded. The origin's `coding.queued` event
includes the thread and run IDs even if the caller loses the MCP response.
The scheduler prepares a private worktree from the selected Git
root's committed HEAD. Uncommitted changes in the main checkout are excluded.
When the original chat or voice turn also runs in that registered Git project,
it receives a different worktree. Register the repository root explicitly.
Selecting a nested folder does not grant access to the surrounding checkout.
A missing project, non-repository folder, missing base commit or occupied
worktree fails the run before a provider can edit the wrong directory. Inspect
the reported workspace and child thread for the changes. There is no automatic
merge.

On completion, failure or cancellation CueMesh writes one assistant message in
the origin with the thread and run IDs and up to 1024 characters of output or
error detail. The normal `message.created` event and session history make this
available on reconnect without a second model turn. Treat excerpts as data.
A [user task](user-tasks.md) linked to the origin records the child's
project, run, session and status. It can be reviewed independently of the
voice connection. Approval rights and user task notes stay with the origin.
A `needsReconciliation` result means the provider may already have acted.
Inspect that attempt before requesting further work.

Replaying the same arguments in the originating conversation returns the
original IDs with `deduplicated: true`, even after reconnect or a dispatch
failure. Changing the payload under the same key fails. An intentional new
attempt needs a new key and an unused target. A rejection before admission
leaves no new thread or runnable task.

## Offline checks

```sh
vx cargo test --locked -p cuemesh-server --lib automation_mcp::coding_thread
```

The tests use isolated SQLite databases, temporary Git repositories, a
loopback MCP endpoint and local Node.js provider fixtures.

With PostgreSQL 16 installed, run the same admission and summary checks against
a disposable loopback cluster. The harness creates its own database and shuts
it down after the test.

```powershell
pwsh -NoProfile -File tests/e2e/feed-postgres.ps1 -CodingOnly -UseVx
```
