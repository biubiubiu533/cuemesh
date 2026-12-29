# External session federation evidence

CueMesh currently verifies Codex and Claude federation through mock runtimes.
Those tests prove native resume argument mapping, binding generations,
provider mismatch rejection, idempotency, SSE cursor recovery and fork
provenance. They do not prove that a real native client sees a CueMesh-created
turn or that CueMesh subscribes to a native client's independent turn.

| Provider | Snapshot | Fork | Native resume | Live subscription | Attachments | Real client |
|---|---|---|---|---|---|---|
| Codex | mock contract verified | mock contract verified | mock contract verified | unverified | partial metadata only | unverified |
| Claude | mock contract verified | mock contract verified | mock contract verified | unverified | partial metadata only | unverified |

Owner coordination is still required for #120, #162, #174, #160 and #190
before any bidirectional continuation claim.

## Qualification entry point

The trusted Windows harness must create separate CODEX_HOME and
CLAUDE_CONFIG_DIR directories, use explicit binary paths, run real native
clients, and write only a sanitized evidence ledger. CueMesh does not launch
those clients from the default test suite.

    $env:CUEMESH_EXTERNAL_SESSION_REAL_E2E = '1'
    $env:CODEX_HOME = 'D:isolated-evidencecodex-home'
    $env:CLAUDE_CONFIG_DIR = 'D:isolated-evidenceclaude-config'
    $env:CUE_CODEX_BIN = 'C:Program FilesCodexcodex.exe'
    $env:CUE_CLAUDE_BIN = 'C:UsersPublicclaude.exe'
    vx python -I -B tests/e2e/external-session-qualification.py --evidence D:isolated-evidenceexternal-sessions.json

The two home directories must already exist, must be different, and must not
be the default user `.codex` or `.claude` directories. The two binary paths
must be absolute existing files. The gate checks these conditions before it
reads the sanitized evidence ledger.

The gate requires native IDs, ordered bidirectional turns, attachment
digests, reconnect recovery with zero duplicate effects and all owner
sign-offs. It rejects raw transcripts, credentials, tokens, and authorization
data.

The ledger records exactly one row per provider, with nonempty native session and turn IDs and both canonical directions, `cuemesh_to_native` and `native_to_cuemesh`. Attachment digests are SHA-256 hex strings; an empty list is valid when no attachments were involved. Successful validation reports `external_session_ledger_schema_validated` and `native_effects_verified: false`: this checks the sanitized ledger contract only. The trusted producer must still execute and independently verify native client effects before claiming real federation.
