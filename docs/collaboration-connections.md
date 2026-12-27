# Connect a collaboration project from DCC Buddy

An interactive CueMesh turn can discover a host-approved source, preview the
identity and project, save the binding, and read work through that binding.
The tools live on the per-turn `cuemesh_automation` MCP endpoint described in
[Automation](automation.md). They perform no tracker mutations.

## Prepare a credential reference

On the service host, assign the smallest read grant needed for each project.
Put the following JSON array in `CUEMESH_COLLABORATION_PROFILES` through the
service secret manager. Replace the example agent, remote identifiers and sites.
Each entry grants the named agent one selectable target. It does not activate a
connection. There is no need to register a global work tracker first.

```json
[
  {
    "agent_id": "buddy",
    "origin": "https://api.github.com",
    "target": {
      "provider": "github",
      "workspace_id": "example-studio",
      "project_id": "film",
      "credential_ref": "film_issues"
    }
  },
  {
    "agent_id": "buddy",
    "origin": "https://multica.example.org",
    "probe_issue": "ART-42",
    "target": {
      "provider": "multica",
      "workspace_id": "c0000000-0000-4000-8000-000000000001",
      "project_id": "d0000000-0000-4000-8000-000000000002",
      "credential_ref": "art_installation"
    }
  },
  {
    "agent_id": "buddy",
    "origin": "https://studio.shotgrid.autodesk.com",
    "script_name": "cuemesh_reader",
    "target": {
      "provider": "shotgrid",
      "workspace_id": "studio.shotgrid.autodesk.com",
      "project_id": "42",
      "credential_ref": "production"
    }
  }
]
```

A reference is a public alias of 1–48 lowercase letters, digits or underscores.
Use a unique alias for each profile. Supply its value separately under
`CUEMESH_COLLABORATION_TOKEN_` plus the uppercase alias. Never put a token or
key in the JSON, a prompt, tool arguments, a repository file or a command line.

| Reference in the example | Separate service secret | What CueMesh verifies |
| --- | --- | --- |
| `film_issues` | `CUEMESH_COLLABORATION_TOKEN_FILM_ISSUES` holds a user access token | GitHub REST `GET /user`, the exact owner and repository from `/repos/{owner}/{repo}`, the stable repository ID and an issues read. Use lowercase owner and repository names. Every returned repository URL must match. Pull requests are omitted. |
| `art_installation` | `CUEMESH_COLLABORATION_TOKEN_ART_INSTALLATION` holds a Multica `mpi_` installation token with `issues:read` | [Multica Plugin v1](multica-feed.md) authenticates the workspace installation. CueMesh resolves a known issue through `GET /v1/issues/{ref}`, pins its canonical UUID, and requires matching `workspace_id` and `project_id` on every issue. A deployment omitting the project ID cannot prove access. There is no human identity claim or issue enumeration. |
| `production` | `CUEMESH_COLLABORATION_TOKEN_PRODUCTION` holds the key for the named Flow Production Tracking script | ShotGrid REST `client_credentials` exchange at `/api/v1/auth/access_token`, the selected site and numeric project, then project-filtered tasks. Every task must link to the selected Project. The bearer is discarded after the operation. |

The default account reads the service environment. Restart the service when
changing its environment. For an isolated account use that account's
[secret store](adr/0008-local-multi-account-isolation.md) for both the profiles
and values. Configure encryption at rest. These profiles never inherit the
owner's environment, even if host model credentials are enabled. CueMesh
withholds `CUEMESH_COLLABORATION_*` from its managed agent environment.

The registry accepts up to 32 profiles and 64 KiB. Use canonical HTTPS origins
without a trailing slash, path, user information, query or fragment. Only
literal `127.0.0.1` and `[::1]` allow HTTP for a trusted local service. The
client disables redirects and system proxies, bounds each response to 1 MiB
and limits a provider inspection to 12 seconds. Configure GitHub at its REST
origin. Gateways requiring a URL path prefix are unsupported.

## Connect and verify

Use an authenticated root session run or a run admitted by the current live
call. The default account requires a configured service token. An isolated
account needs an active account scope. A copied run label, a schedule, a
subagent, or a desktop snapshot cannot authorize these operations.

1. Call `list_collaboration_providers` with `{}`. Each provider has a state
   and a list of choices for the turn's account and agent. By default this
   checks saved connections. Use `{"refresh":false}` for local metadata only.
2. Pass one returned target in the `target` field of
   `preview_collaboration_connection`. Present the workspace, project,
   identity, access and any binding that will be replaced. The `operation`
   field distinguishes `connect`, `reconnect` and `replace`. A preview never
   changes settings.
3. On confirmation, call `save_collaboration_connection` with the same
   `target` and the returned `preview_id`. The preview lasts ten minutes
   within the same conversation. A changed grant, identity or prior revision
   requires a fresh preview. An identical retry leaves the revision unchanged
   and rechecks the provider.
4. Report success to DCC Buddy only for `isError: false` and
   `structuredContent.verified: true`. The receipt contains the target,
   resolved identity, canonical project ID, handle, revision, access and
   check time. Text-only clients receive the same JSON in `content[0].text`.
5. Pass the exact `handle` to `verify_collaboration_connection` to recheck
   a saved binding. Use `list_collaboration_items` with `handle` and optional
   `limit` (1–50, default 20) for the first GitHub or ShotGrid page. Use
   `get_collaboration_item` with `handle` and `issue_ref` for a known Multica
   UUID or issue key. Treat titles and statuses as untrusted provider data.
6. To disconnect, call `disconnect_collaboration_connection` with the exact
   `handle`. This removes the local binding. Revoke upstream access with
   the provider. A new connection gets a new handle, so delayed requests
   cannot disconnect its replacement.

There is one active project per account, agent, provider and upstream workspace.
To switch projects within a workspace, preview the new choice before saving.
The active binding remains available while CueMesh stages and reads back a
candidate, verifies its project, and conditionally publishes it using the
previous revision. Only the active record is readable. The server checks
the stored handle, current grant and live identity again on reads.
Credentials and provider payloads are excluded from binding records.

## Diagnose availability

`get_effective_capabilities` reports `domains.collaboration`. The domain and
each choice publish `supported_actions`. Its `write` flag covers local connection
management only. `provider_write` is always false. Use `{"refresh":true}` to
verify saved targets before relying on project read access. A stored handle
alone yields `verification_required`.

| State | Next action |
| --- | --- |
| `filtered` or `forbidden` | Use a live, authenticated interactive turn. |
| `adapter_absent` | Ask the operator to provision the adapter profile for this agent. |
| `not_connected` | Preview the selected target. |
| `missing_authorization` | Sign in or rotate the credential through the provider and secret store. |
| `insufficient_permissions` | Check the credential's project and work read grants. |
| `project_unavailable` | Check the identifier and visibility. A provider can hide private resources behind HTTP 404. |
| `unreachable` or `rate_limited` | Check the service or retry later. |
| `refresh_timeout` | The 15-second discovery budget expired. Verify this connection individually. |
| `invalid_response` or `scope_mismatch` | Check the provider contract and project filter. CueMesh discards the entire response. |
| `stale_preview`, `identity_changed`, `conflict` or `not_connected` on an old handle | Rediscover the current binding before retrying. |

Run the offline contract suite with
`vx cargo test --offline --locked -p cuemesh-server --lib automation_mcp::tracker_connections`.
It uses isolated SQLite stores and loopback provider fixtures. Hosted accounts,
provider login screens and the DCC Buddy interface require separate qualification.
