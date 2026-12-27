# External identity for CueMesh accounts

Use one CueMesh instance with your existing login system. The API accepts a
signed OpenID Connect (OIDC) JWT or a short-lived assertion from a trusted
gateway. CueMesh verifies each bearer and maps it to an existing
[isolated account](adr/0008-local-multi-account-isolation.md). The login
system never handles the CueMesh owner token.

## Set up the service

1. Configure `CUEMESH_TOKEN` through your service's secret manager. Set
   `CUEMESH_ACCOUNTS_DIR` to a private, persistent directory. Keep both settings
   across restarts. Remote mode and non-loopback listeners still require an
   owner token. Use TLS between clients, the gateway and CueMesh.
2. As the owner, create each internal account once with
   `POST /api/v1/accounts` and a body such as `{"id":"alice"}`. Store the
   returned static token securely if a service needs it. Human users do not
   need it. Do not log the response. Unknown accounts and unmapped subjects
   cannot sign in.
3. Save the following JSON outside user-writable workspaces. Substitute the
   provider's exact issuer, audience, configured public key endpoint (JWKS)
   and immutable subject IDs. Keep only the providers and grants you use.
   Give the CueMesh service read-only access.
4. Set `CUEMESH_IDENTITY_FILE` to that file's absolute path and start
   `cuemesh serve`. Rust hosts can use `AppState::with_identity_file`.
   A missing or invalid configured file fails startup. An unset variable
   preserves the usual local loopback and static-token behavior.

```json
{
  "providers": [
    {
      "id": "work",
      "kind": "oidc_jwt",
      "issuer": "https://login.example.org/realms/studio",
      "jwks_url": "https://login.example.org/realms/studio/protocol/openid-connect/certs",
      "audience": "cuemesh",
      "algorithms": ["RS256"],
      "jwks_ttl_seconds": 300,
      "claim_roles": [
        {"claim": "/realm_access/roles", "value": "art-lead", "role": "reviewer"}
      ]
    },
    {
      "id": "portal",
      "kind": "external_gateway",
      "issuer": "https://portal.example.org",
      "jwks_url": "https://portal.example.org/keys",
      "audience": "cuemesh-api",
      "algorithms": ["ES256"]
    }
  ],
  "mappings": [
    {
      "provider": "work",
      "issuer": "https://login.example.org/realms/studio",
      "external_subject": "employee-184",
      "account_id": "alice",
      "tenant_id": "studio",
      "workspace_id": "lighting",
      "roles": ["artist"],
      "enabled": true
    },
    {
      "provider": "portal",
      "issuer": "https://portal.example.org",
      "external_subject": "portal-user-52",
      "account_id": "alice",
      "tenant_id": "studio",
      "workspace_id": "lighting"
    }
  ]
}
```

Each provider needs a unique `id` and a unique `issuer`. An unverified issuer
can select only one configured verifier. Only that verifier's pinned JWKS URL
is fetched. HTTPS is required except for literal loopback IP addresses used
by local issuers. Redirects, URL credentials and fragments are rejected.
The file limit is 1 MiB. Unknown fields, duplicate grants, mismatched provider
and issuer pairs, unsupported algorithms and reserved account IDs fail
validation.

## Send a request

Send a single `Authorization: Bearer <signed-jwt>` header to
`GET /api/v1/accounts/me`. Verify the expected `account_id`, `subject_id`,
`tenant_id`, `workspace_id`, `roles`, `scopes` and `auth_method` before
using `GET /api/v1/sessions` or
`POST /api/v1/personal/maya/memory/records` with
`{"op":"search","query":"lighting"}`. Never send a JWT in a URL or
`x-cuemesh-token`. Use a streaming HTTP client with a bearer header for
events. Do not combine authorization headers or credentials.

- **OIDC** uses the configured issuer's signed tokens. Configure an audience
  intended for this service. Providers such as Supabase Auth, Google, Keycloak,
  Authentik and Logto can use this path when their token and signing key
  settings match the contract below. There is no interactive login flow or
  automatic discovery in CueMesh.
- **Gateway** completes the upstream login itself, including OAuth logins
  whose upstream tokens are opaque. It must remove caller-supplied identity
  and authorization headers, sign its own JWT for CueMesh, publish its public
  keys and forward that JWT. Use a dedicated issuer and audience. A gateway
  assertion requires `iat` and a lifetime of at most 300 seconds from `iat`
  to `exp`. Protect the assertion like any other bearer during its lifetime.
  This flow does not accept a vendor OAuth token or create an owner cookie.

Both kinds require a signed compact JWT of at most 16 KiB with a nonempty
`kid`, exact `iss` and `sub`, a matching `aud` string or array of strings,
and a future `exp`. Send integer Unix seconds. CueMesh checks `nbf` and
`iat` when present, rejects future values and allows no clock skew. Keep
the service and issuer clocks synchronized. Configure `RS256` (RSA,
2048–8192 bits) or `ES256` (P-256) explicitly. Symmetric and unsigned tokens
are unsupported. The selected key must permit signature verification and its
algorithm metadata, when present, must match.

## Access and migration

The mapping key is `(provider, issuer, external_subject)`. Only the verified
`sub` selects a grant under that provider. The service derives
`subject_id = account:<account_id>` and loads that account's database, memory
and workspace. Tenant and workspace values come from the grant. They are
principal metadata. **The account is the data isolation boundary.** Map
people to separate accounts when they need private histories. To migrate,
add the new provider and grant for the same internal account, verify access,
then disable the old grant. No data copy is needed.

For several users sharing one account, set an optional `user_id` on each
mapping. This operator-assigned ID is 1–128 bytes and produces the internal
subject `account:<account_id>:user:<user_id>`. Use the same ID across
providers for one person. Without this field, aliases of the account keep
their existing shared subject. Both cases select the mapped account for
storage, live events and the outer quota. The subject controls the inner
request, model and execution limits. A token claim or header cannot set it.

Every mapped account has the `account-user` role and the `account:read` and
`account:write` scopes. The optional `roles` list adds labels. A
`claim_roles` rule adds only its configured role when a JSON Pointer into
the verified custom claims matches the configured string or an array
containing it. Role names use up to 64 lowercase ASCII letters, digits,
hyphens and underscores. Owner and admin roles are reserved. Token roles,
scopes, user and tenant hints grant no authority on their own.

Mapped users can access account-scoped sessions and messages, context recall
and evolution, personal memory, tasks, schedules, runs and approval records.
External roles remain labels. Even a mapped `approver` label cannot stand
in for a [human approval grant](postgresql.md#members-and-approvals).
Existing owner-only decisions remain restricted. Instance administration,
backups, browser pairing, host integrations and routes without an explicit
[account route grant](../crates/cuemesh-server/src/identity/routes.rs) are
unavailable to external bearers. Separate protocols such as service app keys,
artifact capabilities and sync credentials retain their own verifiers.

## Rotation, revocation and failures

- Every external request rereads the policy file and checks the live
  account registry. Replace the file atomically. Set `enabled` to `false`
  (default is `true`) or remove a grant to revoke just that login.
  `DELETE /api/v1/accounts/{id}` revokes all logins for the account.
  These changes apply to subsequent requests, including stream reconnects.
  They do not cancel an already accepted request or running task.
- `POST /api/v1/accounts/{id}/rotate-token` invalidates the previous static
  token and persists a cutoff for external assertions. Obtain a fresh token
  with a signed `iat` strictly later than the rotation second. Assertions
  without `iat` are rejected after the first rotation, including after a
  restart. Use an issuer that supplies `iat` or a trusted gateway.
- Public keys are cached per issuer for `jwks_ttl_seconds` (1–3600, default
  300). Publish a new `kid` for each key rotation. An unknown ID triggers a
  refresh. Concurrent fetches are combined and repeated misses or failures
  have a five-second cooldown. The client allows two seconds to connect,
  five seconds total, 256 KiB and 128 keys. A failed required refresh
  cannot use stale keys. Removing a key upstream may take up to the cache
  lifetime to propagate. Disable the mapping for immediate local revocation.
- Invalid, expired, unmapped or revoked credentials receive `401`. A route
  outside the account's grant returns `403`. An unreadable or invalid live
  policy or unavailable JWKS refresh returns `503`. A configured identity
  file disables anonymous owner access even on loopback. An explicit failed
  bearer cannot fall back to an owner cookie. Existing valid static tokens
  still work during an identity provider outage.

Run the local issuer and account isolation tests with
`vx cargo test --locked -p cuemesh-server --lib identity::tests`.
