//! Keep external bearers on account-scoped routes. A number of legacy
//! handlers still use the host's State rather than ScopedState. A new host
//! route must never inherit user access simply by being mounted under /api/v1.
use super::authenticate;
use crate::{
    accounts, extract_account_credential, has_api_token, has_sse_query_token, AppState, ServerError,
};
use axum::{body::Body, extract::MatchedPath};
use cuemesh_core::platform::{AuthMethod, Principal};
use http::{header, HeaderMap, Method, Request};

fn account_route(method: &Method, path: &str) -> bool {
    match path {
        "/api/v1/agents" => matches!(*method, Method::GET | Method::HEAD),
        "/api/v1/accounts/me"
        | "/api/v1/agents/{id}"
        | "/api/v1/sessions"
        | "/api/v1/sessions/search"
        | "/api/v1/sessions/import"
        | "/api/v1/sessions/cleanup"
        | "/api/v1/sessions/{id}"
        | "/api/v1/sessions/{id}/messages"
        | "/api/v1/sessions/{id}/export"
        | "/api/v1/sessions/{id}/runs"
        | "/api/v1/sessions/{id}/approvals"
        | "/api/v1/sessions/{id}/events"
        | "/api/v1/sessions/{id}/events.json"
        | "/api/v1/sessions/{id}/context"
        | "/api/v1/sessions/{id}/usage"
        | "/api/v1/sessions/{id}/compact"
        | "/api/v1/sessions/{id}/reset"
        | "/api/v1/sessions/{id}/reconcile"
        | "/api/v1/sessions/{id}/admit"
        | "/api/v1/sessions/{id}/provenance"
        | "/api/v1/sessions/{id}/handoffs"
        | "/api/v1/handoffs/{handoff_id}"
        | "/api/v1/tasks"
        | "/api/v1/tasks/{id}"
        | "/api/v1/tasks/{id}/cancel"
        | "/api/v1/scheduler"
        | "/api/v1/schedules"
        | "/api/v1/schedules/events"
        | "/api/v1/schedules/{id}"
        | "/api/v1/schedules/{id}/fire"
        | "/api/v1/runs"
        | "/api/v1/runs/{id}"
        | "/api/v1/runs/{id}/events"
        | "/api/v1/runs/{id}/inputs"
        | "/api/v1/runs/{id}/commands"
        | "/api/v1/runs/{id}/children"
        | "/api/v1/runs/{id}/goal"
        | "/api/v1/runs/{id}/cancel"
        | "/api/v1/runs/{run_id}/approvals/{approval_id}"
        | "/api/v1/approvals"
        | "/api/v1/approvals/{id}"
        | "/api/v1/contexts/search"
        | "/api/v1/contexts/{client_id}/{context_id}/records/{record_id}"
        | "/api/v1/contexts/{client_id}/evolution"
        | "/api/v1/contexts/{client_id}/evolution/evaluate"
        | "/api/v1/contexts/{client_id}/evolution/promote"
        | "/api/v1/contexts/{client_id}/evolution/rollback"
        | "/api/v1/contexts/{client_id}/evolution/suggest" => true,
        _ => memory_route(path),
    }
}

fn memory_route(path: &str) -> bool {
    matches!(
        path,
        "/api/v1/personal/{id}/memory"
            | "/api/v1/personal/{id}/memory/file"
            | "/api/v1/personal/{id}/memory/update"
            | "/api/v1/personal/{id}/memory/recall"
            | "/api/v1/personal/{id}/memory/search"
            | "/api/v1/personal/{id}/memory/read"
            | "/api/v1/personal/{id}/memory/records"
            | "/api/v1/personal/{id}/memory/query"
    )
}

/// Narrow exception to the legacy personal owner gate. Never extend it to
/// credential stores, automation, integrations or the shared connector registry.
pub(crate) fn mapped_memory_request(request: &Request<Body>) -> bool {
    let extensions = request.extensions();
    let (Some(route), Some(principal), Some(scoped)) = (
        extensions.get::<MatchedPath>(),
        extensions.get::<Principal>(),
        extensions.get::<accounts::ScopedAppState>(),
    ) else {
        return false;
    };
    memory_route(route.as_str())
        && matches!(
            principal.auth_method,
            AuthMethod::OidcJwt | AuthMethod::ExternalGateway
        )
        && super::account_id(principal) == Some(scoped.0.account_id.as_str())
}

fn credential_count(headers: &HeaderMap) -> usize {
    headers.get_all(header::AUTHORIZATION).iter().count()
        + headers.get_all("x-cuemesh-token").iter().count()
}

/// Viewer routes have their own capability verifier. An explicit credential
/// must never fall through to an owner cookie, even on this separate router.
pub(crate) fn isolate_viewer_credentials(state: &AppState, headers: &mut HeaderMap) -> bool {
    if state.identity.is_none() {
        return true;
    }
    match credential_count(headers) {
        0 => true,
        1 => {
            headers.remove(header::COOKIE);
            true
        }
        _ => false,
    }
}

/// Ok(false) means the existing local / static authentication path owns
/// this request. An explicit failed bearer never returns Ok(false).
pub(crate) async fn scope_request(
    state: &AppState,
    request: &mut Request<Body>,
) -> Result<bool, ServerError> {
    if state.identity.is_none() {
        return Ok(false);
    }
    let headers = request.headers();
    let explicit = credential_count(headers);
    let mut query_tokens = request
        .uri()
        .query()
        .unwrap_or_default()
        .split('&')
        .filter_map(|part| part.strip_prefix("access_token="));
    if let Some(token) = query_tokens.next() {
        // Preserve existing EventSource credentials. Never accept JWTs in URLs.
        if explicit > 0
            || query_tokens.next().is_some()
            || request.method() != Method::GET
            || !request.uri().path().ends_with("/events")
            || !(token.starts_with(accounts::ACCOUNT_TOKEN_PREFIX)
                || has_sse_query_token(state, request))
        {
            return Err(ServerError::Unauthorized);
        }
        return Ok(false);
    }
    if explicit > 1 {
        return Err(ServerError::Unauthorized);
    }
    if explicit == 0
        || has_api_token(state, headers)
        || extract_account_credential(headers).is_some()
    {
        return Ok(false);
    }

    let principal = authenticate(state, headers).await?;
    let path = request
        .extensions()
        .get::<MatchedPath>()
        .ok_or(ServerError::Forbidden)?;
    if !account_route(request.method(), path.as_str()) {
        return Err(ServerError::Forbidden);
    }
    let scoped = state.for_principal(&principal).await?;
    request.headers_mut().remove(header::COOKIE);
    for name in [
        "x-cuemesh-account-id",
        "x-cuemesh-tenant-id",
        "x-cuemesh-user-id",
        "x-cuemesh-workspace-id",
        "x-cuemesh-roles",
        "x-forwarded-user",
        "x-tenant-id",
        "x-user-id",
        "x-workspace-id",
    ] {
        request.headers_mut().remove(name);
    }
    if let Some(auth) = request.headers_mut().get_mut(header::AUTHORIZATION) {
        auth.set_sensitive(true);
    }
    request.extensions_mut().insert(principal);
    request
        .extensions_mut()
        .insert(accounts::ScopedAppState(scoped));
    Ok(true)
}
