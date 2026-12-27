//! Account limits are evaluated after authentication and use the very same
//! tenant store as the request. Never use workspace, headers or prompt JSON.
use super::*;
use cuemesh_core::platform::Principal;
use cuemesh_persist::quota::{Exhausted, Limits, Resource, Subject};

mod members;
pub(super) use members::Members;

#[derive(Clone, Copy)]
pub(crate) struct Policy {
    clock: fn() -> i64,
    requests: Limits,
    models: Limits,
    lanes: Limits,
}

impl Policy {
    #[cfg(test)]
    pub(super) fn testing(requests: Limits) -> Self {
        Self {
            clock: || 12345,
            requests,
            models: Limits { tenant: 2, user: 1 },
            lanes: Limits { tenant: 3, user: 2 },
        }
    }

    pub(super) fn load(shared: bool) -> Result<Option<Self>, String> {
        let mut configured = shared;
        let mut read = |name: &str, default: u32| match std::env::var(name) {
            Err(std::env::VarError::NotPresent) => Ok(default),
            value => {
                configured = true;
                value
                    .ok()
                    .and_then(|v| v.parse::<u32>().ok())
                    .filter(|n| *n > 0)
                    .ok_or_else(|| format!("{name} must be a positive integer"))
            }
        };
        let policy = Self {
            clock: || Utc::now().timestamp(),
            requests: Limits {
                tenant: read("CUEMESH_TENANT_REQUESTS_PER_MINUTE", 600)?,
                user: read("CUEMESH_USER_REQUESTS_PER_MINUTE", 120)?,
            },
            models: Limits {
                tenant: read("CUEMESH_TENANT_MODEL_REQUESTS_PER_MINUTE", 120)?,
                user: read("CUEMESH_USER_MODEL_REQUESTS_PER_MINUTE", 30)?,
            },
            lanes: Limits {
                tenant: read("CUEMESH_TENANT_LANES", 3)?,
                user: read("CUEMESH_USER_LANES", 2)?,
            },
        };
        if policy.lanes.tenant as usize >= scheduler::MAX_CONCURRENT_LANES
            || policy.lanes.user >= policy.lanes.tenant
        {
            return Err(format!(
                "lane limits must satisfy 0 < CUEMESH_USER_LANES < CUEMESH_TENANT_LANES < {}",
                scheduler::MAX_CONCURRENT_LANES
            ));
        }
        Ok(configured.then_some(policy))
    }
}

pub(super) fn lane_limits(state: &AppState) -> Option<Limits> {
    state.quotas.map(|p| p.lanes).or_else(|| {
        // Keep all six lanes in legacy single-user mode. Once a second
        // account exists, neither can monopolize the service.
        state
            .accounts
            .has_active_accounts()
            .then_some(Limits { tenant: 3, user: 2 })
    })
}

async fn charge(
    state: &AppState,
    subject: &Subject,
    resource: Resource,
) -> Result<(), ServerError> {
    let Some(policy) = state.quotas else {
        return Ok(());
    };
    let (limits, name) = match resource {
        Resource::Request => (policy.requests, "request"),
        Resource::Model => (policy.models, "model-api"),
    };
    if let Some(rejection) = state
        .store
        .admit_quota(subject, resource, limits, (policy.clock)())
        .await?
    {
        let scope = match rejection.exhausted {
            Exhausted::Tenant => "tenant",
            Exhausted::User => "user",
        };
        return Err(ServerError::Quota {
            scope,
            resource: name,
            retry_after: rejection.retry_after,
        });
    }
    Ok(())
}

pub(super) async fn model_attempt(state: &AppState) -> Result<(), ServerError> {
    charge(state, &Subject::current(), Resource::Model).await
}

/// Sync credentials are verified by the hub protocol, never by the regular
/// account middleware. A user's devices share one budget in the bound account.
pub(super) async fn memory_node(
    root: &AppState,
    binding: &cuemesh_persist::hybrid::Binding,
) -> Result<Subject, ServerError> {
    let account = root.for_account_id(&binding.account_id).await?;
    let principal = Principal {
        subject_id: format!("memory-node:{}", binding.user_id),
        tenant_id: binding.tenant_id.clone(),
        workspace_id: cuemesh_core::platform::DEFAULT_WORKSPACE_ID.into(),
        roles: vec!["memory-node".into()],
        scopes: vec!["sync:memory".into()],
        auth_method: cuemesh_core::platform::AuthMethod::DeviceGrant,
    };
    let subject = Subject::for_account(&principal, &account.account_id)?;
    charge(&account, &subject, Resource::Request).await?;
    Ok(subject)
}

pub(super) async fn admit(
    scoped: &AppState,
    principal: &Principal,
) -> Result<Subject, ServerError> {
    if identity::storage_account(principal) != Some(scoped.account_id.as_str()) {
        return Err(ServerError::Forbidden);
    }
    let subject = Subject::for_account(principal, &scoped.account_id)?;
    charge(scoped, &subject, Resource::Request).await?;
    Ok(subject)
}

/// Entry point shared by the API, MCP and artifact routes.
pub(super) async fn authenticated(
    scoped: AppState,
    principal: Principal,
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let subject = match admit(&scoped, &principal).await {
        Ok(subject) => subject,
        Err(error) => return error.into_response(),
    };
    request.extensions_mut().insert(principal);
    request
        .extensions_mut()
        .insert(accounts::ScopedAppState(scoped));
    subject.scope(next.run(request)).await
}

#[cfg(test)]
mod tests;
