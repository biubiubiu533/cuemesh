//! DCC Buddy collaboration setup on the turn-scoped automation endpoint.
//! Neither the general tracker registry nor a desktop snapshot grants access.
mod bindings;
mod catalog;
mod profiles;
mod providers;
mod tools;

use super::Scope;
use crate::accounts::DEFAULT_ACCOUNT_ID;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{atomic::Ordering, Arc};

mod access;
pub(crate) use access::admitted;
pub(super) use catalog::capabilities;
pub(super) use tools::{call, handles, tools};

type Result<T> = std::result::Result<T, Failure>;

fn digest(value: Value) -> String {
    hex::encode(Sha256::digest(value.to_string()))
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Failure {
    InvalidInput,
    Forbidden,
    ResourceDisabled,
    ResourceReadOnly,
    Configuration,
    AdapterAbsent,
    Unreachable,
    MissingAuthorization,
    InsufficientPermissions,
    ProjectUnavailable,
    RateLimited,
    RefreshTimeout,
    InvalidResponse,
    ScopeMismatch,
    IdentityChanged,
    Unsupported,
    NotConnected,
    StalePreview,
    Conflict,
    Storage,
}

impl Failure {
    // Fixed diagnostics only. In particular do not print deserializer errors,
    // which can include supplied field names, unknown variants or their values.
    fn report(self) -> Value {
        let reason = match self {
            Self::InvalidInput => "Use only the documented arguments and a discovered credential reference. Never send a secret.",
            Self::Forbidden => "An authenticated, active interactive turn is required.",
            Self::ResourceDisabled => "This provider is disabled for this run.",
            Self::ResourceReadOnly => "This provider is read_only for this run.",
            Self::Configuration => "Ask the operator to check the collaboration profiles.",
            Self::AdapterAbsent => "No matching adapter is provisioned for this agent and project.",
            Self::Unreachable => "The provider could not be reached. Check service availability.",
            Self::MissingAuthorization => "Sign in or rotate the credential in the provider's secure store.",
            Self::InsufficientPermissions => "The provider denied the required read access.",
            Self::ProjectUnavailable => "The requested resource is missing or hidden from this identity.",
            Self::RateLimited => "The provider rate limit was reached. Retry later.",
            Self::RefreshTimeout => "Discovery timed out. Verify this connection individually.",
            Self::InvalidResponse => "The provider returned an unusable response.",
            Self::ScopeMismatch => "The provider did not confirm the selected workspace and project.",
            Self::IdentityChanged => "The identity, project or grant changed. Preview the connection again.",
            Self::Unsupported => "This adapter does not support the requested read.",
            Self::NotConnected => "The connection does not exist or was replaced. Discover providers again.",
            Self::StalePreview => "The preview is invalid or expired. Preview the current target again.",
            Self::Conflict => "The connection changed concurrently. Read the current binding before retrying.",
            Self::Storage => "Could not confirm the saved binding. Read its state before retrying.",
        };
        json!({"state":self, "verified":false, "reason":reason})
    }
}

pub(super) async fn authorized(scope: &Scope) -> bool {
    let Some(session) = scope.session_id.as_deref() else {
        return false;
    };
    let state = &scope.state;
    if state.account_id == DEFAULT_ACCOUNT_ID {
        if state
            .token
            .as_deref()
            .is_none_or(|token| token.trim().is_empty())
        {
            return false;
        }
    } else if !state
        .for_account_id(&state.account_id)
        .await
        .is_ok_and(|current| Arc::ptr_eq(&current.scope, &state.scope))
    {
        return false;
    }
    let Ok(task) = scope.live_task().await else {
        return false;
    };
    if task.kind != "prompt"
        || task.thread_id.as_deref() != Some(session)
        || !matches!(state.store.run_parent(&scope.run).await, Ok(None))
        || !matches!(state.store.get_session(session).await, Ok(Some(s)) if s.agent_id == scope.agent && s.closed_at.is_none())
    {
        return false;
    }
    let interactive = match task.source.as_str() {
        // Only the server can assign "web" on session runs.
        "web" => true,
        "live" => {
            state
                .live_calls
                .owns_utterance_run(session, &scope.run)
                .await
        }
        _ => false,
    };
    interactive && scope.active.load(Ordering::SeqCst)
}

async fn guard(scope: &Scope) -> Result<()> {
    authorized(scope)
        .await
        .then_some(())
        .ok_or(Failure::Forbidden)
}

#[cfg(test)]
mod tests;
