//! Trust boundary. An operator grants exactly one agent a named project and
//! credential. A model cannot select a URL, arbitrary environment key or account.
use super::{digest, guard, Failure, Result, Scope};
use crate::accounts::DEFAULT_ACCOUNT_ID;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

const PROFILES: &str = "CUEMESH_COLLABORATION_PROFILES";
const MAX_PROFILES: usize = 32;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Provider {
    Multica,
    Github,
    Shotgrid,
}

impl Provider {
    pub(super) const ALL: [Self; 3] = [Self::Multica, Self::Github, Self::Shotgrid];

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Multica => "Multica",
            Self::Github => "GitHub",
            Self::Shotgrid => "ShotGrid (Flow Production Tracking)",
        }
    }

    pub(super) fn read_action(self) -> &'static str {
        match self {
            Self::Multica => super::tools::GET,
            Self::Github | Self::Shotgrid => super::tools::LIST,
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Workspace {
    pub provider: Provider,
    pub workspace_id: String,
}

impl Workspace {
    pub(super) fn settings_key(&self, scope: &Scope) -> String {
        let id = digest(serde_json::json!([
            scope.state.account_id,
            scope.agent,
            self
        ]));
        format!("collaboration:v1:{id}")
    }
}

/// Short-lived authority for one inspection. A provider adapter must check
/// this before each exchange and before returning data from the final one.
pub(super) struct Access<'a> {
    scope: &'a Scope,
    key: String,
    revision: i64,
    pub profile: &'a Profile,
    pub credential: String,
}

impl<'a> Access<'a> {
    pub(super) fn new(scope: &'a Scope, profile: &'a Profile, revision: i64) -> Result<Self> {
        Ok(Self {
            scope,
            profile,
            revision,
            key: profile.target.workspace().settings_key(scope),
            credential: profile.credential(scope)?,
        })
    }

    pub(super) async fn check(&self) -> Result<()> {
        guard(self.scope).await?;
        let (current, _) = self
            .scope
            .state
            .store
            .settings(&self.key)
            .await
            .map_err(|_| Failure::Storage)?;
        if current != self.revision {
            return Err(Failure::Conflict);
        }
        if self.profile.credential(self.scope)? != self.credential {
            return Err(Failure::IdentityChanged);
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    pub provider: Provider,
    pub workspace_id: String,
    pub project_id: String,
    pub credential_ref: String,
}

impl Target {
    pub(super) fn workspace(&self) -> Workspace {
        Workspace {
            provider: self.provider,
            workspace_id: self.workspace_id.clone(),
        }
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Profile {
    agent_id: String,
    pub target: Target,
    pub origin: String,
    pub script_name: Option<String>,
    pub probe_issue: Option<String>,
}

fn segment(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn canonical_uuid(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| !id.is_nil() && id.to_string() == value)
}

// Do not inherit the owner's collaboration grants or tokens in isolated
// accounts, even if the account opted into inheriting host model credentials.
fn service_value(
    state: &crate::AppState,
    secrets: &BTreeMap<String, String>,
    name: &str,
) -> Result<Option<String>> {
    if let Some(value) = secrets.get(name) {
        return Ok(Some(value.clone()));
    }
    if state.account_id != DEFAULT_ACCOUNT_ID {
        return Ok(None);
    }
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(Failure::Configuration),
    }
}

impl Profile {
    fn valid(&self) -> bool {
        let t = &self.target;
        // Lowercase, one spelling per key. Do not collapse '-' and '_'.
        if !(1..=48).contains(&t.credential_ref.len())
            || !t
                .credential_ref
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            || !crate::context_recall::valid_id(&self.agent_id)
        {
            return false;
        }
        let Ok(url) = reqwest::Url::parse(&self.origin) else {
            return false;
        };
        // Canonical origins only. Never send credentials to an arbitrary path,
        // a redirect, or a non-loopback cleartext origin.
        if url.origin().ascii_serialization() != self.origin
            || url.host_str().is_none()
            || !(url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))))
        {
            return false;
        }
        match t.provider {
            Provider::Github => {
                self.script_name.is_none()
                    && self.probe_issue.is_none()
                    && segment(&t.workspace_id)
                    && segment(&t.project_id)
                    && t.workspace_id == t.workspace_id.to_ascii_lowercase()
                    && t.project_id == t.project_id.to_ascii_lowercase()
            }
            Provider::Multica => {
                self.script_name.is_none()
                    && canonical_uuid(&t.workspace_id)
                    && canonical_uuid(&t.project_id)
                    && self
                        .probe_issue
                        .as_deref()
                        .is_some_and(crate::multica_feed::issue_ref)
            }
            Provider::Shotgrid => {
                self.probe_issue.is_none()
                    && self.script_name.as_deref().is_some_and(segment)
                    && url.host_str() == Some(t.workspace_id.as_str())
                    && t.project_id
                        .parse::<u64>()
                        .is_ok_and(|id| id > 0 && id.to_string() == t.project_id)
            }
        }
    }

    pub(super) fn grants(scope: &Scope) -> Result<Vec<Self>> {
        Self::for_agent(&scope.state, &scope.agent)
    }

    pub(super) fn for_agent(state: &crate::AppState, agent: &str) -> Result<Vec<Self>> {
        let secrets = state
            .account_secrets
            .read()
            .map_err(|_| Failure::Configuration)?;
        Self::registered(state, agent, &secrets)
    }

    fn registered(
        state: &crate::AppState,
        agent: &str,
        secrets: &BTreeMap<String, String>,
    ) -> Result<Vec<Self>> {
        let Some(raw) = service_value(state, secrets, PROFILES)? else {
            return Ok(Vec::new());
        };
        if raw.len() > 64 * 1024 {
            return Err(Failure::Configuration);
        }
        let mut profiles: Vec<Self> =
            serde_json::from_str(&raw).map_err(|_| Failure::Configuration)?;
        let mut ids = BTreeSet::new();
        if profiles.len() > MAX_PROFILES
            || profiles.iter().any(|profile| {
                !profile.valid() || !ids.insert(profile.target.credential_ref.as_str())
            })
        {
            return Err(Failure::Configuration);
        }
        profiles.retain(|profile| profile.agent_id == agent);
        Ok(profiles)
    }

    pub(super) fn resolve(scope: &Scope, target: &Target) -> Result<Self> {
        Self::grants(scope)?
            .into_iter()
            .find(|profile| &profile.target == target)
            .ok_or(Failure::AdapterAbsent)
    }

    pub(super) fn fingerprint(&self) -> String {
        digest(serde_json::json!([1, self]))
    }

    pub(super) fn credential(&self, scope: &Scope) -> Result<String> {
        self.target
            .provider
            .require(scope, self, crate::Operation::Read)?;
        self.secret(&scope.state, &scope.agent)
    }

    pub(super) fn secret(&self, state: &crate::AppState, agent: &str) -> Result<String> {
        // Check the destination and read the corresponding secret under one
        // lock. Queued requests must not forward a rotated key to an old host.
        let secrets = state
            .account_secrets
            .read()
            .map_err(|_| Failure::Configuration)?;
        let grant = Self::registered(state, agent, &secrets)?
            .into_iter()
            .find(|profile| profile.target == self.target)
            .ok_or(Failure::AdapterAbsent)?;
        if grant != *self {
            return Err(Failure::IdentityChanged);
        }
        let name = format!(
            "CUEMESH_COLLABORATION_TOKEN_{}",
            self.target.credential_ref.to_ascii_uppercase()
        );
        service_value(state, &secrets, &name)?
            .filter(|value| {
                (8..=8192).contains(&value.len())
                    && value.bytes().all(|b| b.is_ascii_graphic())
                    && state.token.as_ref() != Some(value)
                    && !value.starts_with(crate::accounts::ACCOUNT_TOKEN_PREFIX)
                    && (self.target.provider != Provider::Multica || value.starts_with("mpi_"))
            })
            .ok_or(Failure::MissingAuthorization)
    }
}
