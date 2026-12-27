//! Keep collaboration grants private to the account, agent and exact project.
//! The public contract contains a stable identifier, never the origin or key.
use super::{
    profiles::{Profile, Provider},
    Failure, Result, Scope,
};
use crate::{
    resource_access::{Decision, Mode, Policy},
    AppState, Operation,
};
use std::collections::BTreeMap;

impl Provider {
    fn key(self) -> &'static str {
        match self {
            Self::Github => "github",
            Self::Multica => "multica",
            Self::Shotgrid => "shotgrid",
        }
    }

    fn decision(self, policy: &Policy) -> Decision {
        policy
            .tracker(self.key(), self.key())
            .restrict(policy.provider("collaboration"))
            .restrict(policy.mcp("cuemesh_automation"))
    }

    fn grant(self, profile: &Profile) -> String {
        format!("{}:{}", self.key(), profile.fingerprint())
    }

    pub(super) fn access(self, scope: &Scope, profile: &Profile) -> Result<Decision> {
        let policy = scope.state.policy().map_err(|_| Failure::Forbidden)?;
        let mut access = self
            .decision(&policy)
            .restrict(policy.runtime(&scope.agent));
        if let Some(contract) = &scope.state.deployment {
            let granted = contract
                .accessible_resources
                .tool_providers
                .get(&self.grant(profile))
                .copied()
                .unwrap_or(Mode::Disabled);
            access = access.restrict(Decision {
                access_mode: granted.max(contract.permission_boundary.access_level),
                access_source: "deployment_contract".into(),
            });
        }
        Ok(access)
    }

    pub(super) fn require(self, scope: &Scope, profile: &Profile, op: Operation) -> Result<()> {
        let access = self.access(scope, profile)?;
        access.require(op).map_err(|_| match access.access_mode {
            Mode::Disabled => Failure::ResourceDisabled,
            _ => Failure::ResourceReadOnly,
        })
    }
}

pub(crate) fn admitted(
    state: &AppState,
    agent: &str,
    policy: &Policy,
    automation: &Decision,
) -> BTreeMap<String, Mode> {
    // A malformed collaboration configuration grants nothing. Unrelated
    // conversations stay usable, and discovery reports the configuration error.
    Profile::for_agent(state, agent)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|profile| {
            profile.secret(state, agent).ok()?;
            let provider = profile.target.provider;
            let mode = provider
                .decision(policy)
                .restrict(automation.clone())
                .access_mode;
            (mode != Mode::Disabled).then(|| (provider.grant(&profile), mode))
        })
        .collect()
}
