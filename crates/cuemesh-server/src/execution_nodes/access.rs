//! Direct execution does not enter the prompt scheduler. Bind both journals
//! to the same controller admission. A worker can only reduce these grants.
use super::{config::Target, digest, Action, Binding, Fault, Request, Result, PROTOCOL, TASK_KIND};
use crate::{
    accounts,
    deployment::{self, Contract},
    resource_access::{Decision, Mode, Operation, Policy},
    AppState, TaskRecord,
};
use cuemesh_core::deployment::{DeploymentMode, HostKind};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Admission {
    pub(super) contract: Contract,
    binding_digest: String,
    reads: BTreeSet<String>,
}

pub(crate) fn node_access(
    policy: &Policy,
    id: &str,
    instance: &str,
    isolated: bool,
) -> (String, Decision) {
    let device = format!("execution:{id}/{instance}");
    let mut access = policy
        .node(id)
        .restrict(policy.runtime(PROTOCOL))
        .restrict(policy.provider(PROTOCOL))
        .restrict(policy.device(&device));
    // v1 has no authenticated account mapping on another OS. Never expose
    // the host's home, SSH configuration or seed to an isolated invocation.
    if isolated && id != "local" {
        access = access.restrict(Decision {
            access_mode: Mode::Disabled,
            access_source: "account_isolation".into(),
        });
    }
    (device, access)
}

fn require(mode: Mode, operation: Operation) -> Result<()> {
    match (mode, operation) {
        (Mode::Disabled, _) => Err(Fault::ResourceDisabled),
        (Mode::ReadOnly, Operation::Change) => Err(Fault::ResourceReadOnly),
        _ => Ok(()),
    }
}

fn current(state: &AppState, binding: &Binding) -> Result<Policy> {
    if state.account_id != accounts::DEFAULT_ACCOUNT_ID || state.deployment.is_some() {
        return Err(Fault::Denied);
    }
    if let Some(home) = state.runtime_home().map_err(|_| Fault::IsolationRequired)? {
        if binding.target()? != Target::Local {
            return Err(Fault::IsolationRequired);
        }
        let path = home
            .resolve("node repository", &binding.repository)
            .map_err(|_| Fault::IsolationRequired)?;
        if !crate::worktree_reclaim::same_path(
            std::path::Path::new(&path),
            std::path::Path::new(&binding.repository),
        ) {
            return Err(Fault::IsolationRequired);
        }
    }
    state.policy().map_err(|_| Fault::ResourceDisabled)
}

fn operation(binding: &Binding, action: &Action, reads: &BTreeSet<String>) -> Operation {
    match action {
        Action::Status | Action::ReadFile { .. } => Operation::Read,
        Action::McpTool { name, .. }
            if binding.dcc_instance_id.is_none() && reads.contains(name) =>
        {
            Operation::Read
        }
        // DCC tools retain the closed built-in classification.
        Action::McpTool { name, .. } if binding.dcc_instance_id.is_some() => {
            Policy::default().operation("dcc", name)
        }
        _ => Operation::Change,
    }
}

impl Admission {
    pub(super) fn new(state: &AppState, binding: &Binding) -> Result<Self> {
        let policy = current(state, binding)?;
        let (_, access) = node_access(
            &policy,
            &binding.node_id,
            &binding.instance_id,
            state.isolation.is_some(),
        );
        require(access.access_mode, Operation::Change)?;
        let mut contract = deployment::contract_for(state, access.access_mode)
            .map_err(|_| Fault::NodeContractMismatch)?;
        contract.execution_node = binding.node_id.clone();
        let resources = &mut contract.accessible_resources;
        if state.isolation.is_none() {
            resources.workspace_access = "node_repository".into();
            resources.workspace_roots = vec![PathBuf::from(&binding.repository)];
        }
        resources
            .runtimes
            .insert(PROTOCOL.into(), access.access_mode);
        let mut reads = BTreeSet::new();
        if let Some(endpoint) = &binding.mcp_endpoint {
            let mut mcp = policy.mcp(endpoint);
            if let Some(id) = &binding.dcc_instance_id {
                mcp = mcp.restrict(policy.dcc(Some(id)));
                if mcp.access_mode != Mode::Disabled {
                    resources.dcc_instances.insert(id.clone(), mcp.access_mode);
                }
            } else if mcp.access_mode != Mode::Disabled {
                reads = policy
                    .classified_reads(endpoint)
                    .cloned()
                    .unwrap_or_default();
            }
            if mcp.access_mode != Mode::Disabled {
                resources
                    .mcp_servers
                    .insert(endpoint.clone(), mcp.access_mode);
            }
        }
        Ok(Self {
            contract,
            binding_digest: digest(binding)?,
            reads,
        })
    }

    pub(super) fn from_task(task: &TaskRecord) -> Result<Self> {
        let value = task
            .deployment_admission
            .as_ref()
            .and_then(|snapshots| snapshots.get(TASK_KIND))
            .ok_or(Fault::NodeContractMismatch)?;
        serde_json::from_value(value.clone()).map_err(|_| Fault::NodeContractMismatch)
    }

    fn verify(&self, state: &AppState, binding: &Binding, controller: bool) -> Result<()> {
        let c = &self.contract;
        let boundary = &c.permission_boundary;
        let resources = &c.accessible_resources;
        let local = deployment::contract_for(state, Mode::Allow)
            .map_err(|_| Fault::NodeContractMismatch)?;
        let valid_host = matches!(
            (&c.deployment_mode, &c.host_kind),
            (DeploymentMode::Remote, HostKind::RemoteService)
                | (
                    DeploymentMode::Local,
                    HostKind::SharedService | HostKind::DesktopOwned
                )
        );
        let workspace_matches = if state.isolation.is_some() {
            resources.workspace_access == "account"
                && resources.workspace_roots == local.accessible_resources.workspace_roots
        } else {
            resources.workspace_access == "node_repository"
                && resources.workspace_roots == [PathBuf::from(&binding.repository)]
        };
        if !valid_host
            || !workspace_matches
            || self.binding_digest != digest(binding)?
            || c.execution_node != binding.node_id
            || boundary.account_id != accounts::DEFAULT_ACCOUNT_ID
            || boundary.scope != "owner"
            || boundary.access_level != Mode::Allow
            || (controller
                && (c.deployment_mode != local.deployment_mode
                    || c.host_kind != local.host_kind
                    || boundary.device != state.device))
            || resources.runtimes != BTreeMap::from([(PROTOCOL.into(), Mode::Allow)])
            || !resources.tool_providers.is_empty()
            || resources
                .mcp_servers
                .keys()
                .any(|id| Some(id) != binding.mcp_endpoint.as_ref())
            || resources
                .dcc_instances
                .keys()
                .any(|id| Some(id) != binding.dcc_instance_id.as_ref())
        {
            return Err(Fault::NodeContractMismatch);
        }
        Ok(())
    }

    pub(super) fn require(&self, binding: &Binding, action: &Action) -> Result<()> {
        let op = operation(binding, action, &self.reads);
        let resources = &self.contract.accessible_resources;
        require(self.contract.permission_boundary.access_level, op)?;
        if matches!(action, Action::McpTool { .. }) {
            let endpoint = binding.mcp_endpoint.as_ref().ok_or(Fault::McpUnavailable)?;
            require(
                resources
                    .mcp_servers
                    .get(endpoint)
                    .copied()
                    .unwrap_or(Mode::Disabled),
                op,
            )?;
            if let Some(id) = &binding.dcc_instance_id {
                require(
                    resources
                        .dcc_instances
                        .get(id)
                        .copied()
                        .unwrap_or(Mode::Disabled),
                    op,
                )?;
            }
        }
        Ok(())
    }
}

/// Check before allocating an idempotency record, and again at each dispatch.
pub(super) fn live(state: &AppState, binding: &Binding, action: &Action) -> Result<()> {
    let policy = current(state, binding)?;
    let (_, access) = node_access(
        &policy,
        &binding.node_id,
        &binding.instance_id,
        state.isolation.is_some(),
    );
    let op = if let Action::McpTool { name, .. } = action {
        let endpoint = binding.mcp_endpoint.as_ref().ok_or(Fault::McpUnavailable)?;
        let op = if let Some(id) = &binding.dcc_instance_id {
            let op = policy.operation("dcc", name);
            require(policy.dcc(Some(id)).access_mode, op)?;
            op
        } else {
            policy.operation(endpoint, name)
        };
        require(policy.mcp(endpoint).access_mode, op)?;
        op
    } else {
        operation(binding, action, &BTreeSet::new())
    };
    require(access.access_mode, op)
}

pub(super) fn check(state: &AppState, request: &Request, controller: bool) -> Result<()> {
    live(state, &request.binding, &request.operation)?;
    request
        .admission
        .verify(state, &request.binding, controller)?;
    if let Some(device) = &request.admission.contract.permission_boundary.device {
        let policy = state.policy().map_err(|_| Fault::ResourceDisabled)?;
        require(policy.device(device).access_mode, Operation::Read)?;
    }
    request
        .admission
        .require(&request.binding, &request.operation)
}
