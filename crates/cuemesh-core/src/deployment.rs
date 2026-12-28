//! Protocol-neutral, secret-free authority delivered to a run's adapters.
//! The service constructs it from authenticated state. None of these fields
//! are accepted in a create-run request.
use crate::AdapterError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessMode {
    #[default]
    Allow,
    ReadOnly,
    Disabled,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Read,
    Change,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentMode {
    Local,
    Remote,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostKind {
    DesktopOwned,
    SharedService,
    RemoteService,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentContract {
    pub deployment_mode: DeploymentMode,
    pub host_kind: HostKind,
    pub execution_node: String,
    pub permission_boundary: PermissionBoundary,
    pub accessible_resources: AccessibleResources,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionBoundary {
    pub account_id: String,
    pub scope: String,
    pub access_level: AccessMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessibleResources {
    pub workspace_access: String,
    pub workspace_roots: Vec<PathBuf>,
    pub dcc_instances: BTreeMap<String, AccessMode>,
    pub mcp_servers: BTreeMap<String, AccessMode>,
    /// Exact non-MCP provider grants. Keys are opaque per-profile IDs.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tool_providers: BTreeMap<String, AccessMode>,
    pub runtimes: BTreeMap<String, AccessMode>,
}

#[derive(Debug, thiserror::Error)]
#[error("deployment contract: {0}")]
pub struct Denied(String);

impl From<Denied> for AdapterError {
    fn from(err: Denied) -> Self {
        Self::AuthorizationRequired(err.to_string())
    }
}

impl DeploymentContract {
    pub fn read_only(&self) -> bool {
        self.permission_boundary.access_level == AccessMode::ReadOnly
    }

    pub fn require_runtime(&self, id: &str) -> Result<(), Denied> {
        self.require(
            &self.accessible_resources.runtimes,
            id,
            Operation::Read,
            "runtime",
        )
    }

    pub fn require_mcp(&self, id: &str, op: Operation) -> Result<(), Denied> {
        self.require(&self.accessible_resources.mcp_servers, id, op, "MCP server")
    }

    pub fn require_tool_provider(&self, id: &str, op: Operation) -> Result<(), Denied> {
        self.require(
            &self.accessible_resources.tool_providers,
            id,
            op,
            "tool provider",
        )
    }

    pub fn require_dcc(&self, id: &str, op: Operation) -> Result<(), Denied> {
        self.require(
            &self.accessible_resources.dcc_instances,
            id,
            op,
            "DCC instance",
        )
    }

    fn require(
        &self,
        grants: &BTreeMap<String, AccessMode>,
        id: &str,
        op: Operation,
        kind: &str,
    ) -> Result<(), Denied> {
        let mode = grants
            .get(id)
            .copied()
            .unwrap_or(AccessMode::Disabled)
            .max(self.permission_boundary.access_level);
        match (mode, op) {
            (AccessMode::Allow, _) | (AccessMode::ReadOnly, Operation::Read) => Ok(()),
            (AccessMode::ReadOnly, Operation::Change) => {
                Err(Denied(format!("{kind} {id} is read_only")))
            }
            (AccessMode::Disabled, _) => Err(Denied(format!("{kind} {id} was not admitted"))),
        }
    }
}
