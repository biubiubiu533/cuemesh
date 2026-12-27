use super::{valid_id, Fault, Result, MAX_REQUEST};
use crate::command_receipts::ExecutionNode;
use cuemesh_core::mesh::NodeTransportKind;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::io::Read;
use std::path::{Path, PathBuf};

/// Only this non-secret portion of operator configuration crosses the wire.
/// The same identity must be provisioned independently at both ends.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub node_id: String,
    pub instance_id: String,
    pub runtime_version: String,
    pub repository: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dcc_instance_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Target<'a> {
    Local,
    Ssh(&'a str),
    Sandbox,
}

impl Binding {
    pub fn target(&self) -> Result<Target<'_>> {
        match self.node_id.as_str() {
            "local" => Ok(Target::Local),
            v if v.strip_prefix("sandbox:").is_some_and(valid_id) => Ok(Target::Sandbox),
            v => v
                .strip_prefix("ssh:")
                .filter(|v| valid_id(v))
                .map(Target::Ssh)
                .ok_or(Fault::InvalidConfiguration),
        }
    }

    pub fn transport(&self) -> NodeTransportKind {
        match self.target() {
            Ok(Target::Local) => NodeTransportKind::Local,
            Ok(Target::Ssh(_)) => NodeTransportKind::Custom("ssh".into()),
            _ => NodeTransportKind::Custom("windows_sandbox".into()),
        }
    }

    pub fn execution_node(&self) -> ExecutionNode {
        let id = Some(self.node_id.clone());
        match self.target() {
            Ok(Target::Local) => ExecutionNode::local(),
            Ok(Target::Ssh(_)) => ExecutionNode::remote(id),
            _ => ExecutionNode::sandbox(id),
        }
    }

    pub fn verify(&self, actual: &Self) -> Result<()> {
        if self.instance_id != actual.instance_id {
            return Err(Fault::InstanceChanged);
        }
        if self.runtime_version != actual.runtime_version {
            return Err(Fault::RuntimeMismatch);
        }
        if self != actual {
            return Err(Fault::ExecutionNodeMismatch);
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        self.target()?;
        if !valid_id(&self.instance_id)
            || !valid_id(&self.runtime_version)
            || self.repository.trim().is_empty()
            || self.repository.len() > 4096
            || self.repository.chars().any(char::is_control)
            || self
                .mcp_endpoint
                .as_deref()
                .is_some_and(|url| !is_scoped_endpoint(url))
            || self
                .dcc_instance_id
                .as_deref()
                .is_some_and(|id| !valid_id(id) || self.mcp_endpoint.is_none())
        {
            return Err(Fault::InvalidConfiguration);
        }
        Ok(())
    }
}

// A single literal IPv4 loopback endpoint; no DNS, URL normalization tricks,
// embedded credentials, capability paths, query strings or fragments.
fn is_scoped_endpoint(raw: &str) -> bool {
    raw.strip_prefix("http://127.0.0.1:")
        .and_then(|tail| tail.strip_suffix("/mcp"))
        .and_then(|port| port.parse::<u16>().ok())
        .is_some_and(|port| port != 0 && raw == format!("http://127.0.0.1:{port}/mcp"))
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct McpGrant {
    pub token_env: String,
    pub tools: Vec<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Node {
    pub binding: Binding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh_config: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_seed: Option<PathBuf>,
    /// Worker-side grant. The controller never resolves a remote credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<McpGrant>,
}

impl Node {
    pub fn worker(path: &Path) -> Result<Self> {
        let node: Self = read(path)?;
        node.binding.validate()?;
        if node.ssh_config.is_some()
            || node.sandbox_seed.is_some()
            || (node.binding.target()? != Target::Sandbox
                && !Path::new(&node.binding.repository).is_absolute())
        {
            return Err(Fault::InvalidConfiguration);
        }
        node.validate_grant()?;
        Ok(node)
    }

    fn validate_grant(&self) -> Result<()> {
        if let Some(grant) = &self.mcp {
            if self.binding.mcp_endpoint.is_none()
                || !valid_id(&grant.token_env)
                || !cuemesh_manifest::is_valid_env_var_name(&grant.token_env)
                || crate::agent_env::withheld(&grant.token_env)
                || grant.tools.is_empty()
                || grant.tools.iter().any(|v| !valid_id(v))
            {
                return Err(Fault::InvalidConfiguration);
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registry {
    nodes: Vec<Node>,
}

pub(super) fn registry(path: &Path) -> Result<Vec<Node>> {
    let Registry { nodes } = read(path)?;
    let mut seen = std::collections::HashSet::new();
    for node in &nodes {
        node.binding.validate()?;
        let target = node.binding.target()?;
        if !seen.insert(node.binding.node_id.to_ascii_lowercase())
            || node
                .ssh_config
                .as_deref()
                .is_some_and(|p| !p.is_absolute() || !matches!(target, Target::Ssh(_)))
            || node.sandbox_seed.is_some() != (target == Target::Sandbox)
            || node
                .sandbox_seed
                .as_deref()
                .is_some_and(|p| !p.is_absolute())
            || (node.mcp.is_some() && target != Target::Local)
            || (target == Target::Local && !Path::new(&node.binding.repository).is_absolute())
        {
            return Err(Fault::InvalidConfiguration);
        }
        node.validate_grant()?;
    }
    Ok(nodes)
}

fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let mut input = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| f.take(MAX_REQUEST as u64 + 1).read_to_end(&mut input))
        .map_err(|_| Fault::InvalidConfiguration)?;
    if input.len() > MAX_REQUEST {
        return Err(Fault::InvalidConfiguration);
    }
    serde_json::from_slice(&input).map_err(|_| Fault::InvalidConfiguration)
}
