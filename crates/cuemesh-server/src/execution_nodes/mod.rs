//! Explicitly authorized Mesh execution. A node request never enters the prompt
//! scheduler or a relay tool dispatcher. The controller owns the task stream;
//! the selected worker owns Git, the process tree and the operation journal.

mod access;
mod config;
mod controller;
mod mcp;
mod operations;
mod process;
mod sandbox;
mod task;
mod transport;
mod worker;

#[cfg(test)]
mod tests;

pub(crate) use access::node_access;
pub(crate) use controller::{dispatch, extend_roster, http_status, reject_indirect};
pub use worker::serve_one;

use crate::command_receipts::CommandReceipt;
use config::Binding;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub(crate) const PROTOCOL: &str = "cuemesh.node.v1";
const VERSION: &str = env!("CARGO_PKG_VERSION");
pub(crate) const TASK_KIND: &str = "node_execution";
const MAX_REQUEST: usize = 64 * 1024;
const MAX_RESPONSE: usize = 512 * 1024;
const MAX_TEXT: usize = 32 * 1024;

type Result<T> = std::result::Result<T, Fault>;

/// Only closed, safe-to-display diagnostics cross a trust boundary. In
/// particular OpenSSH stderr, configuration, argv and MCP headers never do.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, thiserror::Error)]
#[serde(rename_all = "snake_case")]
enum Fault {
    #[error("Direct owner authorization is required for execution nodes")]
    Denied,
    #[error("Execution resource is disabled or the connecting device has been revoked")]
    ResourceDisabled,
    #[error("Execution resource is read_only for this operation")]
    ResourceReadOnly,
    #[error("Execution node lacks a matching account workspace and runtime home")]
    IsolationRequired,
    #[error("Select a configured execution node by its exact ID")]
    NodeNotFound,
    #[error("Invalid execution node registry or worker configuration")]
    InvalidConfiguration,
    #[error("Invalid execution operation or missing run, attempt or idempotency key")]
    InvalidRequest,
    #[error("Execution node or configured service binding changed")]
    ExecutionNodeMismatch,
    #[error("The selected runtime protocol or version is unavailable")]
    RuntimeMismatch,
    #[error("The selected node instance changed")]
    InstanceChanged,
    #[error("SSH host identity is unknown or has changed")]
    HostIdentityMismatch,
    #[error("The selected execution node is unavailable")]
    ExecutionNodeUnavailable,
    #[error("Worker returned an invalid or mismatched receipt")]
    NodeContractMismatch,
    #[error("This node has no verified interactive desktop. No UI input was sent")]
    DesktopUnavailable,
    #[error("The requested capability is unavailable on this node")]
    UnsupportedCapability,
    #[error("The operation exceeded its deadline. Check the same run before continuing")]
    TransportTimeout,
    #[error("The task-owned Git checkout is unavailable or no longer matches its binding")]
    WorkspaceUnavailable,
    #[error("Only bounded UTF-8 files within the task checkout can be read")]
    FileUnavailable,
    #[error("The selected node has no authenticated, authorized loopback MCP route for that tool")]
    McpUnavailable,
    #[error("The MCP operation did not return a confirmed outcome. Do not replay it")]
    McpUnconfirmed,
    #[error("This run or attempt does not match the original task")]
    AttemptMismatch,
    #[error("This run is no longer accepting actions")]
    RunStopped,
    #[error("This run is busy. Check its status before continuing")]
    RunBusy,
    #[error("An earlier operation has no confirmed outcome. Reconcile on the worker")]
    ReconciliationRequired,
    #[error("An idempotency key cannot be reused for a different operation")]
    IdempotencyConflict,
    #[error("The node journal could not be read or updated")]
    JournalUnavailable,
    #[error("Sandbox shutdown requires verified checkout reclamation")]
    TeardownDeferred,
}

impl Fault {
    fn code(self) -> String {
        serde_json::to_value(self)
            .expect("unit enum")
            .as_str()
            .expect("fault name")
            .into()
    }
}

impl From<cuemesh_persist::PersistError> for Fault {
    fn from(_: cuemesh_persist::PersistError) -> Self {
        Self::JournalUnavailable
    }
}

fn valid_id(value: &str) -> bool {
    (1..=96).contains(&value.len())
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
}

/// Windows directory junctions can redirect a path without reporting the
/// symlink file type. Reject reparse points at filesystem trust boundaries.
fn redirected(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return true;
        }
    }
    metadata.is_symlink()
}

fn digest(data: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(data).map_err(|_| Fault::InvalidRequest)?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Prepare,
    Status,
    Command {
        argv: Vec<String>,
        #[serde(default = "default_timeout")]
        timeout_ms: u64,
    },
    ReadFile {
        path: String,
    },
    McpTool {
        name: String,
        arguments: Value,
    },
    Cua,
    Finish,
    Reclaim,
    Teardown,
}

fn default_timeout() -> u64 {
    30_000
}

impl Action {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Command { argv, timeout_ms }
                if argv.first().is_none_or(|v| v.trim().is_empty())
                    || argv.len() > 256
                    || argv.iter().any(|v| v.contains('\0'))
                    || !(1..=120_000).contains(timeout_ms) =>
            {
                Err(Fault::InvalidRequest)
            }
            Self::McpTool { name, arguments } if !valid_id(name) || !arguments.is_object() => {
                Err(Fault::InvalidRequest)
            }
            Self::McpTool { name, arguments } => mcp::validate_route(name, arguments),
            Self::Cua => Err(Fault::DesktopUnavailable),
            _ => Ok(()),
        }
    }

    fn side_effect(&self) -> bool {
        matches!(self, Self::Command { .. } | Self::McpTool { .. })
    }
}

/// The host never interprets a guest filesystem path as a native path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Workspace {
    cwd: String,
    base_commit: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    protocol: String,
    nonce: String,
    binding: Binding,
    admission: access::Admission,
    run_id: String,
    attempt: i64,
    workspace: Option<Workspace>,
    operation_id: Option<String>,
    operation: Action,
}

impl Request {
    fn validate(&self) -> Result<()> {
        if self.protocol != PROTOCOL || self.binding.runtime_version != VERSION {
            return Err(Fault::RuntimeMismatch);
        }
        if self.attempt != 1 || !valid_run(&self.run_id) {
            return Err(Fault::AttemptMismatch);
        }
        if !valid_id(&self.nonce)
            || self.operation.side_effect() != self.operation_id.is_some()
            || self.operation_id.as_deref().is_some_and(|s| !valid_id(s))
            || serde_json::to_vec(self)
                .map_err(|_| Fault::InvalidRequest)?
                .len()
                > MAX_REQUEST
        {
            return Err(Fault::InvalidRequest);
        }
        self.operation.validate()
    }
}

fn valid_run(id: &str) -> bool {
    id.strip_prefix("node_")
        .is_some_and(|s| s.len() == 32 && s.bytes().all(|c| c.is_ascii_hexdigit()))
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Response {
    protocol: String,
    nonce: String,
    binding: Binding,
    admission_digest: String,
    run_id: String,
    attempt: i64,
    outcome: Result<Snapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    workspace: Workspace,
    status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    receipt: Option<CommandReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<String>,
    #[serde(default)]
    replayed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reclamation: Option<Reclamation>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Reclamation {
    Removed,
    Deferred(String),
}
