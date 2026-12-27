use super::{
    config::{Node, Target},
    process, sandbox, worker, Action, Fault, Request, Response, Result, Snapshot, MAX_RESPONSE,
    PROTOCOL,
};
use crate::AppState;
use std::path::Path;
use std::time::Duration;
use tokio::process::Command;

pub(super) async fn exchange(
    state: &AppState,
    root: &Path,
    node: &Node,
    request: &Request,
) -> Result<Snapshot> {
    request.validate()?;
    node.binding.verify(&request.binding)?;
    super::access::check(state, request, true)?;
    let bytes = match node.binding.target()? {
        Target::Local => {
            // Git and the SQLite migration both perform blocking filesystem
            // operations. Keep the service's async request lanes responsive.
            let node = node.clone();
            let home = root.join("workers");
            let local = request.clone();
            let controller = state.clone();
            let snapshot = tokio::task::spawn_blocking(move || {
                tokio::runtime::Handle::current().block_on(worker::handle_with(
                    &node,
                    &home,
                    &local,
                    Some(&controller),
                ))
            })
            .await
            .map_err(|_| Fault::ExecutionNodeUnavailable)??;
            validate_snapshot(request, &snapshot)?;
            return Ok(snapshot);
        }
        Target::Ssh(alias) => ssh(node, alias, request).await?,
        Target::Sandbox => sandbox::exchange(state, root, node, request).await?,
    };
    let response: Response =
        serde_json::from_slice(&bytes).map_err(|_| Fault::NodeContractMismatch)?;
    if response.protocol != PROTOCOL
        || response.nonce != request.nonce
        || response.admission_digest != super::digest(&request.admission)?
        || response.run_id != request.run_id
        || response.attempt != request.attempt
    {
        return Err(Fault::NodeContractMismatch);
    }
    node.binding.verify(&response.binding)?;
    let snapshot = response.outcome?;
    validate_snapshot(request, &snapshot)?;
    Ok(snapshot)
}

pub(super) fn validate_snapshot(request: &Request, snapshot: &Snapshot) -> Result<()> {
    let workspace = &snapshot.workspace;
    if request.workspace.as_ref().is_some_and(|w| w != workspace)
        || workspace.cwd.is_empty()
        || workspace.cwd == request.binding.repository
        || workspace.cwd.len() > 4096
        || workspace.cwd.chars().any(char::is_control)
        || !matches!(workspace.base_commit.len(), 40 | 64)
        || !workspace.base_commit.bytes().all(|b| b.is_ascii_hexdigit())
        || !matches!(snapshot.status.as_str(), "waiting" | "completed")
        || (snapshot.reclamation.is_some() && snapshot.status != "completed")
        || (matches!(request.operation, Action::Finish | Action::Reclaim)
            && (snapshot.status != "completed" || snapshot.reclamation.is_none()))
        || (request.operation.side_effect() && snapshot.status != "waiting")
        || (matches!(request.operation, Action::Command { .. }) && snapshot.receipt.is_none())
        || (matches!(request.operation, Action::ReadFile { .. })
            && snapshot
                .result
                .as_ref()
                .and_then(|v| v.get("text"))
                .and_then(serde_json::Value::as_str)
                .is_none())
        || (matches!(request.operation, Action::McpTool { .. }) && snapshot.result.is_none())
        || (snapshot.pending.is_some()
            && !matches!(request.operation, Action::Prepare | Action::Status))
    {
        return Err(Fault::NodeContractMismatch);
    }
    if let Some(receipt) = &snapshot.receipt {
        use crate::command_receipts::CommandState;
        if !matches!(
            request.operation,
            Action::Command { .. } | Action::Prepare | Action::Status
        ) || !matches!(
            receipt.state,
            CommandState::Exited | CommandState::LaunchFailed | CommandState::TimedOut
        ) || (receipt.state == CommandState::Exited
            && receipt.exit_code.is_none()
            && receipt.signal.is_none())
            || receipt.schema != crate::command_receipts::RECEIPT_SCHEMA
            || receipt.attempt != request.attempt
            || receipt.run_id != request.run_id
            || receipt.execution_node != request.binding.execution_node()
            || receipt.runtime != PROTOCOL
            || receipt.scope != "command"
            || receipt.log_artifact.is_some()
            || !super::valid_id(&receipt.command_id)
            || request
                .operation_id
                .as_ref()
                .is_some_and(|id| id != &receipt.command_id)
        {
            return Err(Fault::NodeContractMismatch);
        }
    }
    Ok(())
}

/// OpenSSH resolves the *operator's* alias, HostName, User, Port, IdentityFile,
/// ProxyJump, etc. Never import SSH configuration or credentials into a run.
/// -S none prevents a previously established master bypassing these options.
pub(super) fn ssh_command(node: &Node, alias: &str) -> Command {
    let mut command = process::clean_command("ssh");
    if let Some(socket) = std::env::var_os("SSH_AUTH_SOCK") {
        command.env("SSH_AUTH_SOCK", socket);
    }
    if let Some(config) = &node.ssh_config {
        command.arg("-F").arg(config);
    }
    command.args(["-T", "-a", "-x", "-S", "none"]);
    for option in [
        "BatchMode=yes",
        "StrictHostKeyChecking=yes",
        "UpdateHostKeys=no",
        "ForwardAgent=no",
        "ForwardX11=no",
        "ClearAllForwardings=yes",
        "ControlMaster=no",
        "PermitLocalCommand=no",
        "ConnectTimeout=10",
        "ConnectionAttempts=1",
        "ServerAliveInterval=10",
        "ServerAliveCountMax=3",
    ] {
        command.arg("-o").arg(option);
    }
    command.args(["--", alias, "cuemesh", "node-worker"]);
    command
}

async fn ssh(node: &Node, alias: &str, request: &Request) -> Result<Vec<u8>> {
    let mut command = ssh_command(node, alias);
    // No user-supplied command, path or token appears in SSH's command string.
    let bytes = serde_json::to_vec(request).map_err(|_| Fault::InvalidRequest)?;
    let output = process::run(&mut command, &bytes, deadline(request), MAX_RESPONSE)
        .await
        .map_err(io_fault)?;
    if !output.status.success() {
        let diagnostic = String::from_utf8_lossy(&output.stderr).to_ascii_lowercase();
        if diagnostic.contains("host key verification failed")
            || diagnostic.contains("remote host identification has changed")
            || diagnostic.contains("host key for") && diagnostic.contains("strict checking")
        {
            return Err(Fault::HostIdentityMismatch);
        }
        return Err(Fault::ExecutionNodeUnavailable);
    }
    if output.truncated {
        return Err(Fault::NodeContractMismatch);
    }
    Ok(output.stdout)
}

pub(super) fn io_fault(error: std::io::Error) -> Fault {
    match error.kind() {
        std::io::ErrorKind::TimedOut => Fault::TransportTimeout,
        _ => Fault::ExecutionNodeUnavailable,
    }
}

pub(super) fn deadline(request: &Request) -> Duration {
    let budget = match &request.operation {
        Action::Command { timeout_ms, .. } => Duration::from_millis(*timeout_ms),
        // Git checkout and verified removal may touch every file. Keep
        // this separate from the command's own execution deadline.
        Action::Prepare | Action::Finish | Action::Reclaim => Duration::from_secs(240),
        _ => Duration::from_secs(60),
    };
    budget + Duration::from_secs(30)
}
