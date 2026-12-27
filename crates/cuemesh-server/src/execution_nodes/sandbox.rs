//! Windows Sandbox lifecycle. Only an operator-prepared offline seed and this
//! guest's private mailbox are mapped. The host checkout and credentials are
//! never mounted. No WSB connect command or host desktop input is used.
use super::{
    config::{Node, Target},
    process, transport, worker, Action, Fault, Reclamation, Request, Result, Snapshot, MAX_REQUEST,
    MAX_RESPONSE,
};
use crate::{AppState, TaskRecord};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

#[cfg(test)]
#[path = "tests/sandbox.rs"]
mod tests;

pub(super) const SEED: &str = r"C:\CueMeshSeed";
const INBOX: &str = r"C:\CueMeshInbox";
const OUTBOX: &str = r"C:\CueMeshOutbox";
const REPOSITORY: &str = r"C:\CueMeshRepo";
const CONFIG: &str = "<Configuration><Networking>Disable</Networking><ClipboardRedirection>Disable</ClipboardRedirection><AudioInput>Disable</AudioInput><VideoInput>Disable</VideoInput><PrinterRedirection>Disable</PrinterRedirection></Configuration>";

#[derive(Serialize, Deserialize)]
struct Lease {
    id: Uuid,
    phase: Phase,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Starting,
    Ready,
    Stopped,
}

fn lease_key(run_id: &str) -> String {
    format!("node-guest:{run_id}")
}

trait SandboxCli: Sync {
    fn run(&self, args: &[&str]) -> impl std::future::Future<Output = Result<()>> + Send;
}

struct Native;

impl SandboxCli for Native {
    async fn run(&self, args: &[&str]) -> Result<()> {
        if !cfg!(windows) {
            return Err(Fault::UnsupportedCapability);
        }
        let output = process::run(
            process::clean_command("wsb.exe").args(args).arg("--raw"),
            &[],
            Duration::from_secs(90),
            MAX_REQUEST,
        )
        .await
        .map_err(transport::io_fault)?;
        if !output.status.success() {
            return Err(Fault::ExecutionNodeUnavailable);
        }
        Ok(())
    }
}

async fn start(cli: &impl SandboxCli, id: &str, root: &Path, seed: &Path) -> Result<()> {
    let inbox = root.join("inbox");
    let outbox = root.join("outbox");
    std::fs::create_dir_all(&inbox)
        .and_then(|_| std::fs::create_dir_all(&outbox))
        .map_err(|_| Fault::JournalUnavailable)?;
    cli.run(&["start", "--id", id, "--config", CONFIG]).await?;
    for (host, target, writable) in [
        (seed, SEED, false),
        (inbox.as_path(), INBOX, false),
        (outbox.as_path(), OUTBOX, true),
    ] {
        let mut args = vec![
            "share",
            "--id",
            id,
            "--host-path",
            host.to_str().ok_or(Fault::InvalidConfiguration)?,
            "--sandbox-path",
            target,
        ];
        if writable {
            args.push("--allow-write");
        }
        if let Err(error) = cli.run(&args).await {
            // The guest has never received a task or checkout.
            let _ = cli.run(&["stop", "--id", id]).await;
            return Err(error);
        }
    }
    Ok(())
}

pub(super) async fn exchange(
    state: &AppState,
    root: &Path,
    node: &Node,
    request: &Request,
) -> Result<Vec<u8>> {
    if !cfg!(windows) {
        return Err(Fault::UnsupportedCapability);
    }
    exchange_with(&Native, state, root, node, request).await
}

async fn exchange_with(
    cli: &impl SandboxCli,
    state: &AppState,
    root: &Path,
    node: &Node,
    request: &Request,
) -> Result<Vec<u8>> {
    let seed = node
        .sandbox_seed
        .as_deref()
        .ok_or(Fault::InvalidConfiguration)?;
    let key = lease_key(&request.run_id);
    let (revision, raw) = state.store.settings(&key).await?;
    let lease = if revision == 0 {
        if !matches!(request.operation, Action::Prepare) || request.workspace.is_some() {
            return Err(Fault::InstanceChanged);
        }
        // A Portable Git distribution contains many entries. Keep the
        // read-only share inspection off the service's async request lanes.
        let inspection = node.clone();
        let directory = seed.to_owned();
        tokio::task::spawn_blocking(move || check_seed(&inspection, &directory))
            .await
            .map_err(|_| Fault::InvalidConfiguration)??;
        let mut lease = Lease {
            id: Uuid::new_v4(),
            phase: Phase::Starting,
        };
        // Persist the exact guest identity before crossing the launch boundary.
        // An ambiguous launch can never silently create a replacement guest.
        let (revision, _) = state.store.replace_settings(&key, 0, json!(lease)).await?;
        let id = lease.id.to_string();
        state
            .store
            .patch_task_context(&request.run_id, "sandbox_guest_id", &json!(lease.id))
            .await?;
        start(cli, &id, &root.join("guests").join(&id), seed).await?;
        lease.phase = Phase::Ready;
        state
            .store
            .replace_settings(&key, revision, json!(lease))
            .await?;
        lease
    } else {
        serde_json::from_value(raw).map_err(|_| Fault::JournalUnavailable)?
    };
    match lease.phase {
        Phase::Stopped => return Err(Fault::RunStopped),
        Phase::Starting => return Err(Fault::ReconciliationRequired),
        Phase::Ready => {}
    }
    let task = state
        .store
        .get_task(&request.run_id)
        .await?
        .ok_or(Fault::AttemptMismatch)?;
    if task.attempts != request.attempt
        || task
            .context
            .as_ref()
            .and_then(|ctx| ctx.get("sandbox_guest_id"))
            != Some(&json!(lease.id))
    {
        return Err(Fault::InstanceChanged);
    }
    let id = lease.id.to_string();
    let folder = root.join("guests").join(&id);
    let input = folder.join("inbox").join(&request.nonce);
    let output = folder.join("outbox").join(&request.nonce);
    let bytes = serde_json::to_vec(request).map_err(|_| Fault::InvalidRequest)?;
    write_new(&input, &bytes).await?;
    let _input = RemoveFile(input);
    let _output = RemoveFile(output.clone());
    // The generated nonce is the only variable in this command. All command
    // arguments and paths from the user are inside the read-only request.
    let command = format!(
        r"C:\Windows\System32\cmd.exe /d /c set PATH={SEED}\git\cmd;%PATH%&& {SEED}\cuemesh.exe node-worker --sandbox-request {}",
        request.nonce
    );
    cli.run(&[
        "exec",
        "--id",
        &id,
        "--run-as",
        "ExistingLogin",
        "--command",
        &command,
    ])
    .await?;
    let read = async {
        loop {
            match tokio::fs::symlink_metadata(&output).await {
                Ok(_) => return read_regular(&output, MAX_RESPONSE).await,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(_) => return Err(Fault::NodeContractMismatch),
            }
        }
    };
    tokio::time::timeout(transport::deadline(request), read)
        .await
        .map_err(|_| Fault::TransportTimeout)?
}

fn check_seed(node: &Node, seed: &Path) -> Result<()> {
    if node.binding.repository != REPOSITORY
        || !seed
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && !super::redirected(&m))
        || !seed.join("cuemesh.exe").is_file()
        || !seed.join("repository.bundle").is_file()
        || !seed.join("git/cmd/git.exe").is_file()
    {
        return Err(Fault::InvalidConfiguration);
    }
    for entry in std::fs::read_dir(seed).map_err(|_| Fault::InvalidConfiguration)? {
        let entry = entry.map_err(|_| Fault::InvalidConfiguration)?;
        if !matches!(
            entry.file_name().to_str(),
            Some("cuemesh.exe" | "repository.bundle" | "git" | "execution-worker.json")
        ) || !entry
            .path()
            .symlink_metadata()
            .is_ok_and(|m| !super::redirected(&m))
        {
            return Err(Fault::InvalidConfiguration);
        }
    }
    // A junction buried inside Portable Git would expose another host
    // directory through an otherwise read-only share.
    let mut directories = vec![seed.join("git")];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).map_err(|_| Fault::InvalidConfiguration)? {
            let entry = entry.map_err(|_| Fault::InvalidConfiguration)?;
            let meta = entry
                .path()
                .symlink_metadata()
                .map_err(|_| Fault::InvalidConfiguration)?;
            if super::redirected(&meta) {
                return Err(Fault::InvalidConfiguration);
            }
            if meta.is_dir() {
                directories.push(entry.path());
            }
        }
    }
    node.binding
        .verify(&Node::worker(&seed.join("execution-worker.json"))?.binding)
}

pub(super) async fn teardown(
    state: &AppState,
    task: &TaskRecord,
    request: &Request,
) -> Result<Snapshot> {
    teardown_with(&Native, state, task, request).await
}

async fn teardown_with(
    cli: &impl SandboxCli,
    state: &AppState,
    task: &TaskRecord,
    request: &Request,
) -> Result<Snapshot> {
    if request.binding.target()? != Target::Sandbox {
        return Err(Fault::UnsupportedCapability);
    }
    let outcome = task
        .context
        .as_ref()
        .and_then(|v| v.pointer("/worktree_reclamation/outcome"));
    if task.status != "completed" || outcome.and_then(|v| v.as_str()) != Some("removed") {
        return Err(Fault::TeardownDeferred);
    }
    let key = lease_key(&task.id);
    let (revision, raw) = state.store.settings(&key).await?;
    let mut lease: Lease = serde_json::from_value(raw).map_err(|_| Fault::JournalUnavailable)?;
    let replayed = lease.phase == Phase::Stopped;
    if lease.phase == Phase::Starting
        || task
            .context
            .as_ref()
            .and_then(|ctx| ctx.get("sandbox_guest_id"))
            != Some(&json!(lease.id))
    {
        return Err(Fault::InstanceChanged);
    }
    let workspace = request
        .workspace
        .clone()
        .ok_or(Fault::WorkspaceUnavailable)?;
    if !replayed {
        cli.run(&["stop", "--id", &lease.id.to_string()]).await?;
        lease.phase = Phase::Stopped;
        state
            .store
            .replace_settings(&key, revision, json!(lease))
            .await?;
        state.store.append_event(&crate::event(
            task.session_id.as_deref().ok_or(Fault::AttemptMismatch)?, "task.node.stopped",
            json!({"run_id":task.id,"attempt":task.attempts,"execution_node":request.binding.node_id,"guest_id":lease.id}),
        )).await?;
    }
    Ok(Snapshot {
        status: "stopped".into(),
        workspace,
        receipt: None,
        result: None,
        pending: None,
        replayed,
        reclamation: Some(Reclamation::Removed),
    })
}

// This runs inside the guest, before the first worktree. The seed is an
// intentionally exported local bundle, never a remote clone or host path.
pub(super) async fn prepare_checkout(checkout: &Path) -> Result<()> {
    if !cfg!(windows) || checkout != Path::new(REPOSITORY) {
        return Err(Fault::InvalidConfiguration);
    }
    if !checkout.exists() {
        let output = process::run(
            process::clean_command(r"C:\CueMeshSeed\git\cmd\git.exe").args([
                "clone",
                "--quiet",
                "--",
                r"C:\CueMeshSeed\repository.bundle",
                REPOSITORY,
            ]),
            &[],
            Duration::from_secs(60),
            MAX_REQUEST,
        )
        .await
        .map_err(transport::io_fault)?;
        if !output.status.success() {
            return Err(Fault::WorkspaceUnavailable);
        }
    }
    Ok(())
}

pub(super) async fn guest(nonce: &str) -> std::io::Result<()> {
    if !cfg!(windows) || nonce.len() != 32 || !nonce.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(std::io::Error::other(Fault::InvalidRequest));
    }
    let input = read_regular(&Path::new(INBOX).join(nonce), MAX_REQUEST)
        .await
        .map_err(std::io::Error::other)?;
    let bytes = worker::handle_bytes(Path::new(r"C:\CueMeshRuntime"), &input, Some(nonce))
        .await
        .map_err(std::io::Error::other)?;
    let temp = Path::new(OUTBOX).join(format!("{nonce}.tmp"));
    write_new(&temp, &bytes)
        .await
        .map_err(std::io::Error::other)?;
    tokio::fs::rename(temp, Path::new(OUTBOX).join(nonce)).await
}

async fn read_regular(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let invalid = Fault::NodeContractMismatch;
    let meta = tokio::fs::symlink_metadata(path)
        .await
        .map_err(|_| invalid)?;
    if !meta.is_file() || super::redirected(&meta) || meta.len() > limit as u64 {
        return Err(invalid);
    }
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await
        .map_err(|_| invalid)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| invalid)?;
    if bytes.len() > limit {
        return Err(invalid);
    }
    Ok(bytes)
}

async fn write_new(path: &Path, input: &[u8]) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut file = tokio::fs::File::create_new(path)
        .await
        .map_err(|_| Fault::JournalUnavailable)?;
    file.write_all(input)
        .await
        .map_err(|_| Fault::JournalUnavailable)?;
    file.flush().await.map_err(|_| Fault::JournalUnavailable)
}

struct RemoveFile(PathBuf);
impl Drop for RemoveFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
