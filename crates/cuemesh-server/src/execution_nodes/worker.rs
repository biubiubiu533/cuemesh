//! One bounded request per process. The runtime is preinstalled by the
//! operator, never downloaded or copied by a dispatch.
use super::{
    config::{Node, Target},
    digest, mcp, operations, sandbox, task, Action, Fault, Reclamation, Request, Response, Result,
    Snapshot, Workspace, MAX_REQUEST, MAX_RESPONSE, PROTOCOL,
};
use crate::{task_workspace, worktree_reclaim, AppState, TaskRecord};
use cuemesh_core::Directory;
use cuemesh_lifecycle::InstanceLock;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Serve exactly one authenticated SSH subsystem request on stdin/stdout, or
/// one private Windows Sandbox mailbox request. No listener or prompt runtime.
pub async fn serve_one(home: &Path, sandbox_request: Option<&str>) -> std::io::Result<()> {
    if let Some(nonce) = sandbox_request {
        return sandbox::guest(nonce).await;
    }
    let mut bytes = Vec::new();
    tokio::io::stdin()
        .take(MAX_REQUEST as u64 + 1)
        .read_to_end(&mut bytes)
        .await?;
    let output = handle_bytes(home, &bytes, None)
        .await
        .map_err(std::io::Error::other)?;
    let mut stdout = tokio::io::stdout();
    stdout.write_all(&output).await?;
    stdout.flush().await
}

pub(super) async fn handle_bytes(
    home: &Path,
    bytes: &[u8],
    guest_nonce: Option<&str>,
) -> Result<Vec<u8>> {
    if bytes.len() > MAX_REQUEST {
        return Err(Fault::InvalidRequest);
    }
    let request: Request = serde_json::from_slice(bytes).map_err(|_| Fault::InvalidRequest)?;
    let config_root = if guest_nonce.is_some() {
        Path::new(sandbox::SEED)
    } else {
        home
    };
    let node = Node::worker(&config_root.join("execution-worker.json"))?;
    let allowed = match (node.binding.target()?, guest_nonce) {
        (Target::Ssh(_), None) => true,
        (Target::Sandbox, Some(nonce)) => nonce == request.nonce,
        _ => false,
    };
    if !allowed {
        return Err(Fault::ExecutionNodeMismatch);
    }
    let outcome = handle(&node, &home.join("execution-workers"), &request).await;
    let response = Response {
        admission_digest: super::digest(&request.admission)?,
        protocol: PROTOCOL.into(),
        nonce: request.nonce,
        binding: node.binding,
        run_id: request.run_id,
        attempt: request.attempt,
        outcome,
    };
    let encoded = serde_json::to_vec(&response).map_err(|_| Fault::NodeContractMismatch)?;
    if encoded.len() > MAX_RESPONSE {
        return Err(Fault::NodeContractMismatch);
    }
    Ok(encoded)
}

async fn worker_state(root: &Path) -> Result<AppState> {
    let store = Arc::new(SqliteStore::open(&root.join("tasks.db"))?);
    // Each SSH request launches a fresh process. Run the full CueMesh
    // migrations once per installed version, not for every file read.
    const SCHEMA: &str = "execution-worker-schema";
    if !matches!(store.settings(SCHEMA).await, Ok((_, ref v)) if v["version"] == super::VERSION) {
        store.migrate().await?;
        let (revision, _) = store.settings(SCHEMA).await?;
        store
            .replace_settings(SCHEMA, revision, json!({"version":super::VERSION}))
            .await?;
    }
    let directory = Directory::new(ManifestSet {
        files: vec![],
        team: Default::default(),
    });
    Ok(
        AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .map_err(|_| Fault::JournalUnavailable)?
            .with_personal_directory(root.join("personal"))
            .with_artifact_directory(root.join("artifacts"))
            .with_accounts_directory(root.join("accounts")),
    )
}

/// The worker is the final fence, even if independent controllers concurrently
/// select the same task or a client disconnects after transmitting a request.
pub(super) async fn handle(node: &Node, root: &Path, request: &Request) -> Result<Snapshot> {
    handle_with(node, root, request, None).await
}

pub(super) async fn handle_with(
    node: &Node,
    root: &Path,
    request: &Request,
    controller: Option<&AppState>,
) -> Result<Snapshot> {
    request.validate()?;
    node.binding.verify(&request.binding)?;
    let checkout = Path::new(&node.binding.repository);
    let root = root.join(&node.binding.instance_id);
    if !root.is_absolute()
        || !checkout.is_absolute()
        || root.starts_with(checkout)
        || [
            "GIT_DIR",
            "GIT_WORK_TREE",
            "GIT_COMMON_DIR",
            "GIT_INDEX_FILE",
        ]
        .iter()
        .any(|key| std::env::var_os(key).is_some())
    {
        return Err(Fault::InvalidConfiguration);
    }
    let lock_path = root.join("locks").join(&request.run_id);
    let _guard = tokio::task::spawn_blocking(move || InstanceLock::acquire(&lock_path))
        .await
        .map_err(|_| Fault::JournalUnavailable)?
        .map_err(|e| match e {
            cuemesh_lifecycle::LockError::Held => Fault::RunBusy,
            _ => Fault::JournalUnavailable,
        })?;
    let mut state = worker_state(&root).await?;
    if let Some(controller) = controller {
        state.resource_policy = controller.resource_policy.clone();
        state.isolation = controller.isolation.clone();
        state.device = controller.device.clone();
    }
    super::access::check(&state, request, false)?;
    let mut run = WorkerRun::open(state, node, request).await?;
    run.apply(node, request).await
}

/// One invocation under the worker's exclusive run lock. The task pins the
/// execution identity and the journal records operations within that attempt.
struct WorkerRun {
    state: AppState,
    task: TaskRecord,
    key: String,
    revision: i64,
    journal: Journal,
}

impl WorkerRun {
    async fn open(state: AppState, node: &Node, request: &Request) -> Result<Self> {
        let prepare = matches!(request.operation, Action::Prepare);
        let task = task::load_or_create(
            &state,
            &node.binding,
            &request.run_id,
            request.attempt,
            prepare,
            Some(&request.admission),
        )
        .await?;
        let key = format!("node-journal:{}", task.id);
        let (mut revision, raw) = state.store.settings(&key).await?;
        let journal = if revision == 0 {
            if !prepare || request.workspace.is_some() || task.status != "waiting" {
                return Err(Fault::WorkspaceUnavailable);
            }
            super::access::check(&state, request, false)?;
            let journal = Journal::prepare(&state, &task, node).await?;
            revision = journal.save(&state, &key, revision).await?;
            journal
        } else {
            serde_json::from_value::<Journal>(raw).map_err(|_| Fault::JournalUnavailable)?
        };
        if request
            .workspace
            .as_ref()
            .is_some_and(|w| *w != journal.workspace)
            || (!matches!(request.operation, Action::Prepare | Action::Status)
                && request.workspace.is_none())
        {
            return Err(Fault::WorkspaceUnavailable);
        }
        Ok(Self {
            state,
            task,
            key,
            revision,
            journal,
        })
    }

    async fn save(&mut self) -> Result<()> {
        self.revision = self
            .journal
            .save(&self.state, &self.key, self.revision)
            .await?;
        Ok(())
    }

    async fn recover(&mut self, operation: &Action) -> Result<()> {
        let Some(id) = self.journal.pending.as_deref() else {
            return Ok(());
        };
        // A process may have written the terminal record just before losing
        // the connection. Only that exact record can release the reservation.
        if Completed::load(&self.state, &self.task.id, id)
            .await?
            .is_some()
        {
            self.journal.last = self.journal.pending.take();
            self.save().await?;
        } else if !matches!(operation, Action::Status | Action::Prepare) {
            return Err(Fault::ReconciliationRequired);
        }
        Ok(())
    }

    async fn apply(&mut self, node: &Node, request: &Request) -> Result<Snapshot> {
        super::access::check(&self.state, request, false)?;
        let removed = self.journal.reclamation == Some(Reclamation::Removed);
        let delivered = removed
            || verify_workspace(
                &self.state,
                &self.task,
                Path::new(&node.binding.repository),
                &self.journal.workspace,
            )
            .await?;
        self.recover(&request.operation).await?;
        let mut snapshot = Snapshot {
            workspace: self.journal.workspace.clone(),
            status: self.task.status.clone(),
            receipt: None,
            result: None,
            replayed: false,
            pending: self.journal.pending.clone(),
            reclamation: self.journal.reclamation.clone(),
        };
        match &request.operation {
            Action::Prepare | Action::Status => {
                if let Some(id) = &self.journal.last {
                    let done = Completed::load(&self.state, &self.task.id, id)
                        .await?
                        .ok_or(Fault::JournalUnavailable)?;
                    snapshot.receipt = done.receipt;
                }
            }
            Action::ReadFile { path } if !removed => {
                let text = operations::read_file(Path::new(&snapshot.workspace.cwd), path).await?;
                snapshot.result = Some(json!({"text":text}));
            }
            Action::Command { .. } | Action::McpTool { .. }
                if self.task.status == "waiting" && !removed =>
            {
                self.perform(node, request, &mut snapshot).await?;
            }
            Action::Finish | Action::Reclaim => {
                if matches!(request.operation, Action::Reclaim) && self.task.status != "completed" {
                    return Err(Fault::RunBusy);
                }
                self.finish(delivered).await?;
                snapshot.status = self.task.status.clone();
                snapshot.reclamation = self.journal.reclamation.clone();
            }
            Action::Teardown => return Err(Fault::UnsupportedCapability),
            Action::Cua => return Err(Fault::DesktopUnavailable),
            _ => return Err(Fault::RunStopped),
        }
        Ok(snapshot)
    }

    async fn perform(
        &mut self,
        node: &Node,
        request: &Request,
        snapshot: &mut Snapshot,
    ) -> Result<()> {
        let id = request
            .operation_id
            .as_deref()
            .ok_or(Fault::InvalidRequest)?;
        let hash = digest(&request.operation)?;
        if let Some(done) = Completed::load(&self.state, &self.task.id, id).await? {
            if done.hash != hash {
                return Err(Fault::IdempotencyConflict);
            }
            snapshot.replayed = true;
            return done.apply(snapshot);
        }
        let forward = if let Action::McpTool { name, .. } = &request.operation {
            if self.journal.grant_digest != super::digest(&node.mcp)? {
                return Err(Fault::McpUnavailable);
            }
            self.journal
                .local_admission
                .require(&node.binding, &request.operation)?;
            Some(mcp::Forward::authorize(&self.state, node, name)?)
        } else {
            None
        };

        super::access::check(&self.state, request, false)?;
        // Reserve before a process or tool can run. A crash without a
        // terminal record fences all future writes, including new keys.
        self.journal.pending = Some(id.into());
        self.save().await?;
        let mut done = Completed {
            hash,
            receipt: None,
            mcp_error: None,
            fault: None,
        };
        match (&request.operation, forward) {
            (Action::Command { argv, timeout_ms }, None) => {
                let cwd = Path::new(&self.journal.workspace.cwd);
                done.receipt =
                    Some(operations::execute(&self.state, request, cwd, argv, *timeout_ms).await);
            }
            (Action::McpTool { name, arguments }, Some(client)) => {
                match client.call(name, arguments).await {
                    Ok(output) => {
                        done.mcp_error = Some(output["isError"] == true);
                        snapshot.result = Some(output);
                    }
                    Err(Fault::McpUnconfirmed) => return Err(Fault::McpUnconfirmed),
                    Err(error) => done.fault = Some(error),
                }
            }
            _ => return Err(Fault::InvalidRequest),
        }
        self.state
            .store
            .replace_settings(&Completed::key(&self.task.id, id), 0, json!(done))
            .await?;
        self.journal.last = self.journal.pending.take();
        self.save().await?;
        done.apply(snapshot)
    }

    async fn finish(&mut self, delivered: bool) -> Result<()> {
        self.task = task::finish(&self.state, &self.task.id).await?;
        if self.journal.reclamation == Some(Reclamation::Removed) {
            return Ok(());
        }
        // A prior delivery is immutable. Recheck the original proof at
        // removal and never republish to replace a missing artifact.
        if !delivered {
            task_workspace::publish_delivery(&self.state, &self.task, None).await;
        }
        let decision = worktree_reclaim::retry_task(&self.state, &self.task.id)
            .await
            .map_err(|_| Fault::WorkspaceUnavailable)?;
        self.journal.reclamation = Some(match decision {
            worktree_reclaim::ReclaimDecision::Removed => Reclamation::Removed,
            worktree_reclaim::ReclaimDecision::Deferred(reason) => Reclamation::Deferred(
                crate::tool_output_preview::sanitize_tool_text(&reason)
                    .chars()
                    .take(512)
                    .collect(),
            ),
        });
        self.save().await
    }
}

async fn verify_workspace(
    state: &AppState,
    task: &TaskRecord,
    checkout: &Path,
    workspace: &Workspace,
) -> Result<bool> {
    let cwd = Path::new(&workspace.cwd);
    if let Some(home) = state.runtime_home().map_err(|_| Fault::IsolationRequired)? {
        if !home
            .git_checkout(checkout)
            .map_err(|_| Fault::WorkspaceUnavailable)?
            || !home
                .git_checkout(cwd)
                .map_err(|_| Fault::WorkspaceUnavailable)?
        {
            return Err(Fault::WorkspaceUnavailable);
        }
    }
    let record = task_workspace::load_record(state, task)
        .await
        .ok_or(Fault::JournalUnavailable)?;
    if cwd != task_workspace::worktree_path(state, task, checkout)
        || !cwd
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && !super::redirected(&m))
        || record.get("base_commit").and_then(Value::as_str) != Some(&workspace.base_commit)
        || record.get("cwd").and_then(Value::as_str) != Some(&workspace.cwd)
        || worktree_reclaim::link_error(checkout, cwd).is_some()
    {
        return Err(Fault::WorkspaceUnavailable);
    }
    worktree_reclaim::registered_delivery(state, &task.id, checkout, cwd)
        .await
        .map_err(|_| Fault::WorkspaceUnavailable)
}

#[derive(Serialize, Deserialize)]
struct Journal {
    grant_digest: String,
    local_admission: super::access::Admission,
    workspace: Workspace,
    pending: Option<String>,
    last: Option<String>,
    reclamation: Option<Reclamation>,
}

impl Journal {
    async fn prepare(state: &AppState, task: &TaskRecord, node: &Node) -> Result<Self> {
        let local_admission = super::access::Admission::new(state, &node.binding)?;
        let checkout = Path::new(&node.binding.repository);
        if node.binding.target()? == Target::Sandbox {
            sandbox::prepare_checkout(checkout).await?;
        }
        let cwd = task_workspace::prepare_node(state, task, checkout)
            .await
            .map_err(|_| Fault::WorkspaceUnavailable)?;
        let record = task_workspace::load_record(state, task)
            .await
            .ok_or(Fault::JournalUnavailable)?;
        let workspace = Workspace {
            cwd: cwd.to_str().ok_or(Fault::WorkspaceUnavailable)?.to_owned(),
            base_commit: record
                .get("base_commit")
                .and_then(Value::as_str)
                .ok_or(Fault::WorkspaceUnavailable)?
                .to_owned(),
        };
        Ok(Self {
            grant_digest: super::digest(&node.mcp)?,
            local_admission,
            workspace,
            pending: None,
            last: None,
            reclamation: None,
        })
    }

    async fn save(&self, state: &AppState, key: &str, revision: i64) -> Result<i64> {
        Ok(state
            .store
            .replace_settings(key, revision, json!(self))
            .await?
            .0)
    }
}

#[derive(Serialize, Deserialize)]
struct Completed {
    hash: String,
    receipt: Option<crate::command_receipts::CommandReceipt>,
    mcp_error: Option<bool>,
    fault: Option<Fault>,
}

impl Completed {
    fn key(run_id: &str, id: &str) -> String {
        format!("node-action:{run_id}:{id}")
    }

    async fn load(state: &AppState, run_id: &str, id: &str) -> Result<Option<Self>> {
        let (rev, raw) = state.store.settings(&Self::key(run_id, id)).await?;
        if rev == 0 {
            return Ok(None);
        }
        serde_json::from_value(raw)
            .map(Some)
            .map_err(|_| Fault::JournalUnavailable)
    }

    fn apply(self, snapshot: &mut Snapshot) -> Result<()> {
        if let Some(fault) = self.fault {
            return Err(fault);
        }
        snapshot.receipt = self.receipt;
        if let Some(failed) = self.mcp_error.filter(|_| snapshot.replayed) {
            // A replay retains the original success/failure without storing
            // potentially private MCP output in the worker journal.
            snapshot.result = Some(json!({"isError":failed, "output_available":false}));
        }
        Ok(())
    }
}
