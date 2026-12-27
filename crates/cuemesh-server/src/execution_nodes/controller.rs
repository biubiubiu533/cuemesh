use super::{
    config::{registry, Node, Target},
    digest, operations, sandbox, task, transport, valid_id, valid_run, Action, Binding, Fault,
    Reclamation, Request, Result, Snapshot, Workspace, PROTOCOL, VERSION,
};
use crate::{
    command_receipts::{CommandReceipt, CommandState, TerminationReason},
    event,
    tool_activity::ToolKind,
    AppState, Ingress, ServerError, TaskRecord,
};
use axum::http::{HeaderMap, StatusCode};
use cuemesh_core::mesh::{
    MeshDispatchRequest, MeshDispatchResult, MeshNodeDescriptor, NodeStatus, NodeTransportKind,
};
use cuemesh_core::platform::{PolicyDecision, PolicyEngine, PolicyRequest};
use cuemesh_lifecycle::InstanceLock;
use serde_json::{json, Value};
use std::path::Path;
use uuid::Uuid;

fn authorized(state: &AppState, headers: &HeaderMap, tenant: &str) -> bool {
    state.ingress == Ingress::Listener
        && state.account_id == crate::accounts::DEFAULT_ACCOUNT_ID
        && state.token.as_deref().is_some_and(|v| !v.trim().is_empty())
        && crate::has_api_token(state, headers)
        && crate::relay::mesh::tenant_for(state, None).is_ok_and(|id| id == tenant)
}

/// Inventory is inert. Listing nodes must never open SSH, start a guest, or
/// imply that credentials, host identity or the runtime have been verified.
pub(crate) fn extend_roster(
    state: &AppState,
    headers: &HeaderMap,
    tenant: &str,
    nodes: &mut Vec<MeshNodeDescriptor>,
) -> std::result::Result<(), ServerError> {
    let Some(file) = state.execution_nodes_file.as_deref() else {
        return Ok(());
    };
    if !authorized(state, headers, tenant) {
        return Ok(());
    }
    for node in registry(file).map_err(|e| ServerError::Unavailable(e.to_string()))? {
        let b = &node.binding;
        let capabilities = vec![
            format!("execution_node:{}", b.node_id),
            format!("execution_instance:{}", b.instance_id),
            format!("runtime_version:{}", b.runtime_version),
            PROTOCOL.into(),
            "desktop:headless".into(),
        ];
        if b.node_id == "local" {
            if let Some(local) = nodes.iter_mut().find(|n| n.is_local) {
                local.capabilities.extend(capabilities.into_iter().skip(1));
            }
            continue;
        }
        nodes.push(MeshNodeDescriptor {
            tenant_id: tenant.into(),
            node_id: b.node_id.clone(),
            instance_id: Some(b.instance_id.clone()),
            alias: None,
            node_label: b.node_id.clone(),
            hostname: String::new(),
            os: if b.target().ok() == Some(Target::Sandbox) {
                "windows".into()
            } else {
                String::new()
            },
            arch: String::new(),
            tags: vec![],
            runtimes: vec![PROTOCOL.into()],
            capabilities,
            live_dcc_sessions: vec![],
            transports: vec![b.transport()],
            status: NodeStatus::Degraded,
            latency_ms: None,
            last_seen_at: None,
            is_local: false,
        });
    }
    Ok(())
}

fn response(target: &str) -> MeshDispatchResult {
    MeshDispatchResult {
        ok: false,
        resolved_node_id: target.into(),
        resolved_alias: None,
        resolved_instance_id: None,
        transport: NodeTransportKind::Custom("unavailable".into()),
        task_id: None,
        session_id: None,
        status: String::new(),
        output: None,
        error: None,
        execution_node: Some(target.into()),
        desktop_capability: Some("unavailable".into()),
        local_fallback: Some(false),
    }
}

fn failure(mut result: MeshDispatchResult, fault: Fault) -> MeshDispatchResult {
    result.status = fault.code();
    result.error = Some(fault.to_string());
    if fault == Fault::DesktopUnavailable {
        result.desktop_capability = Some("headless".into());
    }
    result
}

fn denied(req: &MeshDispatchRequest) -> MeshDispatchResult {
    failure(response(&req.target_node), Fault::Denied)
}

/// Keep execution selectors out of alias resolution on every indirect
/// entrypoint, including the relay worker's local-execute route.
pub(crate) fn reject_indirect(req: &MeshDispatchRequest) -> Option<MeshDispatchResult> {
    use cuemesh_core::mesh::MeshDispatchMode;
    if req.mode == MeshDispatchMode::Execution {
        return Some(denied(req));
    }
    let target = req.target_node.trim();
    let target = target.strip_prefix("node:").unwrap_or(target);
    let key = target.to_ascii_lowercase();
    if !key.starts_with("ssh:") && !key.starts_with("sandbox:") {
        return None;
    }
    let error = if req.mode == MeshDispatchMode::DccAction {
        Fault::DesktopUnavailable
    } else {
        Fault::UnsupportedCapability
    };
    Some(failure(response(target), error))
}

pub(crate) fn http_status(result: &MeshDispatchResult) -> StatusCode {
    if result.ok {
        return StatusCode::OK;
    }
    match result.status.as_str() {
        "node_not_found" => StatusCode::NOT_FOUND,
        "invalid_request" => StatusCode::BAD_REQUEST,
        "denied" | "resource_disabled" | "resource_read_only" | "isolation_required" => {
            StatusCode::FORBIDDEN
        }
        "instance_changed"
        | "attempt_mismatch"
        | "execution_node_mismatch"
        | "runtime_mismatch"
        | "idempotency_conflict"
        | "run_stopped"
        | "run_busy"
        | "teardown_deferred"
        | "reconciliation_required" => StatusCode::CONFLICT,
        "desktop_unavailable"
        | "unsupported_capability"
        | "command_failed"
        | "mcp_tool_failed"
        | "file_unavailable" => StatusCode::UNPROCESSABLE_ENTITY,
        _ => StatusCode::BAD_GATEWAY,
    }
}

pub(crate) async fn dispatch(
    state: &AppState,
    headers: &HeaderMap,
    tenant: &str,
    req: &MeshDispatchRequest,
) -> MeshDispatchResult {
    if !authorized(state, headers, tenant) {
        return denied(req);
    }
    let target = req
        .target_node
        .strip_prefix("node:")
        .unwrap_or(&req.target_node);
    let mut result = response(target);
    match admit(state, tenant, target, req, &mut result).await {
        Ok(snapshot) => {
            let pending = snapshot.pending.is_some();
            let failed = snapshot
                .receipt
                .as_ref()
                .is_some_and(|r| r.is_failed_event())
                && req
                    .arguments
                    .as_ref()
                    .is_some_and(|a| a["action"] == "command");
            let mcp_error = snapshot
                .result
                .as_ref()
                .is_some_and(|r| r["isError"] == true);
            result.ok = !pending && !failed && !mcp_error;
            result.desktop_capability = Some("headless".into());
            result.status = if pending {
                "reconciliation_required"
            } else if failed {
                "command_failed"
            } else if mcp_error {
                "mcp_tool_failed"
            } else if snapshot.status == "waiting" {
                "ready"
            } else {
                &snapshot.status
            }
            .into();
            result.output = Some(json!({
                "protocol":PROTOCOL, "runtime_version":VERSION, "run_id":result.task_id, "attempt":1,
                "workspace":snapshot.workspace, "command_receipt":snapshot.receipt,
                "result":snapshot.result, "pending":snapshot.pending, "replayed":snapshot.replayed,
                "reclamation":snapshot.reclamation,
            }));
            result
        }
        Err(error) => {
            if let (Some(session), Some(run_id)) = (&result.session_id, &result.task_id) {
                let _ = state
                    .store
                    .append_event(&event(
                        session,
                        "task.node.unavailable",
                        json!({
                            "run_id":run_id, "attempt":1, "execution_node":target, "status":error,
                            "local_fallback":false,
                        }),
                    ))
                    .await;
            }
            failure(result, error)
        }
    }
}

async fn admit(
    state: &AppState,
    tenant: &str,
    target: &str,
    req: &MeshDispatchRequest,
    result: &mut MeshDispatchResult,
) -> Result<Snapshot> {
    let file = state
        .execution_nodes_file
        .as_deref()
        .ok_or(Fault::NodeNotFound)?;
    if !file.is_absolute() {
        return Err(Fault::InvalidConfiguration);
    }
    let root = file
        .parent()
        .ok_or(Fault::InvalidConfiguration)?
        .join("node-state");
    let node = registry(file)?
        .into_iter()
        .find(|n| n.binding.node_id == target)
        .ok_or(Fault::NodeNotFound)?;
    let b = &node.binding;
    if b.target()? == Target::Local
        && crate::worktree_reclaim::path_starts_with(&root, Path::new(&b.repository))
    {
        return Err(Fault::InvalidConfiguration);
    }
    result.transport = b.transport();
    result.resolved_instance_id = Some(b.instance_id.clone());
    validate_target(req, b)?;
    let (run_id, operation) = select_run(state, tenant, req, b).await?;
    let lock = root.join("locks").join(&run_id);
    let _guard = tokio::task::spawn_blocking(move || InstanceLock::acquire(&lock))
        .await
        .map_err(|_| Fault::JournalUnavailable)?
        .map_err(|error| match error {
            cuemesh_lifecycle::LockError::Held => Fault::RunBusy,
            _ => Fault::JournalUnavailable,
        })?;
    let task = task::load_or_create(
        state,
        b,
        &run_id,
        1,
        matches!(operation, Action::Prepare),
        None,
    )
    .await?;
    result.task_id = Some(run_id);
    result.session_id = task.session_id.clone();
    let request = bind_request(&task, req, b, operation)?;
    execute(state, &root, &task, &node, &request).await
}

fn validate_target(req: &MeshDispatchRequest, b: &Binding) -> Result<()> {
    let target = b.node_id.as_str();
    if req
        .expected_instance_id
        .as_ref()
        .is_some_and(|id| id != &b.instance_id)
    {
        return Err(Fault::InstanceChanged);
    }
    if req.execution_node.as_deref().is_some_and(|id| id != target)
        || req
            .mcp_endpoint
            .as_ref()
            .is_some_and(|id| Some(id) != b.mcp_endpoint.as_ref())
        || req
            .dcc_instance_id
            .as_ref()
            .is_some_and(|id| Some(id) != b.dcc_instance_id.as_ref())
    {
        return Err(Fault::ExecutionNodeMismatch);
    }
    if b.runtime_version != VERSION || req.runtime_version.as_deref().is_some_and(|v| v != VERSION)
    {
        return Err(Fault::RuntimeMismatch);
    }
    if req.agent_id.is_some() || req.tool.is_some() || !req.wait_for_ack {
        return Err(Fault::UnsupportedCapability);
    }
    let policy = PolicyEngine::default().evaluate(
        &PolicyRequest {
            app: Some("cuemesh-mesh".into()),
            origin: Some(target.into()),
            title: Some(req.goal.clone()),
            category: "mesh_dispatch".into(),
            action: "mesh.dispatch.execution".into(),
        },
        chrono::Utc::now(),
    );
    if policy.decision == PolicyDecision::Deny {
        return Err(Fault::Denied);
    }
    Ok(())
}

async fn select_run(
    state: &AppState,
    tenant: &str,
    req: &MeshDispatchRequest,
    b: &Binding,
) -> Result<(String, Action)> {
    let mut args = req.arguments.clone().ok_or(Fault::InvalidRequest)?;
    let fields = args.as_object_mut().ok_or(Fault::InvalidRequest)?;
    let run = fields.remove("run_id");
    let attempt = fields.remove("attempt");
    let operation: Action = serde_json::from_value(args).map_err(|_| Fault::InvalidRequest)?;
    operation.validate()?;
    super::access::live(state, b, &operation)?;
    let prepare = matches!(operation, Action::Prepare);
    let run_id = if prepare {
        if run.is_some() || attempt.is_some() || req.workspace.is_some() {
            return Err(Fault::InvalidRequest);
        }
        let key = req
            .idempotency_key
            .as_deref()
            .filter(|v| valid_id(v))
            .ok_or(Fault::InvalidRequest)?;
        allocate(state, tenant, key, b).await?
    } else {
        if attempt.as_ref().and_then(Value::as_i64) != Some(1) {
            return Err(Fault::AttemptMismatch);
        }
        run.as_ref()
            .and_then(Value::as_str)
            .filter(|v| valid_run(v))
            .ok_or(Fault::AttemptMismatch)?
            .into()
    };

    Ok((run_id, operation))
}

fn bind_request(
    task: &TaskRecord,
    req: &MeshDispatchRequest,
    b: &Binding,
    operation: Action,
) -> Result<Request> {
    let prepare = matches!(operation, Action::Prepare);
    let context = task.context.as_ref().ok_or(Fault::JournalUnavailable)?;
    let workspace = context
        .get("workspace")
        .cloned()
        .map(serde_json::from_value::<Workspace>)
        .transpose()
        .map_err(|_| Fault::JournalUnavailable)?;
    if req
        .workspace
        .as_ref()
        .is_some_and(|path| workspace.as_ref().map(|w| &w.cwd) != Some(path))
        || (workspace.is_none() && !matches!(operation, Action::Prepare | Action::Status))
    {
        return Err(Fault::WorkspaceUnavailable);
    }
    if task.status != "waiting"
        && !matches!(
            operation,
            Action::Status
                | Action::Prepare
                | Action::Reclaim
                | Action::Finish
                | Action::ReadFile { .. }
                | Action::Teardown
        )
    {
        return Err(Fault::RunStopped);
    }
    let request = Request {
        admission: super::access::Admission::from_task(task)?,
        protocol: PROTOCOL.into(),
        nonce: Uuid::new_v4().simple().to_string(),
        binding: b.clone(),
        run_id: task.id.clone(),
        attempt: task.attempts,
        operation_id: if prepare {
            None
        } else {
            req.idempotency_key.clone()
        },
        operation: if prepare && workspace.is_some() {
            Action::Status
        } else {
            operation
        },
        workspace,
    };
    request.validate()?;
    Ok(request)
}

/// A retry of prepare, even after losing its HTTP response, selects the same
/// randomly allocated run. A key cannot silently move to a new target.
async fn allocate(state: &AppState, tenant: &str, key: &str, binding: &Binding) -> Result<String> {
    let key = format!("node-start:{}", digest(&(tenant, key))?);
    let (revision, saved) = state.store.settings(&key).await?;
    if revision > 0 {
        if saved["binding"] != json!(binding) {
            return Err(Fault::IdempotencyConflict);
        }
        return saved["run_id"]
            .as_str()
            .filter(|s| valid_run(s))
            .map(str::to_owned)
            .ok_or(Fault::JournalUnavailable);
    }
    let id = format!("node_{}", Uuid::new_v4().simple());
    state
        .store
        .replace_settings(&key, 0, json!({"run_id":id,"binding":binding}))
        .await
        .map_err(|e| match e {
            cuemesh_persist::PersistError::StaleRevision => Fault::RunBusy,
            _ => Fault::JournalUnavailable,
        })?;
    Ok(id)
}

async fn execute(
    state: &AppState,
    root: &Path,
    task: &TaskRecord,
    node: &Node,
    request: &Request,
) -> Result<Snapshot> {
    super::access::check(state, request, true)?;
    let session = task.session_id.as_deref().ok_or(Fault::AttemptMismatch)?;
    if matches!(request.operation, Action::Teardown) {
        return sandbox::teardown(state, task, request).await;
    }
    let command = matches!(request.operation, Action::Command { .. });
    if command {
        emit(
            state,
            task,
            operations::receipt(request, CommandState::Running),
        )
        .await?;
    }
    let mut snapshot = match transport::exchange(state, root, node, request).await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            if command {
                let mut receipt = operations::receipt(request, CommandState::Unknown);
                receipt.termination_reason = Some(TerminationReason::TransportDisconnect);
                emit(state, task, receipt).await?;
            }
            return Err(error);
        }
    };
    if request.workspace.is_none() {
        state
            .store
            .patch_task_context(&task.id, "workspace", &json!(snapshot.workspace))
            .await?;
    }
    if let Some(receipt) = &mut snapshot.receipt {
        if let Some(text) = &mut receipt.output_summary {
            *text = crate::stream_privacy::Stream::new(state)
                .complete(&crate::tool_output_preview::sanitize_tool_text(text))
                .chars()
                .take(crate::command_receipts::COMMAND_SUMMARY_CHARS)
                .collect();
        }
        emit(state, task, receipt.clone()).await?;
    }
    if snapshot.status == "completed" {
        if let Some(reclamation) = &snapshot.reclamation {
            let (outcome, reason) = match reclamation {
                Reclamation::Removed => ("removed", None),
                Reclamation::Deferred(reason) => ("deferred", Some(reason.as_str())),
            };
            crate::worktree_reclaim::record_deferral(state, &task.id, outcome, reason).await?;
        }
    }
    let event_type = if snapshot.pending.is_some() {
        "task.node.unconfirmed"
    } else if snapshot.status == "completed" {
        "task.node.completed"
    } else {
        "task.node.ready"
    };
    state
        .store
        .append_event(&event(
            session,
            event_type,
            json!({
                "run_id":task.id, "attempt":task.attempts, "execution_node":node.binding.node_id,
                "instance_id":node.binding.instance_id, "runtime_version":VERSION,
                "workspace":snapshot.workspace, "reclamation":snapshot.reclamation,
                "desktop_capability":"headless", "local_fallback":false, "pending":snapshot.pending,
            }),
        ))
        .await?;
    // Run subscribers stop polling once a terminal task has no more events.
    // Publish the final receipt before making that terminal state visible.
    if snapshot.status == "completed" {
        task::finish(state, &task.id).await?;
    }
    Ok(snapshot)
}

/// Deduplicate the stream too. A reconnect may upgrade an unknown command to
/// a verified terminal receipt, but cannot regress or repeat a finished one.
async fn emit(state: &AppState, task: &TaskRecord, receipt: CommandReceipt) -> Result<()> {
    let key = format!("node-receipt:{}:{}", task.id, receipt.command_id);
    let (revision, previous) = state.store.settings(&key).await?;
    if revision > 0
        && (previous["state"] == json!(receipt.state)
            || previous["state"] != "running" && previous["state"] != "unknown"
            || receipt.state == CommandState::Running)
    {
        return Ok(());
    }
    let event_type = if receipt.state == CommandState::Running {
        "prompt.tool.started"
    } else if receipt.is_failed_event() {
        "prompt.tool.failed"
    } else {
        "prompt.tool.completed"
    };
    let session = task.session_id.as_deref().ok_or(Fault::AttemptMismatch)?;
    let kind = ToolKind::CommandExecution;
    state
        .store
        .append_event(&event(
            session,
            event_type,
            json!({
                "run_id":task.id, "attempt":task.attempts, "tool_id":receipt.command_id,
                "tool_name":"command", "title":"Node command", "status":receipt.event_status(),
                "tool_transport":kind.transport(), "kind":kind, "command_receipt":receipt,
            }),
        ))
        .await?;
    state
        .store
        .replace_settings(&key, revision, json!({"state":receipt.state}))
        .await?;
    Ok(())
}
