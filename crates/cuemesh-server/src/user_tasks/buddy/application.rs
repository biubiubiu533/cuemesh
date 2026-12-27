use super::*;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ApplicationRequest {
    key: String,
    element_ref: Option<String>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Window {
    provider: String,
    runtime_version: String,
    app: String,
    pid: u32,
    hwnd: u64,
}

#[derive(Deserialize)]
struct Authorization {
    action_id: String,
    run_id: String,
    call_id: String,
    session_id: String,
    window: Window,
    operation: String,
    authorized: bool,
    expires_at: String,
}

#[derive(Deserialize)]
struct Observation {
    action_id: String,
    fingerprint: String,
    binding_digest: String,
    state: String,
    verified: bool,
    read_only: bool,
    #[serde(default)]
    input_stopped: bool,
    evidence_ref: String,
    summary: Option<String>,
}

async fn authorize(
    host: &BuddyHost,
    run: &TaskRecord,
    session: &str,
    id: &str,
    operation: &str,
) -> Result<Authorization, ServerError> {
    let ctx = run.context.as_ref().ok_or(ServerError::Forbidden)?;
    let call_id = ctx
        .pointer("/attrs/call_id")
        .and_then(Value::as_str)
        .ok_or(ServerError::Forbidden)?;
    let grant: Authorization = host
        .exchange(
            "ui-control/authorization",
            json!({
                "provider":"dcc-cua","session_id":session,"run_id":run.id,"call_id":call_id,
                "agent_id":run.agent_id,"action_id":id,"operation":operation
            }),
        )
        .await?;
    if !grant.authorized
        || grant.action_id != id
        || grant.run_id != run.id
        || grant.session_id != session
        || grant.call_id != call_id
        || grant.operation != operation
        || grant.window.provider != "dcc-cua"
        || grant.window.pid == 0
        || grant.window.hwnd == 0
        || !label(&grant.window.runtime_version)
        || !label(&grant.window.app)
        || !chrono::DateTime::parse_from_rfc3339(&grant.expires_at).is_ok_and(|at| at > Utc::now())
    {
        return Err(ServerError::Conflict(
            "no current dcc-cua authorization for this exact call and window".into(),
        ));
    }
    if ctx["kind"] == "dcc"
        && (ctx["app"] != grant.window.app || ctx["attrs"]["pid"] != grant.window.pid)
    {
        return Err(ServerError::DccTargetChanged);
    }
    Ok(grant)
}

pub(crate) async fn application(
    state: &AppState,
    task: &UserTask,
    run: &TaskRecord,
    kind: &str,
    args: Value,
) -> Result<Value, ServerError> {
    let req: ApplicationRequest = serde_json::from_value(args)
        .map_err(|_| ServerError::InvalidRequest("invalid application action".into()))?;
    let inspect = kind == "inspect_application";
    if !label(&req.key)
        || (inspect && req.element_ref.is_some())
        || (!inspect && !req.element_ref.as_deref().is_some_and(label))
    {
        return Err(ServerError::InvalidRequest(
            "use a stable action key and supply an authorized element_ref only for control".into(),
        ));
    }
    let host = BuddyHost::for_owner(state)?;
    let id = operation_id(&task.id, kind, &req.key);
    let fingerprint = conversations::digest(&json!([kind, req]));
    match state.store.user_action(&id).await {
        Ok(receipt) if receipt.fingerprint == fingerprint && receipt.task_id == task.id => {
            return Ok(json!(receipt))
        }
        Ok(_) => {
            return Err(ServerError::Conflict(
                "application key was already used".into(),
            ))
        }
        Err(PersistError::NotFound(_)) => {}
        Err(error) => return Err(error.into()),
    }
    if run.source != "live" {
        return Err(ServerError::Unavailable(
            "open a live call with an authorized DCC Buddy window".into(),
        ));
    }
    if !inspect
        && run
            .options_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|v| v["permission_mode"] == "read-only")
    {
        return Err(ServerError::Forbidden);
    }
    live_call::reconnect::current_call(state, run).await?;
    let operation = if inspect {
        "ui_control__snapshot"
    } else {
        "ui_control__act"
    };
    let grant = authorize(host, run, &task.session_id, &id, operation).await?;
    let binding_digest = conversations::digest(&json!(grant.window));
    // Report the exact binding before any observation or input. Only its digest
    // is durable. Old window coordinates and grants cannot be replayed.
    live_call::reconnect::report_action(
        state,
        &task.session_id,
        &run.id,
        json!({
            "id":id,"stage":"window_authorized","binding":grant.window,"operation":operation
        }),
    )
    .await;
    let verified = authorize(host, run, &task.session_id, &id, operation).await?;
    if verified.window != grant.window {
        return Err(ServerError::DccTargetChanged);
    }
    let elapsed = chrono::DateTime::parse_from_rfc3339(&run.created_at)
        .ok()
        .map(|start| {
            (Utc::now() - start.with_timezone(&Utc))
                .num_milliseconds()
                .max(0)
        });
    let reservation = NewAction {
        id: id.clone(),
        task_id: task.id.clone(),
        kind: kind.to_owned(),
        fingerprint: fingerprint.clone(),
        actor: RunClaim {
            run_id: run.id.clone(),
            lease_generation: run.lease_generation,
        },
        details: json!({
            "operation": operation, "binding_digest": binding_digest, "dispatch_latency_ms": elapsed
        }),
    };
    let (action, fresh) = live_call::reconnect::reserve_input(state, run, reservation).await?;
    if !fresh {
        return Ok(json!(action));
    }
    let data = json!({"action_id":id,"fingerprint":fingerprint,"binding_digest":binding_digest,
        "window":verified.window,"call_id":verified.call_id,"session_id":task.session_id,
        "run_id":run.id,"operation":operation,"element_ref":req.element_ref,"read_only":inspect});
    let path = if inspect {
        "ui-control/inspect"
    } else {
        "ui-control/act"
    };
    // One invocation only. The DCC Buddy peer fences stopped IDs and checks the
    // same live grant atomically with a single bounded operation.
    let response = host.exchange::<Observation>(path, data).await;
    let result = match response {
        Ok(observation) => record(state, &action, observation, false).await,
        Err(err) => Err(err),
    };
    let receipt = match result {
        Ok(receipt) => receipt,
        Err(_) if inspect => {
            transition(
                state,
                &action,
                ActionState::Failed,
                "inspection_receipt_unverified",
                None,
            )
            .await?
        }
        Err(_) => uncertain(state, &action, "application_outcome_unconfirmed").await?,
    };
    Ok(json!(receipt))
}

async fn record(
    state: &AppState,
    action: &Action,
    receipt: Observation,
    stopping: bool,
) -> Result<Action, ServerError> {
    if !receipt.verified
        || receipt.action_id != action.id
        || receipt.fingerprint != action.fingerprint
        || action.details["binding_digest"] != receipt.binding_digest
        || !label(&receipt.evidence_ref)
        || (action.kind == "inspect_application") != receipt.read_only
    {
        return Err(unverified());
    }
    let (next, summary) = match receipt.state.as_str() {
        "completed" => (
            ActionState::Completed,
            receipt
                .summary
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(unverified)?,
        ),
        "cancelled" if receipt.input_stopped => (ActionState::Cancelled, "host_confirmed_stop"),
        "failed" => (ActionState::Failed, "host_confirmed_failure"),
        "running" if !stopping => return Ok(action.clone()),
        _ => return Err(unverified()),
    };
    transition(state, action, next, summary, Some(receipt.evidence_ref)).await
}

async fn inspect_receipt(
    state: &AppState,
    host: &BuddyHost,
    action: &Action,
    stopping: bool,
) -> Result<Action, ServerError> {
    let path = if stopping {
        "ui-control/stop"
    } else {
        "ui-control/status"
    };
    let lookup = json!({
        "action_id":action.id,
        "fingerprint":action.fingerprint,
        "binding_digest":action.details["binding_digest"]
    });
    let response: Observation = host.exchange(path, lookup).await?;
    record(state, action, response, stopping).await
}

pub(super) async fn stop(
    state: &AppState,
    host: &BuddyHost,
    action: &Action,
) -> Result<Action, ServerError> {
    inspect_receipt(state, host, action, true).await
}

pub(super) async fn check_status(
    state: &AppState,
    host: &BuddyHost,
    action: &Action,
) -> Result<Action, ServerError> {
    inspect_receipt(state, host, action, false).await
}
