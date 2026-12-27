use super::*;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Package {
    source: String,
    name: String,
    version: String,
    scope: String,
}

impl Package {
    fn validate(&self) -> Result<(), ServerError> {
        let parts: Vec<_> = self.version.split('.').collect();
        if !label(&self.name)
            || !label(&self.source)
            || self.scope != "agent"
            || parts.len() != 3
            || parts
                .iter()
                .any(|v| v.parse::<u32>().map_or(true, |n| n.to_string() != *v))
        {
            return Err(ServerError::InvalidRequest(
                "select a registry source ID, Skill name, pinned X.Y.Z version and agent scope"
                    .into(),
            ));
        }
        Ok(())
    }
}

/// The manager resolves a registry ID. The agent cannot choose a repository
/// URL, filesystem path, target agent or artifact digest.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Plan {
    agent_id: String,
    package: Package,
    sha256: String,
}

#[derive(Deserialize)]
struct Inventory {
    action_id: String,
    plan: Plan,
    trusted_source: bool,
    verified: bool,
    installed: bool,
    available_to_agent: bool,
    operation: String,
    evidence_ref: String,
}

impl Inventory {
    fn ready(&self) -> bool {
        self.installed && self.available_to_agent
    }
}

async fn inspect(
    host: &BuddyHost,
    id: &str,
    agent: &str,
    package: &Package,
) -> Result<Inventory, ServerError> {
    let status: Inventory = host
        .exchange(
            "skill-manager/inspect",
            json!({
                "action_id":id,"agent_id":agent,"package":package
            }),
        )
        .await?;
    if status.action_id != id
        || status.plan.agent_id != agent
        || status.plan.package != *package
        || !status.trusted_source
        || !status.verified
        || !label(&status.evidence_ref)
        || status.plan.sha256.len() != 64
        || !status.plan.sha256.bytes().all(|b| b.is_ascii_hexdigit())
        || (status.available_to_agent && !status.installed)
        || !matches!(
            status.operation.as_str(),
            "not_started" | "installing" | "completed" | "cancelled" | "failed"
        )
    {
        return Err(unverified());
    }
    Ok(status)
}

async fn inspect_pinned(host: &BuddyHost, action: &Action) -> Result<Inventory, ServerError> {
    let plan: Plan = serde_json::from_value(action.details.clone()).map_err(|_| unverified())?;
    let status = inspect(host, &action.id, &plan.agent_id, &plan.package).await?;
    if status.plan != plan || action.fingerprint != conversations::digest(&json!(plan)) {
        return Err(ServerError::Conflict(
            "Skill source or artifact changed after review".into(),
        ));
    }
    Ok(status)
}

pub(crate) async fn install(
    state: &AppState,
    task: &UserTask,
    run: &TaskRecord,
    args: Value,
) -> Result<Value, ServerError> {
    let package: Package = serde_json::from_value(args)
        .map_err(|_| ServerError::InvalidRequest("invalid Skill manager request".into()))?;
    package.validate()?;
    let host = BuddyHost::for_owner(state)?;
    if run.source == "live"
        && !state
            .live_calls
            .owns_utterance_run(&task.session_id, &run.id)
            .await
    {
        return Err(ServerError::Forbidden);
    }
    let id = operation_id(
        &task.id,
        "install_skill",
        &conversations::digest(&json!([run.agent_id, package])),
    );
    let inventory = inspect(host, &id, &run.agent_id, &package).await?;
    let plan = json!(inventory.plan);
    let (action, created) = state
        .store
        .reserve_action(NewAction {
            id,
            kind: "install_skill".into(),
            fingerprint: conversations::digest(&plan),
            details: plan,
            task_id: task.id.clone(),
            actor: RunClaim {
                run_id: run.id.clone(),
                lease_generation: run.lease_generation,
            },
        })
        .await?;
    let available = inventory.ready();
    let receipt = if action.state.terminal() {
        action
    } else if available {
        transition(
            state,
            &action,
            ActionState::Completed,
            "available_to_agent",
            Some(inventory.evidence_ref),
        )
        .await?
    } else if inventory.installed && inventory.operation != "installing" {
        transition(
            state,
            &action,
            ActionState::Failed,
            "installed_but_unavailable_to_agent",
            Some(inventory.evidence_ref),
        )
        .await?
    } else {
        if created {
            let pending = json!({
                "id":action.id, "kind":"install_skill", "stage":"Skill manager approval required",
                "state":action.state, "plan":action.details, "fingerprint":action.fingerprint
            });
            live_call::reconnect::report_action(state, &task.session_id, &run.id, pending).await;
        }
        action
    };
    Ok(
        json!({"action":receipt,"available_to_agent":receipt.state==ActionState::Completed && available}),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decision {
    approve: bool,
    fingerprint: String,
}

#[derive(Deserialize)]
struct ManagerAck {
    action_id: String,
    fingerprint: String,
    accepted: bool,
}

pub(crate) async fn decide(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path(id): Path<String>,
    Json(decision): Json<Decision>,
) -> Result<Json<Action>, ServerError> {
    let actor = artifacts::mcp_provider::require_human_approval_actor(Some(&principal))?;
    if !matches!(
        principal.auth_method,
        cuemesh_core::platform::AuthMethod::StaticToken
    ) {
        return Err(ServerError::Forbidden);
    }
    let current = state.store.user_action(&id).await?;
    if current.kind != "install_skill" || current.fingerprint != decision.fingerprint {
        return Err(ServerError::Conflict(
            "approval must match the exact Skill plan".into(),
        ));
    }
    if current.state.terminal() {
        return Ok(Json(current));
    }
    if !decision.approve {
        return Ok(Json(stop(&state, &current).await?));
    }
    let host = BuddyHost::for_owner(&state)?;
    if current.state != ActionState::PendingApproval {
        return Ok(Json(check_status(&state, host, &current).await?));
    }
    let inventory = inspect_pinned(host, &current).await?;
    if inventory.installed {
        return Ok(Json(record_inventory(&state, &current, inventory).await?));
    }
    let run = state
        .store
        .get_task(&current.run_id)
        .await?
        .ok_or(ServerError::Forbidden)?;
    if !matches!(run.status.as_str(), "running" | "completed")
        || inventory.operation != "not_started"
    {
        return Err(ServerError::Conflict(
            "run stopped or manager operation already exists; inspect before continuing".into(),
        ));
    }
    // This is the one durable claim to dispatch. Even concurrent approvals
    // cannot both cross this boundary, including after a process restart.
    let claimed = transition(
        &state,
        &current,
        ActionState::Running,
        "approved_by_owner",
        None,
    )
    .await?;
    let acknowledgement = host
        .exchange::<ManagerAck>(
            "skill-manager/install",
            json!({
                "action_id":claimed.id,"fingerprint":claimed.fingerprint,"plan":claimed.details,
                "approval":{"actor":actor,"approved_at":claimed.updated_at}
            }),
        )
        .await;
    let accepted = acknowledgement.is_ok_and(|ack| {
        ack.action_id == claimed.id && ack.fingerprint == claimed.fingerprint && ack.accepted
    });
    // An acceptance alone does not establish installation. Always check the
    // manager's current inventory, including after a lost acknowledgement.
    let receipt = match check_status(&state, host, &claimed).await {
        Ok(receipt) if receipt.state.terminal() || accepted => receipt,
        _ => uncertain(&state, &claimed, "installation_outcome_unconfirmed").await?,
    };
    Ok(Json(receipt))
}

async fn record_inventory(
    state: &AppState,
    action: &Action,
    inventory: Inventory,
) -> Result<Action, ServerError> {
    let (next, reason) = if inventory.ready() {
        (ActionState::Completed, "available_to_agent")
    } else if inventory.installed && inventory.operation != "installing" {
        (ActionState::Failed, "installed_but_unavailable_to_agent")
    } else {
        match inventory.operation.as_str() {
            "installing" => return Ok(action.clone()),
            "cancelled" => (ActionState::Cancelled, "manager_confirmed_cancelled"),
            "failed" => (ActionState::Failed, "manager_confirmed_failure"),
            _ => return uncertain(state, action, "installation_outcome_unconfirmed").await,
        }
    };
    transition(state, action, next, reason, Some(inventory.evidence_ref)).await
}

pub(super) async fn check_status(
    state: &AppState,
    host: &BuddyHost,
    action: &Action,
) -> Result<Action, ServerError> {
    let status = inspect_pinned(host, action).await?;
    record_inventory(state, action, status).await
}

pub(super) async fn cancel(
    state: &AppState,
    host: &BuddyHost,
    action: &Action,
) -> Result<Action, ServerError> {
    let ack: ManagerAck = host
        .exchange(
            "skill-manager/cancel",
            json!({"action_id":action.id,"fingerprint":action.fingerprint}),
        )
        .await?;
    if !ack.accepted || ack.action_id != action.id || ack.fingerprint != action.fingerprint {
        return Err(unverified());
    }
    check_status(state, host, action).await
}
