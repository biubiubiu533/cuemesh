//! Derive a non-secret target fingerprint from the effective directory on
//! each claim. A restarted process has a new lease owner, so worker ids are
//! evidence only. They cannot establish runtime or workspace equivalence.
use super::*;
use crate::command_receipts::{self, ExecutionNodeKind};
use cuemesh_manifest::TeamWorkflow;
use cuemesh_persist::task_checkpoints::{continuation_context, RuntimeBinding};
use std::path::Path as FsPath;

fn agent_fingerprint(directory: &Directory, agent: &AgentManifest) -> String {
    let gateway = agent
        .entrypoints
        .get("model")
        .and_then(|entry| entry.extra.get("gateway"))
        .and_then(Value::as_str)
        .and_then(|id| directory.team().gateways.iter().find(|g| g.id == id));
    let cwd = agent.entrypoints.get("acp").and_then(entrypoint_cwd);
    let endpoints = agent
        .entrypoints
        .iter()
        .filter_map(|(key, entry)| entrypoint_endpoint(entry).map(|url| (key, url)))
        .collect::<std::collections::BTreeMap<_, _>>();
    // Do not persist manifests, process arguments, prompts or resolved secrets.
    conversations::digest(&json!({
        "agent":agent.id, "type":agent.agent_type, "provider":agent.provider,
        "entrypoints":agent.entrypoints, "gateway":gateway, "model":agent.model,
        "skills":agent.skills, "mcp":agent.mcp_servers, "capabilities":agent.capabilities,
        "cwd":cwd, "endpoints":endpoints,
    }))
}

async fn check_available(
    state: &AppState,
    directory: &Directory,
    agent: &AgentManifest,
) -> Result<(), ServerError> {
    if agent.enabled == Some(false) {
        return Err(ServerError::Conflict("checkpoint agent is disabled".into()));
    }
    if agent.agent_type != AgentType::DccMcp {
        let protocol = if model_api::is_model_api_agent(agent) {
            "model"
        } else {
            "acp"
        };
        let discovery = local_runtime_discovery(state, false).await;
        let available = agent.entrypoints.get(protocol).is_some_and(|entry| {
            entrypoint_availability(state, directory, discovery.as_ref(), agent, protocol, entry)
                .available
        });
        if !available {
            return Err(ServerError::Conflict(
                "checkpoint runtime is unavailable".into(),
            ));
        }
    }
    Ok(())
}

fn canonical_cwd(task: &TaskRecord) -> Option<std::path::PathBuf> {
    task.execution_dir
        .as_deref()
        .map(FsPath::new)
        .and_then(|dir| dir.canonicalize().ok())
}

async fn validate_prompt_target(state: &AppState, task: &TaskRecord) -> Result<(), ServerError> {
    let checkpoint = state
        .store
        .rewind_origin(&task.id)
        .await?
        .ok_or_else(|| ServerError::Conflict("missing rewind binding".into()))?;
    let session_id = task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::Conflict("missing rewind session".into()))?;
    let session = ensure_session(state, session_id).await?;
    if session.agent_id != task.agent_id || task.agent_id != checkpoint.agent_id {
        return Err(ServerError::Conflict(
            "checkpoint session runtime changed".into(),
        ));
    }
    if task
        .context
        .as_ref()
        .is_some_and(|c| !c["external_resume"].is_null())
    {
        return Err(ServerError::Conflict(
            "a provider-native session cannot be rewound".into(),
        ));
    }
    integrations::check_task_target(state, task)?;
    // Exercise the same admission checks as a new turn. No commit or prompt:
    // this validates open session, runtime policy, options/skills, images,
    // synchronization home, DCC locks and live skill grants.
    let prepared = conversations::prepare_turn(
        state,
        &session,
        TurnRequest {
            content: &task.prompt,
            context: task.context.clone(),
            source: &task.source,
            key: None,
            thread_id: task.thread_id.clone(),
            max_attempts: task.max_attempts,
            run_after: None,
            runtime_fallback: None,
            options: task
                .options_json
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?
                .unwrap_or_default(),
        },
        &Default::default(),
    )
    .await?;
    let matches_workspace = match (&prepared.task.execution_dir, &task.execution_dir) {
        (Some(a), Some(b)) => {
            a == b || crate::worktree_reclaim::same_path(FsPath::new(a), FsPath::new(b))
        }
        (None, None) => true,
        _ => false,
    };
    if !matches_workspace
        || task
            .execution_dir
            .as_deref()
            .is_some_and(|p| !FsPath::new(p).is_dir())
    {
        return Err(ServerError::Conflict(
            "checkpoint workspace is missing or changed".into(),
        ));
    }
    if let Some(workspace) = checkpoint.workspace_ref {
        if let Some(base) = workspace["base_commit"].as_str() {
            let checkout = workspace["checkout"]
                .as_str()
                .map(std::path::PathBuf::from)
                .ok_or_else(|| ServerError::Conflict("missing checkpoint checkout".into()))?;
            let head = tokio::task::spawn_blocking(move || task_workspace::base_commit(&checkout))
                .await
                .map_err(|_| {
                    ServerError::Unavailable("cannot verify checkpoint checkout".into())
                })?;
            if head.as_deref() != Some(base) {
                return Err(ServerError::Conflict(
                    "checkout moved since the checkpoint".into(),
                ));
            }
        }
    }
    dcc_context::verify_run_host(state, task).await?;
    Ok(())
}

pub(crate) async fn prepare_prompt(
    state: &AppState,
    task: &TaskRecord,
    directory: &Directory,
    agent: &AgentManifest,
) -> Result<(), ServerError> {
    let Some(session) = task.session_id.as_deref() else {
        return Ok(());
    };
    let rewound = is_rewind(task);
    if rewound {
        check_available(state, directory, agent).await?;
        validate_prompt_target(state, task).await?;
    }
    let (_, policy) = runtime_policy::load_record(state.store.as_ref(), session).await?;
    let configured = policy.as_ref().and_then(|p| p.configured.as_ref());
    let node = if let Some(entry) = agent.entrypoints.get("acp") {
        let node = command_receipts::execution_node_for_turn_with_sandbox(
            entry,
            task.options_json.as_deref(),
            configured.and_then(|p| p.sandbox.as_deref()),
        );
        if rewound && node.kind == ExecutionNodeKind::Unknown {
            return Err(ServerError::Conflict(
                "checkpoint execution node is unavailable".into(),
            ));
        }
        json!(node)
    } else {
        json!({"kind":"model-api","id":agent.id})
    };
    let fingerprint = conversations::digest(&json!({
        "agent":agent_fingerprint(directory,agent),
        "account":state.scope.account_id,"mode":state.mode,
        "options":task.options_json,"policy":configured,
        "prompt":task.prompt,"context":continuation_context(task.context.clone()),
        "source":task.source,"thread":task.thread_id,
        "directory":task.execution_dir, "canonical":canonical_cwd(task),
    }));
    state
        .store
        .bind_checkpoint_runtime(
            task,
            &now(),
            RuntimeBinding {
                fingerprint,
                execution_node: node,
            },
        )
        .await?;
    Ok(())
}

pub(crate) async fn prepare_team(
    state: &AppState,
    task: &TaskRecord,
    workflow: &TeamWorkflow,
    instance: &str,
) -> Result<(), ServerError> {
    let rewound = is_rewind(task);
    if rewound {
        let current = workflows::find(state, &workflow.id)?;
        if serde_json::to_value(current)? != serde_json::to_value(workflow)? {
            return Err(ServerError::Conflict(
                "workflow definition changed since checkpoint".into(),
            ));
        }
        workflows::validate(state, current).await?;
        if state
            .dcc_mcp_adapter
            .live_instances()
            .await?
            .iter()
            .filter(|i| i["instance_id"] == instance && i["dcc_type"] == workflow.app)
            .count()
            != 1
        {
            return Err(ServerError::DccTargetChanged);
        }
    }
    let mut agents = std::collections::BTreeMap::new();
    for step in &workflow.steps {
        if agents.contains_key(&step.agent_id) {
            continue;
        }
        let directory = custom_agents::for_agent(state, &step.agent_id).await?;
        let agent = directory.agent(&step.agent_id)?;
        if rewound {
            check_available(state, &directory, agent).await?;
        }
        agents.insert(&step.agent_id, agent_fingerprint(&directory, agent));
    }
    let fingerprint = conversations::digest(&json!({
        "agents":agents, "account":state.scope.account_id, "mode":state.mode,
        "context":continuation_context(task.context.clone()), "instance":instance,
        "source":task.source, "options":task.options_json,
    }));
    state
        .store
        .bind_checkpoint_runtime(
            task,
            &now(),
            RuntimeBinding {
                fingerprint,
                execution_node: json!({"kind":"dcc","app":workflow.app,"id":instance}),
            },
        )
        .await?;
    Ok(())
}
