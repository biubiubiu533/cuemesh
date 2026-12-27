//! Optional DCC Buddy host boundary. Only the service operator selects a
//! loopback peer. No model input can supply an endpoint, grant or executable.
use super::*;
use serde::de::DeserializeOwned;

mod application;
mod skills;
pub(crate) use application::application;
pub(crate) use skills::{decide, install};

#[derive(Clone)]
pub(crate) struct BuddyHost {
    client: reqwest::Client,
    address: SocketAddr,
}

impl BuddyHost {
    pub(crate) fn configured() -> Result<Option<Self>, AdapterError> {
        let Some(address) = std::env::var_os("CUEMESH_DCC_BUDDY_AUTOMATION_ADDR") else {
            return Ok(None);
        };
        let address = address
            .to_str()
            .and_then(|raw| raw.parse::<SocketAddr>().ok())
            .ok_or_else(|| AdapterError::Failed("invalid DCC Buddy automation address".into()))?;
        Self::new(address).map(Some)
    }

    pub(crate) fn new(address: SocketAddr) -> Result<Self, AdapterError> {
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err(AdapterError::Failed(
                "DCC Buddy automation requires a loopback address".into(),
            ));
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_millis(500))
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|_| AdapterError::Failed("cannot configure DCC Buddy transport".into()))?;
        Ok(Self { client, address })
    }

    fn for_owner(state: &AppState) -> Result<&Self, ServerError> {
        if state.account_id != accounts::DEFAULT_ACCOUNT_ID {
            return Err(ServerError::Forbidden);
        }
        state.dcc_buddy.as_ref().ok_or_else(|| {
            ServerError::Unavailable("DCC Buddy automation host is not configured".into())
        })
    }

    async fn exchange<T: DeserializeOwned>(
        &self,
        path: &'static str,
        payload: Value,
    ) -> Result<T, ServerError> {
        let nonce = Uuid::new_v4().to_string();
        let mut response = self
            .client
            .post(format!("http://{}/v1/{path}", self.address))
            .json(&json!({"protocol":"dcc-buddy/automation-v1","nonce":nonce,"request":payload}))
            .send()
            .await
            .map_err(|_| unavailable())?;
        if !response.status().is_success() {
            return Err(unavailable());
        }
        let mut raw = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            if raw.len() + chunk.len() > 32 * 1024 {
                return Err(unverified());
            }
            raw.extend_from_slice(&chunk);
        }
        let mut envelope: Value = serde_json::from_slice(&raw).map_err(|_| unverified())?;
        if envelope["protocol"] != "dcc-buddy/automation-v1" || envelope["nonce"] != nonce {
            return Err(unverified());
        }
        serde_json::from_value(envelope["receipt"].take()).map_err(|_| unverified())
    }
}

fn unavailable() -> ServerError {
    ServerError::Unavailable("DCC Buddy host did not return a status receipt".into())
}

fn unverified() -> ServerError {
    ServerError::BadGateway("DCC Buddy receipt did not match the requested operation".into())
}

fn label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 96
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
        && !value.contains("..")
}

fn operation_id(task: &str, kind: &str, key: &str) -> String {
    format!("act_{}", conversations::digest(&json!([task, kind, key])))
}

async fn transition(
    state: &AppState,
    action: &Action,
    next: ActionState,
    result: &str,
    evidence: Option<String>,
) -> Result<Action, ServerError> {
    let change = ActionChange {
        id: action.id.clone(),
        expected: action.state,
        state: next,
        result: bounded_text(state, result, 512)?,
        evidence,
    };
    let updated = state.store.change_action(change).await?;
    if let Some(task) = state.store.task_for_run(&updated.run_id).await? {
        live_call::reconnect::report_action(
            state,
            &task.session_id,
            &updated.run_id,
            json!({
                "id":updated.id,"kind":updated.kind,"state":updated.state,"stage":updated.result,
                "evidence":updated.evidence,
            }),
        )
        .await;
    }
    Ok(updated)
}

/// Bounded read-only checks. A missing reply after dispatch never becomes a
/// failed (retryable) write. Terminal receipts are immutable.
pub(crate) async fn reconcile(state: &AppState, action: Action) -> Result<Action, ServerError> {
    if action.state.terminal() || action.state == ActionState::PendingApproval {
        return Ok(action);
    }
    let host = BuddyHost::for_owner(state)?;
    match action.kind.as_str() {
        "install_skill" => skills::check_status(state, host, &action).await,
        "inspect_application" | "control_application" => {
            application::check_status(state, host, &action).await
        }
        _ => Err(unverified()),
    }
}

async fn uncertain(state: &AppState, action: &Action, reason: &str) -> Result<Action, ServerError> {
    if action.state == ActionState::Uncertain {
        return Ok(action.clone());
    }
    match transition(state, action, ActionState::Uncertain, reason, None).await {
        Err(ServerError::Persist(PersistError::Conflict(_))) => {
            Ok(state.store.user_action(&action.id).await?)
        }
        other => other,
    }
}

async fn stop(state: &AppState, action: &Action) -> Result<Action, ServerError> {
    if action.state.terminal() {
        return Ok(action.clone());
    }
    if action.state == ActionState::PendingApproval {
        return transition(
            state,
            action,
            ActionState::Cancelled,
            "cancelled_before_install",
            None,
        )
        .await;
    }
    let host = BuddyHost::for_owner(state)?;
    let result = timeout(Duration::from_millis(800), async {
        match action.kind.as_str() {
            "install_skill" => skills::cancel(state, host, action).await,
            "inspect_application" | "control_application" => {
                application::stop(state, host, action).await
            }
            _ => Err(unverified()),
        }
    })
    .await;
    match result {
        Ok(Ok(updated)) => Ok(updated),
        _ => uncertain(state, action, "stop_not_confirmed").await,
    }
}

/// A stop fences the run first, then asks the exact peer to stop that action.
/// Cancelling the local wait is never presented as a host acknowledgement.
pub(crate) async fn interrupt_actions(
    state: &AppState,
    run: &TaskRecord,
) -> Result<(), ServerError> {
    let Some(session) = run.session_id.as_deref() else {
        return Ok(());
    };
    let pending = state.store.pending_actions(session).await?;
    for action in pending.iter().filter(|op| op.run_id == run.id) {
        let started = Instant::now();
        let result = stop(state, action).await;
        let outcome = result.as_ref().ok().map(|receipt| receipt.state);
        let stage = match outcome {
            Some(ActionState::Cancelled) => "host_stop_resolved",
            Some(ActionState::Completed) => "action_already_completed",
            Some(ActionState::Failed) => "action_failed",
            _ => "stop_not_confirmed",
        };
        let latency = started.elapsed().as_millis() as u64;
        let timing = json!({
            "run_id": run.id, "stage": stage, "state":outcome,
            "id":action.id,"stopConfirmed":outcome==Some(ActionState::Cancelled),"stopLatencyMs":latency,
        });
        live_call::reconnect::report_action(state, session, &run.id, timing.clone()).await;
        state
            .store
            .append_event(&event(session, "live.action.stop", timing))
            .await?;
    }
    Ok(())
}

/// Transport retirement must not cancel unrelated conversation work, but a
/// live window grant cannot outlast its call.
pub(crate) async fn retire_input(state: &AppState, session: &str, call_id: &str) {
    let Ok(pending) = state.store.pending_actions(session).await else {
        return;
    };
    for action in pending
        .into_iter()
        .filter(|a| a.kind == "control_application")
    {
        let Ok(Some(run)) = state.store.get_task(&action.run_id).await else {
            continue;
        };
        if run
            .context
            .as_ref()
            .and_then(|ctx| ctx.pointer("/attrs/call_id"))
            .and_then(Value::as_str)
            == Some(call_id)
        {
            let _ = stop(state, &action).await;
        }
    }
}
