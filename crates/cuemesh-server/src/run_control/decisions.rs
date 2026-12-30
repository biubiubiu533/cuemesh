//! All human choices retain the existing ACP option classifier, DCC host
//! preflight, slot identity, expiry and attempt checks.
use super::*;

fn status(decision: &str) -> Result<&'static str, ServerError> {
    match decision {
        "allow" => Ok("approved"),
        "deny" => Ok("denied"),
        _ => Err(ServerError::InvalidRequest(
            "decision must be allow or deny".into(),
        )),
    }
}

pub(super) async fn apply(
    state: &AppState,
    control: Control,
    d: Decision,
) -> Result<Value, ServerError> {
    identifier(&d.approval_id, "approval_id")?;
    if let Some(option) = &d.option_id {
        identifier(option, "option_id")?;
    }
    let new_status = d.decision.as_deref().map(status).transpose()?;
    let pending = &state.pending_run_approvals;
    if let Some(prepared) = pending
        .prepare_decision_with_value(
            state,
            &control.run_id,
            &d.approval_id,
            d.option_id.as_deref(),
            d.decision.as_deref(),
            d.value.as_deref(),
            d.card_session.as_deref(),
            &control.source,
            &control.actor,
        )
        .await?
    {
        return pending.commit_control(state, prepared, control).await;
    }
    let effect = match state.store.get_approval(&d.approval_id).await? {
        Some(mut approval) if approval.run_id.as_ref() == Some(&control.run_id) => {
            if d.option_id.is_some() || d.value.is_some() {
                return Err(ServerError::InvalidRequest(
                    "durable approval requires a decision only".into(),
                ));
            }
            approval.status = new_status
                .ok_or_else(|| ServerError::InvalidRequest("decision required".into()))?
                .into();
            Effect::Approval(approval)
        }
        _ => Effect::Refuse("approval_not_pending"),
    };
    Ok(state.store.apply_control(control, effect).await?.receipt)
}

/// Voice has already checked the principal, risk policy and original live call.
/// It must still commit under that call's admission lock after verification.
pub(crate) async fn resolve_prepared(
    state: &AppState,
    run: &str,
    actor: String,
    source: &str,
    decision: Decision,
    prepared: run_approvals::PreparedApproval,
) -> Result<Value, ServerError> {
    let signal = Signal::ApprovalDecision(decision);
    let control = envelope(state, run, actor, source, None, &signal)?;
    commit_prepared(state, control, prepared).await
}

pub(crate) async fn commit_prepared(
    state: &AppState,
    control: Control,
    prepared: run_approvals::PreparedApproval,
) -> Result<Value, ServerError> {
    let _turn = state
        .pending_run_approvals
        .controls()
        .enter(&control.run_id)
        .await;
    if let Some(receipt) = state.store.control_receipt(&control).await? {
        return Ok(receipt);
    }
    state
        .pending_run_approvals
        .commit_control(state, prepared, control)
        .await
}

/// Standalone PolicyGuard checks without a run retain the original path.
pub(crate) async fn decide_durable(
    state: &AppState,
    caller: Caller<'_>,
    id: &str,
    decision: &str,
    key: Option<&str>,
) -> Result<ApprovalRecord, ServerError> {
    let actor = caller.approver(state)?;
    let new_status = status(decision)?;
    let mut approval = state
        .store
        .get_approval(id)
        .await?
        .ok_or_else(|| ServerError::NotFound(id.into()))?;
    if let Some(run) = approval.run_id.as_deref() {
        let receipt = submit(
            state,
            run,
            caller,
            key,
            Signal::ApprovalDecision(Decision {
                card_session: None,
                approval_id: id.into(),
                decision: Some(decision.into()),
                option_id: None,
                value: None,
            }),
        )
        .await?;
        if receipt["outcome"] != new_status {
            return Err(ServerError::Conflict(
                "run or approval is no longer pending".into(),
            ));
        }
        return state
            .store
            .get_approval(id)
            .await?
            .ok_or_else(|| ServerError::NotFound(id.into()));
    }
    if approval.status != "pending" {
        return Err(ServerError::InvalidRequest(
            "approval is already decided".into(),
        ));
    }
    approval.status = new_status.into();
    approval.decided_at = Some(now());
    approval.decided_by = Some(actor);
    if !state.store.decide_pending_approval(&approval).await? {
        return Err(ServerError::Conflict("approval already decided".into()));
    }
    Ok(approval)
}
