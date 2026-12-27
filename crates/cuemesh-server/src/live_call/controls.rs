//! Controls have no prompt, task or permission to speak through the model.
//! Keep the compact receipt separate so replay cannot act on the next run.
use super::*;
use cuemesh_persist::user_tasks::{ControlEvent, ControlStep};

pub(super) type Reply = (StatusCode, Json<Value>);

pub(super) struct Control {
    event: ControlEvent,
}

impl Control {
    pub fn new(call: &ActiveCall, req: &UtteranceRequest) -> Self {
        Self {
            event: ControlEvent {
                session_id: call.session_id.clone(),
                call_id: call.call_id.clone(),
                event_id: req.utterance_id.clone(),
                digest: reconnect::digest(req),
            },
        }
    }

    pub async fn replay(&self, state: &AppState) -> Result<Option<Reply>, LiveCallError> {
        Ok(state
            .store
            .voice_control(self.event.clone(), ControlStep::Read)
            .await?
            .map(|receipt| (StatusCode::ACCEPTED, Json(receipt))))
    }

    /// Reserve before a model change, approval or stop. If a process dies
    /// between reserve and finish, callers must inspect the affected operation.
    pub async fn apply(
        self,
        state: &AppState,
        call: &ActiveCall,
        kind: &str,
        operation: impl Future<Output = Result<Reply, LiveCallError>>,
    ) -> Result<Reply, LiveCallError> {
        {
            let _guard = call.enter(state).await?;
            if let Some(prior) = state
                .store
                .voice_control(self.event.clone(), ControlStep::Reserve)
                .await?
            {
                return Ok((StatusCode::ACCEPTED, Json(prior)));
            }
        }
        let (status, Json(mut result)) = operation.await?;
        result["control"] = json!(kind);
        state
            .store
            .voice_control(self.event, ControlStep::Finish(result.clone()))
            .await?;
        Ok((status, Json(result)))
    }
}

impl ActiveCall {
    /// Literal acknowledgements are client-managed. They never enter the
    /// provider's appendText/appendSpeech channels or the agent's history.
    pub(super) async fn control_feedback(&self, kind: &str, text: &str) {
        self.emit(
            "live.control.feedback",
            json!({
                "callId":self.call_id,"control":kind,"text":text,
                "transport":"client_managed","yieldOnSpeech":true
            }),
        )
        .await;
    }
}

pub(super) fn kind(req: &UtteranceRequest) -> Option<&'static str> {
    let text = req.text.trim();
    if is_live_cancel_intent(text) {
        Some("stop")
    } else if standalone_approval(text) != VoiceApprovalIntent::Other {
        Some("approval")
    } else if req.user_task.is_none() && is_live_progress_query(text) {
        Some("status")
    } else {
        None
    }
}
