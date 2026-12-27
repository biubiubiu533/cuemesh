//! Local state transitions are serialized per call. No registry or share
//! lock is held while waiting for a remote control acknowledgement.
use super::*;
use tokio::sync::{oneshot, watch};

#[derive(Default)]
pub(crate) struct LiveVideoShareTracker {
    pub(crate) current: Option<LiveVideoAccepted>,
    cancel_monitor: Option<oneshot::Sender<()>>,
    stopped: Option<watch::Receiver<Option<bool>>>,
}

impl LiveVideoShareTracker {
    pub(crate) fn new(current: Option<LiveVideoAccepted>) -> Self {
        Self {
            current,
            ..Self::default()
        }
    }

    pub(crate) fn snapshot(&self) -> Option<LiveVideoAccepted> {
        self.current.clone()
    }

    pub(crate) fn current_active_or_paused(&self) -> Option<&LiveVideoAccepted> {
        self.current.as_ref().filter(|v| {
            matches!(
                v.state,
                LiveVideoShareState::Active | LiveVideoShareState::Paused
            )
        })
    }

    pub(crate) fn is_closed(&self, share_id: &str, generation: u64) -> bool {
        self.current.as_ref().is_some_and(|v| {
            v.share_id == share_id
                && v.generation == generation
                && v.state == LiveVideoShareState::Stopped
        })
    }
}

fn binding_mismatch() -> LiveCallError {
    LiveCallError::LiveVideoBindingMismatch(
        "liveVideo shareId or generation does not match this call".into(),
    )
}

fn binding_closed() -> LiveCallError {
    LiveCallError::LiveVideoBindingExpired("liveVideo share binding is already closed".into())
}

fn receipt(
    call: &ActiveCall,
    binding: &LiveVideoAccepted,
    reason: &str,
    peer_acked: bool,
) -> Value {
    json!({
        "callId": call.call_id,
        "sessionId": call.session_id,
        "version": binding.version,
        "mode": binding.mode,
        "codec": binding.codec,
        "shareId": binding.share_id,
        "generation": binding.generation,
        "provider": binding.provider,
        "transport": binding.transport,
        "state": binding.state,
        "direction": binding.direction,
        "reason": reason,
        "generationInvalidated": binding.state == LiveVideoShareState::Stopped,
        "ackMode": if peer_acked { "peer_ack" } else { "local_fenced" },
    })
}

fn acknowledged(mut payload: Value, duplicate: bool) -> Value {
    payload["accepted"] = json!(true);
    payload["acknowledged"] = json!(true);
    payload["duplicate"] = json!(duplicate);
    if duplicate {
        payload["ignored"] = json!(true);
    }
    payload
}

async fn finalize_stop(
    call: Arc<ActiveCall>,
    binding: LiveVideoAccepted,
    done: watch::Sender<Option<bool>>,
) {
    let reason = binding.stopped_reason.as_deref().unwrap_or("stopped");
    let acked = timeout(
        VIDEO_CONTROL_ACK_TIMEOUT,
        call.upstream
            .stop_video(binding.share_id.clone(), binding.generation, reason.into()),
    )
    .await
    .unwrap_or(false);
    call.emit(
        "live.video.stopped",
        receipt(&call, &binding, reason, acked),
    )
    .await;
    done.send_replace(Some(acked));
}

/// Fence before any network work. A dropped HTTP request cannot cancel the
/// one stop attempt or consume the only stopped event. Hang-up waits for that
/// event before publishing live.closed, even when a PATCH initiated the stop.
async fn stop_binding(
    call: &Arc<ActiveCall>,
    expected: Option<(&str, u64)>,
    reason: &str,
) -> Option<Value> {
    let (binding, duplicate, mut done) = {
        let mut tracker = call.video.lock().await;
        let current = tracker.current.as_mut()?;
        if current.state == LiveVideoShareState::Inactive
            || expected.is_some_and(|(id, generation)| {
                current.share_id != id || current.generation != generation
            })
        {
            return None;
        }
        if current.state == LiveVideoShareState::Stopped {
            (current.clone(), true, tracker.stopped.clone()?)
        } else {
            current.state = LiveVideoShareState::Stopped;
            current.direction = "none".into();
            current.stopped_reason = Some(reason.into());
            let binding = current.clone();
            tracker.cancel_monitor.take();
            let (tx, rx) = watch::channel(None);
            tracker.stopped = Some(rx.clone());
            tokio::spawn(finalize_stop(call.clone(), binding.clone(), tx));
            (binding, false, rx)
        }
    };
    if !duplicate || expected.is_none() {
        let _ = done.wait_for(Option::is_some).await;
    }
    let acked = done.borrow().unwrap_or(false);
    let reason = binding.stopped_reason.as_deref().unwrap_or(reason);
    Some(acknowledged(
        receipt(call, &binding, reason, acked),
        duplicate,
    ))
}

pub(crate) async fn retire_share(call: &Arc<ActiveCall>, reason: &str) {
    stop_binding(call, None, reason).await;
}

async fn pause_binding(
    call: &Arc<ActiveCall>,
    share_id: &str,
    generation: u64,
    reason: &str,
    from_peer: bool,
) -> Result<Value, LiveCallError> {
    {
        let mut tracker = call.video.lock().await;
        if tracker.is_closed(share_id, generation) {
            return Err(binding_closed());
        }
        let current = tracker
            .current
            .as_mut()
            .filter(|v| {
                v.share_id == share_id
                    && v.generation == generation
                    && v.state != LiveVideoShareState::Inactive
            })
            .ok_or_else(binding_mismatch)?;
        if current.state == LiveVideoShareState::Paused {
            return Ok(acknowledged(receipt(call, current, reason, false), true));
        }
        current.state = LiveVideoShareState::Paused;
    }
    let acked = from_peer
        || timeout(
            VIDEO_CONTROL_ACK_TIMEOUT,
            call.upstream.pause_video(share_id.into(), generation),
        )
        .await
        .unwrap_or(false);
    let tracker = call.video.lock().await;
    let current = tracker
        .current
        .as_ref()
        .filter(|v| v.state == LiveVideoShareState::Paused)
        .ok_or_else(binding_closed)?;
    let payload = receipt(call, current, reason, acked);
    call.emit("live.video.paused", payload.clone()).await;
    Ok(acknowledged(payload, false))
}

pub(crate) async fn control(
    call: &Arc<ActiveCall>,
    command: LiveVideoControlRequest,
) -> Result<Value, LiveCallError> {
    let reason = command
        .reason
        .as_deref()
        .unwrap_or(command.action.default_reason());
    if command.action == LiveVideoControlAction::Pause {
        // As with stop, the HTTP caller does not own the peer operation or
        // the only notification to other subscribers.
        let call = call.clone();
        let reason = reason.to_owned();
        tokio::spawn(async move {
            pause_binding(&call, &command.share_id, command.generation, &reason, false).await
        })
        .await
        .map_err(|_| LiveCallError::Upstream("video pause was interrupted".into()))?
    } else {
        stop_binding(call, Some((&command.share_id, command.generation)), reason)
            .await
            .ok_or_else(binding_mismatch)
    }
}

/// Peer fields are untrusted diagnostic data. Only project known events with
/// server-owned state and canonical reasons into the replayable history.
async fn peer_event(call: &Arc<ActiveCall>, event: LiveVideoPeerEvent) {
    match event.event.as_str() {
        "stopped" | "revoked" | "expired" | "disconnected" => {
            stop_binding(
                call,
                Some((&event.share_id, event.generation)),
                &event.event,
            )
            .await;
        }
        "paused" => {
            let _ =
                pause_binding(call, &event.share_id, event.generation, "peer_paused", true).await;
        }
        "frame_ready" | "congested" | "recovered" => {
            let tracker = call.video.lock().await;
            if let Some(binding) = tracker.current.as_ref().filter(|v| {
                v.state == LiveVideoShareState::Active
                    && v.share_id == event.share_id
                    && v.generation == event.generation
            }) {
                call.emit(
                    "live.video.state",
                    json!({
                        "callId": call.call_id,
                        "sessionId": call.session_id,
                        "shareId": binding.share_id,
                        "generation": binding.generation,
                        "event": event.event,
                        "state": binding.state,
                    }),
                )
                .await;
            }
        }
        _ => {}
    }
}

/// The timer and optional event stream share one short-lived task. A closed
/// event stream means disconnect, whereas an adapter without a stream still
/// has a deadline. Neither case keeps a retired call or registry alive.
pub(crate) async fn monitor(
    call: &Arc<ActiveCall>,
    mut events: Option<mpsc::UnboundedReceiver<LiveVideoPeerEvent>>,
) {
    let mut tracker = call.video.lock().await;
    let Some(expiry) = tracker
        .current_active_or_paused()
        .and_then(|v| v.expires_at_ms)
    else {
        return;
    };
    let remaining = expiry.saturating_sub(Utc::now().timestamp_millis()).max(0);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(remaining as u64);
    let (cancel, mut cancelled) = oneshot::channel();
    tracker.cancel_monitor = Some(cancel);
    let weak = Arc::downgrade(call);
    tokio::spawn(async move {
        loop {
            let event = tokio::select! {
                biased;
                _ = &mut cancelled => return,
                _ = tokio::time::sleep_until(deadline) => {
                    if let Some(call) = weak.upgrade() {
                        retire_share(&call, "expired").await;
                    }
                    return;
                }
                event = async {
                    match &mut events {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => event,
            };
            let Some(call) = weak.upgrade() else { return };
            let Some(event) = event else {
                retire_share(&call, "disconnected").await;
                return;
            };
            peer_event(&call, event).await;
        }
    });
}
