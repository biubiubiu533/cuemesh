//! Admission is a two-step check. Preflight before replacing a call, then
//! confirm the actual upstream answer before publishing any ready state.
use super::*;

impl LiveVideoLimits {
    pub(super) fn valid(&self) -> bool {
        self.max_width > 0
            && self.max_height > 0
            && self.max_fps > 0
            && self.max_bitrate_kbps > 0
            && self.max_frame_bytes > 0
            && self.max_share_duration_sec > 0
    }

    fn within(&self, advertised: &Self) -> bool {
        self.valid()
            && self.max_width <= advertised.max_width
            && self.max_height <= advertised.max_height
            && self.max_fps <= advertised.max_fps
            && self.max_bitrate_kbps <= advertised.max_bitrate_kbps
            && self.max_frame_bytes <= advertised.max_frame_bytes
            && self.max_share_duration_sec <= advertised.max_share_duration_sec
    }

    fn deadline(&self, requested: Option<i64>, now_ms: i64) -> i64 {
        let limit = now_ms.saturating_add(i64::from(self.max_share_duration_sec) * 1000);
        requested.map_or(limit, |expiry| expiry.min(limit))
    }
}

pub(crate) fn prepare_offer(
    request: Option<&LiveVideoRequest>,
    backend: &dyn LiveCallBackend,
    provider: &str,
    voice_model: Option<&str>,
    sdp: &str,
    call_id: &str,
) -> Result<Option<LiveVideoNegotiation>, LiveCallError> {
    let negotiation = if let Some(req) = request.filter(|v| v.mode != LiveVideoMode::None) {
        let codec = req.codec.as_deref().ok_or_else(|| {
            LiveCallError::LiveVideoCodecRequired("liveVideo.codec is required".into())
        })?;
        let caps = backend.live_video_capabilities();
        let capability = resolve_capability(caps.as_ref(), provider, voice_model, req.mode, codec)?;
        let limits = capability.limits.clone().ok_or_else(|| {
            LiveCallError::LiveVideoUnsupported("liveVideo limits unavailable".into())
        })?;
        let deadline = limits.deadline(req.expires_at_ms, Utc::now().timestamp_millis());
        Some(LiveVideoNegotiation {
            call_id: call_id.to_owned(),
            version: req.version,
            mode: req.mode,
            codec: codec.to_owned(),
            share_id: req.share_id.clone(),
            generation: req.generation,
            transport: capability.transport.clone(),
            limits,
            expires_at_ms: Some(deadline),
        })
    } else {
        None
    };
    sdp::validate_offer(sdp, negotiation.as_ref())?;
    Ok(negotiation)
}

/// Bound in-flight signaling by the same deadline as the eventual share.
/// An expired grant must not be able to wait indefinitely for an answer.
pub(crate) async fn exchange(
    backend: &dyn LiveCallBackend,
    request: NegotiateRequest,
) -> Result<NegotiatedUpstream, LiveCallError> {
    let Some(deadline) = request.live_video.as_ref().and_then(|v| v.expires_at_ms) else {
        return backend.negotiate(request).await;
    };
    let expired = || {
        LiveCallError::LiveVideoBindingExpired(
            "liveVideo binding expired during negotiation".into(),
        )
    };
    let remaining = deadline.saturating_sub(Utc::now().timestamp_millis());
    if remaining <= 0 {
        return Err(expired());
    }
    timeout(
        Duration::from_millis(remaining as u64),
        backend.negotiate(request),
    )
    .await
    .map_err(|_| expired())?
}

fn rejected_echo() -> LiveCallError {
    LiveCallError::LiveVideoRejected(
        "upstream did not confirm the negotiated video binding, mode and limits".into(),
    )
}

pub(crate) fn accept_answer(
    request: Option<&LiveVideoRequest>,
    negotiation: Option<&LiveVideoNegotiation>,
    provider: &str,
    offer: &str,
    upstream: &NegotiatedUpstream,
    call_id: &str,
) -> Result<Option<LiveVideoAccepted>, LiveCallError> {
    if negotiation.is_some() && !upstream.provider.eq_ignore_ascii_case(provider) {
        return Err(LiveCallError::LiveVideoProviderMismatch(
            "refusing live video after a provider switch".into(),
        ));
    }
    if negotiation.is_some()
        && upstream
            .server_video_events
            .as_ref()
            .is_some_and(|rx| rx.is_closed())
    {
        return Err(LiveCallError::LiveVideoRejected(
            "video peer disconnected during negotiation".into(),
        ));
    }
    let direction = sdp::validate_answer(offer, &upstream.answer_sdp, negotiation)?;
    let Some(req) = negotiation else {
        if upstream.live_video.as_ref().is_some_and(|v| {
            v.mode != LiveVideoMode::None || v.state != LiveVideoShareState::Inactive
        }) {
            return Err(rejected_echo());
        }
        return Ok(request.map(|v| LiveVideoAccepted {
            version: v.version,
            mode: LiveVideoMode::None,
            codec: None,
            share_id: v.share_id.clone(),
            generation: v.generation,
            call_id: call_id.into(),
            provider: upstream.provider.clone(),
            transport: "webrtc".into(),
            state: LiveVideoShareState::Inactive,
            direction: "none".into(),
            limits: None,
            negotiated_at_ms: None,
            expires_at_ms: v.expires_at_ms,
            stopped_reason: None,
        }));
    };

    let mut limits = &req.limits;
    let mut deadline = req.expires_at_ms;
    if let Some(echo) = &upstream.live_video {
        if echo.version != req.version
            || echo.call_id != req.call_id
            || echo.mode != req.mode
            || echo.share_id != req.share_id
            || echo.generation != req.generation
            || !echo.provider.eq_ignore_ascii_case(provider)
            || echo.transport != req.transport
            || echo.direction != direction
            || !echo
                .codec
                .as_deref()
                .is_some_and(|c| c.eq_ignore_ascii_case(&req.codec))
            || echo.state != LiveVideoShareState::Active
            || echo.stopped_reason.is_some()
        {
            return Err(rejected_echo());
        }
        if let Some(effective) = &echo.limits {
            if !effective.within(limits) {
                return Err(rejected_echo());
            }
            limits = effective;
        }
        if let Some(expiry) = echo.expires_at_ms {
            deadline = Some(deadline.map_or(expiry, |d| expiry.min(d)));
        }
    } else if req.mode == LiveVideoMode::ImageFrames {
        // SCTP or an audio answer alone cannot prove a frame input protocol.
        return Err(rejected_echo());
    }

    let now_ms = Utc::now().timestamp_millis();
    let expiry = limits.deadline(deadline, now_ms);
    if expiry <= now_ms {
        return Err(LiveCallError::LiveVideoBindingExpired(
            "liveVideo binding expired during negotiation".into(),
        ));
    }
    Ok(Some(LiveVideoAccepted {
        version: req.version,
        mode: req.mode,
        codec: Some(req.codec.clone()),
        share_id: req.share_id.clone(),
        generation: req.generation,
        call_id: call_id.into(),
        provider: upstream.provider.clone(),
        transport: req.transport.clone(),
        state: LiveVideoShareState::Active,
        direction: direction.to_owned(),
        limits: Some(limits.clone()),
        negotiated_at_ms: Some(now_ms),
        expires_at_ms: Some(expiry),
        stopped_reason: None,
    }))
}
