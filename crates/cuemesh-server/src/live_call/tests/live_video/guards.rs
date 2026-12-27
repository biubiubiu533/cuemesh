//! Additional admission checks exercised at the public live routes.
use super::*;

pub(super) fn frame_ack(req: &video::LiveVideoNegotiation) -> video::LiveVideoAccepted {
    video::LiveVideoAccepted {
        version: req.version,
        call_id: req.call_id.clone(),
        mode: req.mode,
        provider: "openai".into(),
        transport: req.transport.clone(),
        codec: Some(req.codec.clone()),
        share_id: req.share_id.clone(),
        generation: req.generation,
        state: video::LiveVideoShareState::Active,
        direction: "frames".into(),
        limits: Some(req.limits.clone()),
        negotiated_at_ms: None,
        expires_at_ms: req.expires_at_ms,
        stopped_reason: None,
    }
}

pub(super) fn video_offer() -> Value {
    let requests: Value = serde_json::from_str(REQ_FIXTURE).unwrap();
    requests["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["id"] == "webrtc_video_h264_offer")
        .unwrap()["request"]
        .clone()
}

fn peer_with_answer(answer: &str) -> Arc<ControlledPeerBackend> {
    ControlledPeerBackend::new(load_caps_profile("webrtc_h264_verified"), "openai", answer)
}

async fn check_rejected(
    peer: Arc<ControlledPeerBackend>,
    offer: Value,
    expected_code: &str,
    negotiated: bool,
) {
    let state = test_state(peer.clone()).await;
    let app = router(state.clone());
    let (status, body, raw) = send_json(&app, "POST", "/api/v1/live/sessions", Some(offer)).await;
    assert!(
        status.is_client_error(),
        "expected {expected_code}, got {status}"
    );
    assert_eq!(body["code"], expected_code);
    assert!(!raw.contains("ice-pwd"));
    assert!(!raw.contains("m=video"));
    assert!(body.get("liveVideo").is_none());
    assert_eq!(
        peer.captured_requests.lock().await.len(),
        usize::from(negotiated)
    );
    assert_eq!(peer.stopped.load(Ordering::SeqCst), negotiated);
    assert!(state.live_calls.active_session_ids().await.is_empty());
    assert!(state.store.list_tasks().await.unwrap().is_empty());
}

#[tokio::test]
async fn malformed_parameters_and_already_disconnected_peers_never_become_active() {
    for bad in [
        "packetization-mode=8",
        "profile-level-id=not-a-profile",
        "level-asymmetry-allowed=9",
        "packetization-mode=1;packetization-mode=0",
    ] {
        let mut offer = video_offer();
        offer["sdp"] = json!(format!("{OFFER_SDP_H264}a=fmtp:96 {bad}\r\n"));
        check_rejected(
            peer_with_answer(ANSWER_SDP_H264_RECV),
            offer,
            "live_video_codec_mismatch",
            false,
        )
        .await;
    }
    let (tx, rx) = mpsc::unbounded_channel();
    drop(tx);
    let peer = Arc::new(ControlledPeerBackend::h264().with_video_events(rx));
    check_rejected(peer, video_offer(), "live_video_rejected", true).await;
}

#[tokio::test]
async fn legacy_or_none_cannot_forward_a_sending_video_track() {
    for mode in [
        Value::Null,
        json!({
            "version": 1, "mode": "none", "shareId": "audio", "generation": 1
        }),
    ] {
        let mut offer = json!({"sdp": OFFER_SDP_H264});
        if !mode.is_null() {
            offer["liveVideo"] = mode;
        }
        check_rejected(
            peer_with_answer(ANSWER_SDP_H264_RECV),
            offer,
            "live_video_invalid_request",
            false,
        )
        .await;
    }
}

#[tokio::test]
async fn web_rtc_requires_matching_transport_and_positive_limits() {
    for invalid_transport in [true, false] {
        let mut caps = load_caps_profile("webrtc_h264_verified").unwrap();
        let capability = &mut caps.capabilities[0];
        if invalid_transport {
            capability.transport = "websocket".into();
        } else {
            capability.limits.as_mut().unwrap().max_share_duration_sec = 0;
        }
        let backend = ControlledPeerBackend::new(Some(caps), "openai", ANSWER_SDP_H264_RECV);
        let app = router(test_state(backend.clone()).await);
        let (_, cfg, _) = send_json(&app, "GET", "/api/v1/live/config", None).await;
        let entry = &cfg["liveVideoV1"]["capabilities"][0];
        assert_eq!(entry["verified"], false);
        assert_eq!(entry["mode"], "none");
        assert!(!entry["unavailableReasons"].as_array().unwrap().is_empty());
        check_rejected(backend, video_offer(), "live_video_unsupported", false).await;
    }
}

#[tokio::test]
async fn answer_must_select_the_offered_video_section_and_rtp_mapping() {
    let bad_answers = [
        (ANSWER_SDP_H264_RECV.replace("96", "107"), "live_video_codec_mismatch"),
        (ANSWER_SDP_H264_RECV.replace("H264/90000", "H264/8000"), "live_video_codec_mismatch"),
        (ANSWER_SDP_H264_RECV.replace("SAVPF 96", "SAVPF"), "live_video_codec_mismatch"),
        (format!("{ANSWER_SDP_H264_RECV}a=rtpmap:96 VP8/90000\r\n"), "live_video_codec_mismatch"),
        (format!("{ANSWER_SDP_H264_RECV}a=inactive\r\na=recvonly\r\n"), "live_video_rejected"),
        (format!("{ANSWER_SDP_H264_RECV}m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=recvonly\r\na=rtpmap:96 H264/90000\r\n"), "live_video_rejected"),
        (ANSWER_SDP_H264_RECV.replace("UDP/TLS/RTP/SAVPF 96", "RTP/AVP 96"), "live_video_rejected"),
    ];
    for (answer, code) in bad_answers {
        check_rejected(peer_with_answer(&answer), video_offer(), code, true).await;
    }

    let mut offer = video_offer();
    offer["sdp"] = json!(format!("{OFFER_SDP_H264}a=mid:window\r\na=fmtp:96 packetization-mode=1;profile-level-id=42e01f\r\n"));
    let wrong_mid = format!("{ANSWER_SDP_H264_RECV}a=mid:other\r\na=fmtp:96 packetization-mode=1;profile-level-id=42e01f\r\n");
    check_rejected(
        peer_with_answer(&wrong_mid),
        offer.clone(),
        "live_video_rejected",
        true,
    )
    .await;
    let incompatible = wrong_mid
        .replace("other", "window")
        .replace("mode=1", "mode=0");
    check_rejected(
        peer_with_answer(&incompatible),
        offer,
        "live_video_codec_mismatch",
        true,
    )
    .await;
}

#[tokio::test]
async fn audio_acceptance_is_not_a_frame_channel_acknowledgement() {
    let requests: Value = serde_json::from_str(REQ_FIXTURE).unwrap();
    let request = requests["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["id"] == "image_frames_jpeg_offer")
        .unwrap()["request"]
        .clone();
    let peer = ControlledPeerBackend::new(
        load_caps_profile("image_frames_only_verified"),
        "openai",
        request["sdp"].as_str().unwrap(),
    );
    check_rejected(peer, request, "live_video_rejected", true).await;
}

#[tokio::test]
async fn negotiated_duration_is_bounded_and_expiry_retires_only_video() {
    let mut caps = load_caps_profile("webrtc_h264_verified").unwrap();
    caps.capabilities[0]
        .limits
        .as_mut()
        .unwrap()
        .max_share_duration_sec = 30;
    let peer = ControlledPeerBackend::new(Some(caps), "openai", ANSWER_SDP_H264_RECV);
    let state = test_state(peer.clone()).await;
    let app = router(state.clone());
    let mut offer = video_offer();
    offer["liveVideo"]["expiresAtMs"] = json!(Utc::now().timestamp_millis() + 300_000);
    let (status, body, _) = send_json(&app, "POST", "/api/v1/live/sessions", Some(offer)).await;
    assert_eq!(status, StatusCode::OK);
    let binding = &body["liveVideo"];
    let expires = binding["expiresAtMs"].as_i64().unwrap();
    let started = binding["negotiatedAtMs"].as_i64().unwrap();
    assert!(expires > started && expires - started <= 30_000);
    let call_id = body["callId"].as_str().unwrap();
    let call = state.live_calls.calls.lock().await[call_id].clone();
    let mut rx = call.events_tx.subscribe();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    let event = timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.event, "live.video.stopped");
    assert_eq!(event.data["reason"], "expired");
    assert_eq!(event.data["sessionId"], body["sessionId"]);
    assert_eq!(event.data["generationInvalidated"], true);
    let path = format!("/api/v1/live/sessions/{call_id}");
    let (_, view, _) = send_json(&app, "GET", &path, None).await;
    assert_eq!(view["liveVideo"]["state"], "stopped");
    assert_eq!(peer.video_stop_calls.load(Ordering::SeqCst), 1);
    assert!(!peer.stopped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn verify_the_adapter_receipt_and_use_its_stricter_effective_limits() {
    fn ack(req: &video::LiveVideoNegotiation) -> video::LiveVideoAccepted {
        let mut echo = frame_ack(req);
        echo.direction = "recvonly".into();
        echo.limits.as_mut().unwrap().max_fps = 4;
        echo
    }

    let mut backend = ControlledPeerBackend::h264();
    backend.echo = Some(ack);
    let app = router(test_state(Arc::new(backend)).await);
    let (status, answer, _) =
        send_json(&app, "POST", "/api/v1/live/sessions", Some(video_offer())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer["liveVideo"]["limits"]["maxFps"], 4);

    type Echo = fn(&video::LiveVideoNegotiation) -> video::LiveVideoAccepted;
    let invalid: [Echo; 4] = [
        |req| video::LiveVideoAccepted {
            call_id: "foreign".into(),
            ..ack(req)
        },
        |req| video::LiveVideoAccepted {
            transport: "websocket".into(),
            ..ack(req)
        },
        |req| video::LiveVideoAccepted {
            direction: "inactive".into(),
            ..ack(req)
        },
        |req| {
            let mut echo = ack(req);
            echo.limits.as_mut().unwrap().max_width += 1;
            echo
        },
    ];
    for echo in invalid {
        let mut backend = ControlledPeerBackend::h264();
        backend.echo = Some(echo);
        check_rejected(
            Arc::new(backend),
            video_offer(),
            "live_video_rejected",
            true,
        )
        .await;
    }
    let mut backend = ControlledPeerBackend::h264();
    backend.echo = Some(|req| video::LiveVideoAccepted {
        expires_at_ms: Some(1),
        ..ack(req)
    });
    check_rejected(
        Arc::new(backend),
        video_offer(),
        "live_video_binding_expired",
        true,
    )
    .await;
}

#[tokio::test]
async fn disabled_video_sections_preserve_audio_without_enabling_an_unexpected_answer() {
    for dir in ["inactive", "recvonly"] {
        let offer = json!({"sdp": OFFER_SDP_H264.replace("a=sendonly", &format!("a={dir}"))});
        let answer = ANSWER_SDP_H264_RECV.replace("a=recvonly", "a=inactive");
        let app = router(test_state(peer_with_answer(&answer)).await);
        let (status, response, _) =
            send_json(&app, "POST", "/api/v1/live/sessions", Some(offer.clone())).await;
        assert_eq!(status, StatusCode::OK);
        assert!(response.get("liveVideo").is_none());
        check_rejected(
            peer_with_answer(ANSWER_SDP_H264_RECV),
            offer,
            "live_video_rejected",
            true,
        )
        .await;
    }
}

#[tokio::test]
async fn offer_and_answer_must_agree_even_with_multiple_payloads_and_repair_codecs() {
    let mut request = video_offer();
    let fmtp = "a=mid:window\r\na=fmtp:96 profile-level-id=42e01f;packetization-mode=1\r\na=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\n";
    let offer = OFFER_SDP_H264.replace("SAVPF 96", "SAVPF 98 96 97");
    request["sdp"] = json!(format!("{offer}{fmtp}a=rtpmap:98 VP8/90000\r\n"));
    let answer = format!(
        "{}{fmtp}",
        ANSWER_SDP_H264_RECV.replace("SAVPF 96", "SAVPF 96 97")
    );
    let app = router(test_state(peer_with_answer(&answer)).await);
    let (status, response, _) =
        send_json(&app, "POST", "/api/v1/live/sessions", Some(request.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["liveVideo"]["codec"], "H264");

    for bad in [
        answer.replace("42e01f", "64001f"),
        answer.replace("42e01f", "42e020"),
        answer.replace("H264/90000", "VP8/90000"),
        format!(
            "{}a=rtpmap:98 VP8/90000\r\n",
            answer.replace("SAVPF 96 97", "SAVPF 98 96 97")
        ),
    ] {
        check_rejected(
            peer_with_answer(&bad),
            request.clone(),
            "live_video_codec_mismatch",
            true,
        )
        .await;
    }
}
