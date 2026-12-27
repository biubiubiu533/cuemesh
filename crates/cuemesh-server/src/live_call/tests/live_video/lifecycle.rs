//! Controlled adapter events and lifetime checks. All waits have an
//! observable barrier so tests do not depend on a scheduler sleep.
use super::*;

fn event(name: &str, generation: u64) -> video::LiveVideoPeerEvent {
    video::LiveVideoPeerEvent {
        share_id: "share_win_01".into(),
        generation,
        event: name.into(),
        state: Some("a=ice-pwd:synthetic-state".into()),
        reason: Some("synthetic diagnostic containing raw SDP".into()),
    }
}

async fn next_event(rx: &mut broadcast::Receiver<LiveEvent>, name: &str) -> LiveEvent {
    let event = timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.event, name);
    assert_eq!(event.data["shareId"], "share_win_01");
    assert_eq!(event.data["generation"], 1);
    event
}

#[tokio::test]
async fn peer_reports_cannot_leak_diagnostics_or_reactivate_a_paused_share() {
    let (tx, rx) = mpsc::unbounded_channel();
    let backend = Arc::new(ControlledPeerBackend::h264().with_video_events(rx));
    let state = test_state(backend.clone()).await;
    let app = router(state.clone());
    let (_, answer, _) = send_json(
        &app,
        "POST",
        "/api/v1/live/sessions",
        Some(guards::video_offer()),
    )
    .await;
    let id = answer["callId"].as_str().unwrap();
    let call = state.live_calls.calls.lock().await[id].clone();
    let mut events = call.events_tx.subscribe();
    tx.send(event("revoked", 2)).unwrap();
    tx.send(event("paused", 2)).unwrap();
    tx.send(event("a=ice-pwd:synthetic-event", 1)).unwrap();
    tx.send(event("congested", 1)).unwrap();
    let congested = next_event(&mut events, "live.video.state").await;
    assert_eq!(congested.data["event"], "congested");
    assert_eq!(congested.data["state"], "active");
    tx.send(event("paused", 1)).unwrap();
    tx.send(event("frame_ready", 1)).unwrap();
    tx.send(event("recovered", 1)).unwrap();
    tx.send(event("revoked", 1)).unwrap();
    let paused = next_event(&mut events, "live.video.paused").await;
    let stopped = next_event(&mut events, "live.video.stopped").await;
    assert!(congested.seq < paused.seq && paused.seq < stopped.seq);
    assert_eq!(stopped.data["reason"], "revoked");
    assert_eq!(stopped.data["sessionId"], answer["sessionId"]);
    assert_eq!(stopped.data["callId"], answer["callId"]);
    assert_eq!(backend.video_stop_calls.load(Ordering::SeqCst), 1);
    assert_eq!(backend.video_pause_calls.load(Ordering::SeqCst), 0);
    let path = format!("/api/v1/live/sessions/{id}");
    let (_, view, raw) = send_json(&app, "GET", &path, None).await;
    assert_eq!(view["liveVideo"]["state"], "stopped");
    assert!(!raw.contains("synthetic") && !raw.contains("ice-pwd"));
    assert!(state.store.list_tasks().await.unwrap().is_empty());
}

#[tokio::test]
async fn peer_event_stream_disconnect_fences_only_its_video_generation() {
    let (tx, rx) = mpsc::unbounded_channel();
    let backend = Arc::new(ControlledPeerBackend::h264().with_video_events(rx));
    let state = test_state(backend.clone()).await;
    let app = router(state.clone());
    let mut request = guards::video_offer();
    let (_, answer, _) =
        send_json(&app, "POST", "/api/v1/live/sessions", Some(request.clone())).await;
    let id = answer["callId"].as_str().unwrap();
    let call = state.live_calls.calls.lock().await[id].clone();
    let mut events = call.events_tx.subscribe();
    drop(tx);
    let stopped = next_event(&mut events, "live.video.stopped").await;
    assert_eq!(stopped.data["reason"], "disconnected");
    assert!(!backend.stopped.load(Ordering::SeqCst));

    request["sessionId"] = answer["sessionId"].clone();
    request["replaceExisting"] = json!(true);
    request["liveVideo"]["generation"] = json!(2);
    let (status, fresh, _) = send_json(&app, "POST", "/api/v1/live/sessions", Some(request)).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(answer["callId"], fresh["callId"]);
    let path = format!(
        "/api/v1/live/sessions/{}",
        fresh["callId"].as_str().unwrap()
    );
    let old = json!({"liveVideo":{
        "action":"stop", "version":1, "shareId":"share_win_01", "generation":1
    }});
    let (status, err, _) = send_json(&app, "PATCH", &path, Some(old)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(err["code"], "live_video_binding_mismatch");
    let (_, current, _) = send_json(&app, "GET", &path, None).await;
    assert_eq!(current["liveVideo"]["generation"], 2);
    assert_eq!(current["liveVideo"]["state"], "active");
    assert_eq!(backend.video_stop_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn accepted_binding_is_not_reusable_after_many_intervening_shares() {
    let backend = ControlledPeerBackend::h264();
    let request = video::parse_video_request(&guards::video_offer()["liveVideo"], 0).unwrap();
    let mut negotiation = video::prepare_offer(
        Some(&request),
        &backend,
        "openai",
        Some("gpt-live-1.2"),
        OFFER_SDP_H264,
        "local_call",
    )
    .unwrap()
    .unwrap();
    let registry = video::BindingRegistry::default();
    for n in 0..80 {
        negotiation.share_id = format!("share_{n}");
        let reservation = registry
            .reserve("same_session", Some(&negotiation))
            .await
            .unwrap()
            .unwrap();
        reservation.commit();
    }
    for n in 0..80 {
        negotiation.share_id = format!("share_{n}");
        assert!(matches!(
            registry.reserve("same_session", Some(&negotiation)).await,
            Err(LiveCallError::LiveVideoBindingExpired(_))
        ));
    }
    // A different session cannot learn or consume this binding's generation.
    assert!(registry
        .reserve("another_session", Some(&negotiation))
        .await
        .is_ok());
    negotiation.generation = 2;
    // Dropping a rejected/uncommitted attempt releases the reservation.
    drop(
        registry
            .reserve("same_session", Some(&negotiation))
            .await
            .unwrap(),
    );
    assert!(registry
        .reserve("same_session", Some(&negotiation))
        .await
        .is_ok());
}
