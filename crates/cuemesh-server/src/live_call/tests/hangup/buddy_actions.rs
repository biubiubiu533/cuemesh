//! No desktop, microphone, provider credentials or external services. Exercise
//! real HTTP on the per-turn MCP URL and both sides of the loopback protocol.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Default)]
struct Peer {
    installs: AtomicUsize,
    inspections: AtomicUsize,
    inputs: AtomicUsize,
    stops: AtomicUsize,
    drift: AtomicBool,
    untrusted: AtomicBool,
    unavailable: AtomicBool,
    lose_ack: AtomicBool,
    in_progress: AtomicBool,
    cancelled: AtomicBool,
    invalid_result: AtomicBool,
    changed_window: AtomicBool,
    grants: AtomicUsize,
    invoked: Notify,
    release: Notify,
}

async fn handle(
    State(peer): State<Arc<Peer>>,
    Path((group, method)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    let req = &body["request"];
    let id = &req["action_id"];
    let receipt = match (group.as_str(), method.as_str()) {
        ("skill-manager", "inspect") => {
            if peer.unavailable.load(Ordering::SeqCst) {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            let sent = peer.installs.load(Ordering::SeqCst) > 0;
            let installing = peer.in_progress.load(Ordering::SeqCst);
            let cancelled = peer.cancelled.load(Ordering::SeqCst);
            let installed = sent && !installing && !cancelled;
            let operation = if cancelled {
                "cancelled"
            } else if installed {
                "completed"
            } else if sent {
                "installing"
            } else {
                "not_started"
            };
            json!({"action_id":id,"plan":{"package":req["package"],"agent_id":req["agent_id"],
                "sha256":if peer.drift.load(Ordering::SeqCst){"b".repeat(64)}else{"a".repeat(64)}},
                "trusted_source":!peer.untrusted.load(Ordering::SeqCst),"verified":true,
                "installed":installed,"available_to_agent":installed,"evidence_ref":"manifest-7",
                "operation":operation})
        }
        ("skill-manager", "install") => {
            assert_eq!(req["plan"]["package"]["version"], "1.2.3");
            assert_eq!(req["plan"]["agent_id"], "voxy");
            assert_eq!(req["plan"]["sha256"], "a".repeat(64));
            assert!(req["approval"]["actor"].is_string());
            peer.installs.fetch_add(1, Ordering::SeqCst);
            if peer.lose_ack.load(Ordering::SeqCst) {
                peer.unavailable.store(true, Ordering::SeqCst);
                return StatusCode::BAD_GATEWAY.into_response();
            }
            json!({"action_id":id,"accepted":true,"fingerprint":req["fingerprint"]})
        }
        ("skill-manager", "cancel") => {
            peer.cancelled.store(true, Ordering::SeqCst);
            json!({"action_id":id,"accepted":true,"fingerprint":req["fingerprint"]})
        }
        ("ui-control", "authorization") => {
            let n = peer.grants.fetch_add(1, Ordering::SeqCst);
            let changed = peer.changed_window.load(Ordering::SeqCst) && n % 2 == 1;
            json!({"action_id":id,"run_id":req["run_id"],"call_id":req["call_id"],"session_id":req["session_id"],
              "window":{"provider":"dcc-cua","app":"editor","pid":41,"hwnd":if changed{43}else{42},"runtime_version":"1.0.0"},
              "authorized":true,"operation":req["operation"],"expires_at":(Utc::now()+ChronoDuration::minutes(1)).to_rfc3339()})
        }
        ("ui-control", "inspect" | "act" | "stop") => {
            let inspect = method == "inspect";
            if inspect {
                assert_eq!(req["read_only"], true);
                assert_eq!(req["window"]["hwnd"], 42);
                peer.inspections.fetch_add(1, Ordering::SeqCst);
            } else if method == "act" {
                assert_eq!(req["element_ref"], "btn-1");
                peer.inputs.fetch_add(1, Ordering::SeqCst);
                peer.invoked.notify_one();
                peer.release.notified().await;
            } else {
                peer.stops.fetch_add(1, Ordering::SeqCst);
            }
            json!({"action_id":id,"fingerprint":req["fingerprint"],"binding_digest":req["binding_digest"],
              "verified":!peer.invalid_result.load(Ordering::SeqCst),"state":if inspect{"completed"}else{"cancelled"},"input_stopped":!inspect,
              "read_only":inspect,"summary":"One visible document","evidence_ref":"observation-8"})
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    Json(json!({"protocol":body["protocol"],"nonce":body["nonce"],"receipt":receipt}))
        .into_response()
}

struct Fixture {
    _home: tempfile::TempDir,
    peer: Arc<Peer>,
    server: tokio::task::JoinHandle<()>,
    state: AppState,
    run: TaskRecord,
    call: Arc<ActiveCall>,
    _connection: automation_mcp::Connection,
    url: String,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        let peer = Arc::new(Peer::default());
        let host = Router::new()
            .route("/v1/{group}/{method}", post(handle))
            .with_state(peer.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, host).await.unwrap();
        });
        let (backend, _, _) = StubBackend::ok("v=0\r\n");
        let home = tempfile::tempdir().unwrap();
        let mut state = test_state(backend)
            .await
            .with_personal_directory(home.path().join("personal"));
        state.dcc_buddy = Some(user_tasks::BuddyHost::new(address).unwrap());
        let (session, call_id, call) = open_call(&state).await;
        let run_id = admit_voice_turn(
            &router(state.clone()),
            &call_id,
            "one",
            "Inspect the application",
        )
        .await;
        let run = claim_and_start(&state, &session, &run_id).await;
        let entry = &state.directory.agent("voxy").unwrap().entrypoints["acp"];
        // The local owner claim exposes the Collaboration catalog on the same
        // MCP connection. No hosted provider or machine credential is used.
        let mut owner = state.clone();
        owner.token = Some(Uuid::new_v4().to_string());
        let connection = automation_mcp::Connection::open(&owner, &run, entry)
            .await
            .unwrap()
            .unwrap();
        let args = connection.codex_args().unwrap();
        let raw_url = args
            .iter()
            .find_map(|s| s.split_once(".url=").map(|(_, v)| v))
            .unwrap();
        let url = serde_json::from_str(raw_url).unwrap();
        Self {
            _home: home,
            peer,
            server,
            state,
            run,
            call,
            _connection: connection,
            url,
        }
    }

    async fn rpc(&self, method: &str, params: Value) -> Value {
        let reply = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap()
            .post(&self.url)
            .json(&json!({"jsonrpc":"2.0","method":method,"params":params,"id":1}))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        reply["result"].clone()
    }

    async fn tool(&self, name: &str, args: Value) -> Result<Value, String> {
        let result = self
            .rpc("tools/call", json!({"name":name,"arguments":args}))
            .await;
        let text = result["content"][0]["text"].as_str().unwrap();
        if result["isError"] == true {
            Err(text.to_string())
        } else {
            Ok(serde_json::from_str(text).unwrap())
        }
    }

    async fn decide(
        &self,
        action: &Value,
        fingerprint: &str,
        approve: bool,
    ) -> (StatusCode, Value) {
        let mut state = self.state.clone();
        // An isolated fixture owner. Never consult or send a machine credential.
        let marker = Uuid::new_v4().to_string();
        state.token = Some(marker.clone());
        json_request(
            &router(state),
            "POST",
            &format!(
                "/api/v1/user-actions/{}/decision",
                action["id"].as_str().unwrap()
            ),
            Some(json!({"approve":approve,"fingerprint":fingerprint})),
            &[("x-cuemesh-token", &marker)],
        )
        .await
    }

    async fn replace_call(&self) -> Value {
        let (status, next) = json_request(
            &router(self.state.clone()),
            "POST",
            "/api/v1/live/sessions",
            Some(json!({
                "sdp":"v=0\r\n","sessionId":self.call.session_id,"replaceExisting":true
            })),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{next}");
        next
    }
}

fn requested_skill() -> Value {
    json!({"source":"studio","name":"review","version":"1.2.3","scope":"agent"})
}

#[tokio::test]
async fn live_task_coding_dispatch_uses_only_the_explicit_registered_project() {
    let f = Fixture::new().await;
    let catalog = f.rpc("tools/list", json!({})).await;
    let tools = catalog["tools"].as_array().unwrap();
    for name in [
        "list_collaboration_providers",
        "list_projects",
        "start_coding_thread",
        "read_user_task",
        "install_skill",
    ] {
        assert_eq!(
            tools.iter().filter(|t| t["name"] == name).count(),
            1,
            "{name}"
        );
    }
    let capabilities = f
        .tool("get_effective_capabilities", json!({"refresh":false}))
        .await
        .unwrap();
    for domain in ["coding_threads", "projects", "collaboration", "user_tasks"] {
        assert!(capabilities["domains"][domain].is_object(), "{domain}");
    }
    let project = f
        .tool("create_project", json!({"name":"First","select":false}))
        .await
        .unwrap();
    let active = f
        .tool("create_project", json!({"name":"Second","select":true}))
        .await
        .unwrap();
    let selected = &project["project"]["id"];
    let other = &active["project"]["id"];
    assert_ne!(selected, other);
    let mut input = json!({
        "task":"Check filenames","thread":{"title":"Filename checks"},
        "allowed_context":["Only public examples"],"idempotency_key":"code-once"
    });
    assert!(f.tool("start_coding_thread", input.clone()).await.is_err());
    input["project_id"] = selected.clone();
    let job = f.tool("start_coding_thread", input.clone()).await.unwrap();
    let retry = f.tool("start_coding_thread", input.clone()).await.unwrap();
    assert_eq!(retry["deduplicated"], true);
    assert_eq!(job["runId"], retry["runId"]);
    assert_eq!(job["projectId"], *selected);
    input["project_id"] = other.clone();
    assert!(f.tool("start_coding_thread", input).await.is_err());
    let child = job["runId"].as_str().unwrap();
    let stored = f.state.store.get_task(child).await.unwrap().unwrap();
    assert_eq!(
        stored.execution_dir.as_deref(),
        project["project"]["path"].as_str()
    );
    assert_eq!(stored.context.as_ref().unwrap()["project_id"], *selected);
    assert!(f.state.store.task_for_run(child).await.unwrap().is_none());
    assert!(user_tasks::turn_checkpoint(&f.state, &stored)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        f.tool("list_projects", json!({})).await.unwrap()["activeProjectId"],
        *other
    );
    assert_eq!(
        f.tool("list_user_tasks", json!({})).await.unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let parent = f
        .state
        .store
        .task_for_run(&f.run.id)
        .await
        .unwrap()
        .unwrap();
    finish_completed(&f.state, f.run.clone()).await;
    let recovery = user_tasks::recover(&f.state, &parent.session_id)
        .await
        .unwrap();
    assert_eq!(recovery["can_offer_resume"], false);
    assert_eq!(
        recovery["checkpoints"][0]["coding_runs"][0]["project_id"],
        *selected
    );
    assert!(f.state.store.delete_user_task(&parent.id).await.is_err());
    let claimed = f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, child);
    let mut output = conversations::message_record(
        claimed.session_id.as_deref().unwrap(),
        "assistant",
        "Verified file names",
    );
    output.id = conversations::assistant_id(&claimed);
    let mut finished = claimed;
    finished.status = "completed".into();
    finished.updated_at = now();
    finished.completed_at = Some(finished.updated_at.clone());
    assert!(f
        .state
        .store
        .finish_claimed_task(&finished, Some(&output), None)
        .await
        .unwrap());
    let record = f.state.store.user_task(&parent.id).await.unwrap();
    assert_eq!(record.task.status, "done");
    assert_eq!(record.coding_runs[0].status, "completed");
    assert_eq!(
        record
            .history
            .iter()
            .filter(|e| e.kind == "coding.queued")
            .count(),
        1
    );
    assert_eq!(record.history.last().unwrap().kind, "coding.completed");
    let messages = f
        .state
        .store
        .list_messages(&parent.session_id)
        .await
        .unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|msg| msg.content.contains("Verified file names"))
            .count(),
        1
    );
}

#[tokio::test]
async fn correction_cannot_move_a_request_between_active_projects() {
    let f = Fixture::new().await;
    let first = f
        .tool("create_project", json!({"name":"original","select":true}))
        .await
        .unwrap();
    let path = format!("/api/v1/sessions/{}/runs", f.call.session_id);
    let app = router(f.state.clone());
    let (status, a) = json_request(
        &app,
        "POST",
        &path,
        Some(json!({"content":"Update the original project"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{a}");
    f.tool("create_project", json!({"name":"unrelated","select":true}))
        .await
        .unwrap();
    let request = json!({"text":"Update its readme instead","utteranceId":"revision",
        "userTask":{"intent":"correct","targetId":a["user_task_id"]}});
    let voice = format!("/api/v1/live/sessions/{}/utterances", f.call.call_id);
    let (status, refused) = json_request(&app, "POST", &voice, Some(request.clone()), &[]).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    let original = f
        .state
        .store
        .get_task(a["id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.status, "queued");
    assert_eq!(
        original.execution_dir.as_deref(),
        first["project"]["path"].as_str()
    );
    f.tool("select_project", json!({"id":first["project"]["id"]}))
        .await
        .unwrap();
    let (status, accepted) = json_request(&app, "POST", &voice, Some(request), &[]).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    assert_eq!(accepted["userTaskId"], a["user_task_id"]);
    let revised = f
        .state
        .store
        .get_task(accepted["runId"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(revised.execution_dir, original.execution_dir);
}

#[tokio::test]
async fn duplicate_approval_and_cancellation_during_install_are_fenced() {
    let f = Fixture::new().await;
    f.peer.in_progress.store(true, Ordering::SeqCst);
    let action = f.tool("install_skill", requested_skill()).await.unwrap()["action"].clone();
    let fp = action["fingerprint"].as_str().unwrap();
    let (a, b) = tokio::join!(f.decide(&action, fp, true), f.decide(&action, fp, true));
    assert!(
        a.0 == StatusCode::OK || b.0 == StatusCode::OK,
        "{a:?} {b:?}"
    );
    assert_eq!(f.peer.installs.load(Ordering::SeqCst), 1);
    let next = f.replace_call().await;
    assert_eq!(next["recovery"]["can_offer_resume"], false);
    let (status, cancelled) = f.decide(&action, fp, false).await;
    assert_eq!(status, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["state"], "cancelled");
    assert!(f.peer.cancelled.load(Ordering::SeqCst));
    assert_eq!(f.decide(&action, fp, true).await.1["state"], "cancelled");
    assert_eq!(f.peer.installs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unavailable_or_unverified_inspection_never_returns_an_observation() {
    let f = Fixture::new().await;
    assert!(user_tasks::BuddyHost::new("192.0.2.10:7854".parse().unwrap()).is_err());
    let mut offline = f.state.clone();
    offline.dcc_buddy = None;
    let turn = user_tasks::automation::Turn::from_claim(&offline, f.run.clone())
        .await
        .unwrap();
    let error = turn
        .call("inspect_application", json!({"key":"inspection-1"}))
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Unavailable(_)));
    assert_eq!(f.peer.inspections.load(Ordering::SeqCst), 0);
    f.peer.invalid_result.store(true, Ordering::SeqCst);
    let receipt = f
        .tool("inspect_application", json!({"key":"inspection-2"}))
        .await
        .unwrap();
    assert_eq!(receipt["state"], "failed");
    assert_eq!(receipt["result"], "inspection_receipt_unverified");
    assert!(!receipt.to_string().contains("visible document"));
}

#[tokio::test]
async fn manager_is_pinned_requires_owner_approval_and_cancels_without_installing() {
    let f = Fixture::new().await;
    let catalog = f.rpc("tools/list", json!({})).await;
    for name in user_tasks::automation::NAMES {
        assert!(
            catalog["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == *name),
            "{name}"
        );
    }
    for (field, value) in [
        ("source", "https://untrusted.invalid"),
        ("name", "../escape"),
        ("version", "latest"),
        ("scope", "system"),
        ("approved", "true"),
    ] {
        let mut bad = requested_skill();
        bad[field] = json!(value);
        assert!(f.tool("install_skill", bad).await.is_err());
    }
    f.peer.untrusted.store(true, Ordering::SeqCst);
    assert!(f.tool("install_skill", requested_skill()).await.is_err());
    f.peer.untrusted.store(false, Ordering::SeqCst);
    let request = f.tool("install_skill", requested_skill()).await.unwrap();
    let action = &request["action"];
    assert_eq!(action["state"], "pending_approval");
    let fingerprint = action["fingerprint"].as_str().unwrap();
    let path = format!(
        "/api/v1/user-actions/{}/decision",
        action["id"].as_str().unwrap()
    );
    let (unauth, _) = json_request(
        &router(f.state.clone()),
        "POST",
        &path,
        Some(json!({"approve":true,"fingerprint":fingerprint})),
        &[],
    )
    .await;
    assert_eq!(unauth, StatusCode::FORBIDDEN);
    assert_eq!(
        f.decide(action, "different", true).await.0,
        StatusCode::CONFLICT
    );
    f.peer.drift.store(true, Ordering::SeqCst);
    assert_eq!(
        f.decide(action, fingerprint, true).await.0,
        StatusCode::CONFLICT
    );
    let (status, cancelled) = f.decide(action, fingerprint, false).await;
    assert_eq!(status, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["state"], "cancelled");
    assert_eq!(
        f.decide(action, fingerprint, true).await.1["state"],
        "cancelled"
    );
    assert_eq!(f.peer.installs.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn lost_install_ack_is_checked_on_reconnect_without_a_second_install() {
    let f = Fixture::new().await;
    let action = f.tool("install_skill", requested_skill()).await.unwrap()["action"].clone();
    let fp = action["fingerprint"].as_str().unwrap();
    f.peer.lose_ack.store(true, Ordering::SeqCst);
    let (status, receipt) = f.decide(&action, fp, true).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    assert_eq!(receipt["state"], "uncertain");
    assert_eq!(f.peer.installs.load(Ordering::SeqCst), 1);
    f.peer.unavailable.store(false, Ordering::SeqCst);
    let next = f.replace_call().await;
    assert_eq!(next["recovery"]["needs_reconciliation"], false);
    assert_eq!(next["recovery"]["checks"][0]["state"], "completed");
    let result = f
        .tool("read_user_action", json!({"id":action["id"]}))
        .await
        .unwrap();
    assert_eq!(result["result"], "available_to_agent");
    assert_eq!(result["evidence"], "manifest-7");
    assert_eq!(f.decide(&action, fp, true).await.1["state"], "completed");
    assert_eq!(f.peer.installs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn read_only_inspection_revalidates_window_and_rejects_retired_call() {
    let f = Fixture::new().await;
    f.peer.changed_window.store(true, Ordering::SeqCst);
    assert!(f
        .tool("inspect_application", json!({"key":"inspect-1"}))
        .await
        .is_err());
    assert_eq!(f.peer.inspections.load(Ordering::SeqCst), 0);
    f.peer.changed_window.store(false, Ordering::SeqCst);
    let receipt = f
        .tool("inspect_application", json!({"key":"inspect-1"}))
        .await
        .unwrap();
    assert_eq!(receipt["result"], "One visible document");
    assert_eq!(receipt["state"], "completed");
    assert_eq!(receipt["evidence"], "observation-8");
    assert!(receipt["details"]["dispatch_latency_ms"].is_number());
    assert_eq!(
        f.tool("inspect_application", json!({"key":"inspect-1"}))
            .await
            .unwrap()["id"],
        receipt["id"]
    );
    assert_eq!(f.peer.inspections.load(Ordering::SeqCst), 1);
    f.replace_call().await;
    assert!(f
        .tool(
            "control_application",
            json!({"key":"apply","element_ref":"btn-1"})
        )
        .await
        .is_err());
    assert_eq!(f.peer.inputs.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn interrupt_stops_inflight_input_and_revokes_the_turn_before_more_dispatch() {
    let f = Fixture::new().await;
    let input = f.tool(
        "control_application",
        json!({"key":"apply","element_ref":"btn-1"}),
    );
    let stop = async {
        timeout(Duration::from_secs(4), f.peer.invoked.notified())
            .await
            .unwrap();
        let response = json_request(
            &router(f.state.clone()),
            "POST",
            &format!("/api/v1/live/sessions/{}/interrupt", f.call.call_id),
            None,
            &[],
        )
        .await;
        f.peer.release.notify_one();
        response
    };
    let (result, (status, interruption)) = tokio::join!(input, stop);
    assert_eq!(status, StatusCode::ACCEPTED, "{interruption}");
    assert_eq!(interruption["runId"], f.run.id);
    assert_eq!(result.unwrap()["state"], "cancelled");
    assert_eq!(f.peer.stops.load(Ordering::SeqCst), 1);
    assert!(f
        .tool(
            "control_application",
            json!({"key":"again","element_ref":"btn-1"})
        )
        .await
        .is_err());
    assert_eq!(f.peer.inputs.load(Ordering::SeqCst), 1);
    let history = f.call.history.lock().await;
    assert!(history.1.iter().any(|e| e.event == "live.action.progress"
        && e.data["action"]["stopConfirmed"] == true
        && e.data["action"]["stopLatencyMs"].is_number()));
}

#[tokio::test]
async fn automation_only_reads_current_conversation_and_records_scoped_notes() {
    let f = Fixture::new().await;
    let other = open_session_for_agent(&f.state, "voxy").await.unwrap();
    let (_, turn) = json_request(
        &router(f.state.clone()),
        "POST",
        &format!("/api/v1/sessions/{}/runs", other.id),
        Some(json!({"content":"Other private request"})),
        &[],
    )
    .await;
    let list = f
        .tool("list_user_tasks", json!({"status":"active"}))
        .await
        .unwrap();
    assert_eq!(list["items"].as_array().unwrap().len(), 1);
    assert!(f
        .tool("read_user_task", json!({"id":turn["user_task_id"]}))
        .await
        .is_err());
    assert!(f
        .tool("record_task_note", json!({"kind":"preference","text":"No"}))
        .await
        .is_err());
    f.tool(
        "record_task_note",
        json!({"kind":"decision","text":"Use preview"}),
    )
    .await
    .unwrap();
    f.tool("set_task_blocker", json!({"reason":"Waiting for signoff"}))
        .await
        .unwrap();
    let read = f.tool("read_user_task", json!({})).await.unwrap();
    assert_eq!(read["record"]["task"]["blocker"], "Waiting for signoff");
    assert!(read["record"]["history"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v["detail"]["text"] == "Use preview"));
    finish_completed(&f.state, f.run.clone()).await;
    assert!(f.tool("read_user_task", json!({})).await.is_err());
    assert_eq!(
        f.state
            .store
            .task_for_run(&f.run.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "queued"
    );
}
