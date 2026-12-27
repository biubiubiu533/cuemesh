use super::*;

#[cfg(windows)]
#[test]
fn verbatim_network_shares_keep_their_unc_root() {
    let root = PathBuf::from(r"\\?\UNC\studio\projects\lighting");
    assert_eq!(
        strip_windows_verbatim(root),
        PathBuf::from(r"\\studio\projects\lighting")
    );
    let drive = PathBuf::from(r"\\?\P:\projects\lighting");
    assert_eq!(
        strip_windows_verbatim(drive),
        PathBuf::from(r"P:\projects\lighting")
    );
}

async fn select(f: &Fixture) {
    select_project_tool(&f.scope, json!({"id":f.project_id}))
        .await
        .unwrap();
}

#[tokio::test]
async fn failed_ledger_write_rolls_back_the_pin_and_idempotency_receipt() {
    let f = Fixture::new().await;
    select(&f).await;
    let session = open_session_for_agent(&f.state, "buddy").await.unwrap();
    let db = rusqlite::Connection::open(f.dir.path().join("state.db")).unwrap();
    db.execute_batch("CREATE TRIGGER reject_ledger BEFORE INSERT ON workspace_settings
        WHEN NEW.key LIKE 'deployment:v1:%' BEGIN SELECT RAISE(FAIL,'fixture ledger unavailable'); END;").unwrap();
    let submit = || enqueue_prompt(&f.state, &session, "bind", "web", Some("pin-test"));
    assert!(submit().await.is_err());
    let fresh = open(f.dir.path()).await;
    let (_, meta) = load_session_threads_meta(&fresh).await.unwrap();
    assert!(meta[&session.id].is_null());
    assert_eq!(fresh.store.list_tasks().await.unwrap().len(), 1);
    db.execute_batch("DROP TRIGGER reject_ledger").unwrap();
    let changed = create_project_tool(&f.scope, json!({"name":"Other","select":true}))
        .await
        .unwrap();
    let admitted = submit().await.unwrap();
    let (_, meta) = load_session_threads_meta(&fresh).await.unwrap();
    assert_eq!(meta[&session.id]["project_id"], changed["project"]["id"]);
    let (_, ledger) = fresh
        .store
        .settings(&cuemesh_persist::deployment_key(&admitted.id))
        .await
        .unwrap();
    assert!(ledger["snapshots"]["buddy"]
        .get("pin_session_project")
        .is_none());
}

#[tokio::test]
async fn revoked_account_after_lock_wait_never_recreates_or_changes_its_project() {
    let f = Fixture::new().await;
    let root = f
        .state
        .with_accounts_directory(f.dir.path().join("accounts"));
    root.accounts
        .create_account("film", None, Default::default(), false)
        .unwrap();
    let scoped = root.for_account_id("film").await.unwrap();
    let scope = project_scope::claimed(scoped, "test-film").await;
    let personal = workspace_root(&scope.state, "buddy");
    let lock = projects_lock().lock().await;
    let action = create_project_tool(&scope, json!({"name":"Denied","select":true}));
    tokio::pin!(action);
    assert!(futures_util::poll!(&mut action).is_pending());
    root.accounts.revoke_account("film", false).await.unwrap();
    drop(lock);
    assert!(action.await.is_err());
    assert!(!projects_store_path(&personal).exists());
    assert!(!personal.join("projects/denied").exists());
}

#[tokio::test]
async fn session_grant_revoked_while_queued_blocks_project_and_coding_actions() {
    use tower::ServiceExt;
    let f = Fixture::with_protocol(Some("codex-app-server")).await;
    let lock = projects_lock().lock().await;
    let create = create_project_tool(&f.scope, json!({"name":"Denied"}));
    let coding = start(&f.scope, f.request());
    tokio::pin!(create, coding);
    assert!(futures_util::poll!(&mut create).is_pending());
    assert!(futures_util::poll!(&mut coding).is_pending());
    let url = format!(
        "/api/v1/sessions/{}/policy/revoke",
        f.scope.session_id.as_ref().unwrap()
    );
    let res = router(f.state.clone())
        .oneshot(
            axum::http::Request::post(url)
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(
                    json!({"expected_revision":0}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    drop(lock);
    let (project, run) = tokio::join!(create, coding);
    assert!(project.is_err() && run.is_err());
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    assert!(!workspace_root(&f.state, "buddy")
        .join("projects/denied")
        .exists());
}

#[tokio::test]
async fn checkout_class_and_directory_are_immutable_while_queued() {
    let f = Fixture::new().await;
    select(&f).await;
    let session = open_session_for_agent(&f.state, "buddy").await.unwrap();
    enqueue_prompt(&f.state, &session, "original", "web", None)
        .await
        .unwrap();
    let task = claim(&f.state).await;
    let mut forged = task.clone();
    forged.execution_dir = Some(f.dir.path().display().to_string());
    assert!(deployment::for_attempt(&f.state, &forged).await.is_err());
    f.init_repo();
    assert!(deployment::for_attempt(&f.state, &task).await.is_err());
    execute_task(&f.state, task.clone()).await;
    assert_eq!(
        f.state
            .store
            .get_task(&task.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );
    assert!(!f.repo.join("export.txt").exists());
    assert!(!f.repo.join(".git/worktrees").exists());
}

#[tokio::test]
async fn project_suffix_retries_and_registry_reads_keep_a_single_verified_identity() {
    let f = Fixture::new().await;
    let first = create_project_tool(&f.scope, json!({"name":"My App"}))
        .await
        .unwrap();
    let original = PathBuf::from(first["project"]["path"].as_str().unwrap());
    fs::write(original.join("private"), "intact").unwrap();
    fs::create_dir(original.with_file_name("my-app-2")).unwrap();
    let request = json!({"name":"My-App", "on_collision":"suffix", "select":true});
    let (a, b) = tokio::join!(
        create_project_tool(&f.scope, request.clone()),
        create_project_tool(&f.scope, request)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a["project"]["name"], "My-App-3");
    assert_ne!(a["created"], b["created"]);
    assert_eq!(a["project"], b["project"]);
    assert_eq!(
        fs::read_to_string(original.join("private")).unwrap(),
        "intact"
    );
    assert!(
        select_project_tool(&f.scope, json!({"id":a["project"]["id"],"path":original}))
            .await
            .is_err()
    );
    let masked = create_project_tool(&f.scope, json!({"name":"Demo token=private-fixture-value"}))
        .await
        .unwrap();
    assert!(!masked.to_string().contains("private-fixture-value"));
    let path = projects_store_path(&workspace_root(&f.state, "buddy"));
    let data = fs::read_to_string(&path).unwrap();
    assert!(!data.contains("private-fixture-value"));
    assert!(data.contains("[REDACTED]"));
    fs::write(&path, "{").unwrap();
    let env = get_workspace_environment_tool(&f.scope, json!({}))
        .await
        .unwrap();
    assert!(env["cuemesh"]["activeProject"].is_null());
    assert!(env["cuemesh"]["projectError"].is_string());
    assert!(active_project_dir_for_agent(&f.state, "buddy")
        .await
        .is_err());
    assert!(
        create_project_tool(&f.scope, json!({"name":"AfterCorrupt"}))
            .await
            .is_err()
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), "{");
}

#[tokio::test]
async fn deleted_or_foreign_session_cannot_grant_a_project() {
    let f = Fixture::new().await;
    let mut metadata = json!({});
    for (id, agent, deleted) in [
        ("old", "buddy", true),
        ("other", "peer", false),
        ("current", "buddy", false),
    ] {
        let path = f.dir.path().join(id);
        fs::create_dir(&path).unwrap();
        crate::context_recall::tests::session(&f.state, id, agent).await;
        metadata[id] = json!({"project_dir":path,"deleted":deleted});
    }
    let (revision, _) = load_session_threads_meta(&f.state).await.unwrap();
    f.state
        .store
        .merge_settings(SESSION_THREADS_SETTINGS_KEY, revision, metadata)
        .await
        .unwrap();
    let list = list_projects_tool(&f.scope, json!({})).await.unwrap();
    let names = list["projects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert!(names.contains(&"current"));
    for name in ["old", "other"] {
        assert!(!names.contains(&name));
        assert!(select_project_tool(&f.scope, json!({"name":name}))
            .await
            .is_err());
    }
    assert_eq!(
        select_project_tool(&f.scope, json!({"name":"current"}))
            .await
            .unwrap()["verified"],
        true
    );
}

#[tokio::test]
async fn repeated_voice_thread_creation_deduplicates_against_the_same_pinned_project() {
    let f = Fixture::new().await;
    select(&f).await;
    let args = json!({"title":"Discuss light direction"});
    let (a, b) = tokio::join!(
        create_thread_tool(&f.scope, args.clone()),
        create_thread_tool(&f.scope, args)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a["sessionId"], b["sessionId"]);
    assert_ne!(a["deduplicated"], b["deduplicated"]);
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 2);
    assert_eq!(a["projectDir"], json!(f.repo));
}

#[tokio::test]
async fn first_admitted_turn_pins_selection_and_a_fresh_conversation_gets_the_new_project() {
    let f = Fixture::new().await;
    select(&f).await;
    let session = open_session_for_agent(&f.state, "buddy").await.unwrap();
    let first = enqueue_prompt(&f.state, &session, "first", "web", Some("first-key"))
        .await
        .unwrap();
    assert_eq!(first.execution_dir.as_deref(), f.repo.to_str());
    let next = create_project_tool(&f.scope, json!({"name":"Next", "select":true}))
        .await
        .unwrap();
    let fresh = open(f.dir.path()).await;
    let second = enqueue_prompt(&fresh, &session, "second", "web", None)
        .await
        .unwrap();
    assert_eq!(second.execution_dir, first.execution_dir);
    let (_, map) = load_session_threads_meta(&fresh).await.unwrap();
    assert_eq!(map[&session.id]["project_dir"], json!(f.repo));
    assert_eq!(map[&session.id]["project_id"], f.project_id);
    let replay = enqueue_prompt(&fresh, &session, "first", "web", Some("first-key"))
        .await
        .unwrap();
    assert_eq!(replay.id, first.id);
    let other = open_session_for_agent(&fresh, "buddy").await.unwrap();
    let third = enqueue_prompt(&fresh, &other, "third", "web", None)
        .await
        .unwrap();
    assert_eq!(json!(third.execution_dir), next["project"]["path"]);
}

#[tokio::test]
async fn discarded_previews_and_a_losing_first_turn_cannot_mutate_the_session() {
    let f = Fixture::new().await;
    select(&f).await;
    let session = open_session_for_agent(&f.state, "buddy").await.unwrap();
    let preview = prepare_turn(
        &f.state,
        &session,
        prompt_request("stale", "web", None),
        &Default::default(),
    )
    .await
    .unwrap();
    let (_, map) = load_session_threads_meta(&f.state).await.unwrap();
    assert!(map[&session.id]["project_dir"].is_null());
    let next = create_project_tool(&f.scope, json!({"name":"Second", "select":true}))
        .await
        .unwrap();
    let other = enqueue_prompt(&f.state, &session, "winner", "web", None)
        .await
        .unwrap();
    assert_eq!(json!(other.execution_dir), next["project"]["path"]);
    let id = preview.task.id.clone();
    assert!(preview
        .commit(&f.state, None, &Default::default())
        .await
        .is_err());
    assert!(f.state.store.get_task(&id).await.unwrap().is_none());
    let (_, map) = load_session_threads_meta(&f.state).await.unwrap();
    assert_eq!(map[&session.id]["project_dir"], next["project"]["path"]);
}

#[tokio::test]
async fn waiting_for_the_project_lock_cannot_outlive_the_run() {
    let f = Fixture::new().await;
    let ws = workspace_root(&f.state, "buddy");
    let before = fs::read(projects_store_path(&ws)).unwrap();
    let lock = projects_lock().lock().await;
    let create = create_project_tool(&f.scope, json!({"name":"Late", "select":true}));
    let choose = select_project_tool(&f.scope, json!({"id":f.project_id}));
    let thread = create_thread_tool(&f.scope, json!({"title":"Late"}));
    tokio::pin!(create, choose, thread);
    assert!(futures_util::poll!(&mut create).is_pending());
    assert!(futures_util::poll!(&mut choose).is_pending());
    assert!(futures_util::poll!(&mut thread).is_pending());
    f.scope.active.store(false, Ordering::SeqCst);
    drop(lock);
    let (a, b, c) = tokio::join!(create, choose, thread);
    assert!(a.is_err() && b.is_err() && c.is_err());
    assert_eq!(fs::read(projects_store_path(&ws)).unwrap(), before);
    assert!(!ws.join("projects/late").exists());
    assert_eq!(f.state.store.list_sessions().await.unwrap().len(), 1);
}

#[tokio::test]
async fn changed_policy_while_waiting_refuses_the_original_write() {
    let mut f = Fixture::new().await;
    let path = f.dir.path().join("policy.json");
    fs::write(&path, "{}").unwrap();
    f.scope.state = f.state.clone().with_resource_policy(path.clone()).unwrap();
    let lock = projects_lock().lock().await;
    let pending = create_project_tool(&f.scope, json!({"name":"Never", "select":true}));
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    fs::write(
        &path,
        r#"{"mcp_servers":{"cuemesh_automation":"read_only"}}"#,
    )
    .unwrap();
    drop(lock);
    assert!(pending.await.is_err());
    assert!(!workspace_root(&f.state, "buddy")
        .join("projects/never")
        .exists());
}

#[tokio::test]
async fn revoked_lease_while_waiting_for_project_lock_never_selects_or_creates() {
    let f = Fixture::new().await;
    let lock = projects_lock().lock().await;
    let pending = select_project_tool(&f.scope, json!({"id":f.project_id}));
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    request_cancel(&f.state, &f.scope.run).await.unwrap();
    drop(lock);
    assert!(pending.await.is_err());
    assert!(active_project_dir_for_agent(&f.state, "buddy")
        .await
        .unwrap()
        .is_none());
}
