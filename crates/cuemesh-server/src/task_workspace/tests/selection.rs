use super::*;

#[tokio::test]
async fn raw_stdio_uses_the_validated_folder_but_cannot_bypass_checkout_admission() {
    let f = Fixture::open().await;
    for cwd in [json!(f.repo), json!(f.repo.join("missing")), Value::Null] {
        let response = f
            .app
            .clone()
            .oneshot(
                Request::post("/api/v1/agents/acp/acp")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"method":"session/new","params":{"cwd":cwd}}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(!response.status().is_success());
        assert!(!f.cwd_log.exists());
    }
    let selected = f._dir.path().join("raw folder");
    fs::create_dir(&selected).unwrap();
    let response = f
        .api(
            "agents/acp/acp",
            json!({"method":"session/new","params":{"cwd":selected}}),
        )
        .await;
    assert_eq!(response["result"]["sessionId"], "workspace-session");
    for log in [&f.cwd_log, &f.cwd_log.with_extension("txt.actual")] {
        let actual = fs::read_to_string(log).unwrap();
        assert_eq!(
            Path::new(actual.trim()).canonicalize().unwrap(),
            selected.canonicalize().unwrap()
        );
    }
    f.api(
        "agents/acp/acp",
        json!({"method":"session/close","params":{"sessionId":"workspace-session"}}),
    )
    .await;
    assert_clean(&f.repo);
}

#[tokio::test]
async fn non_git_session_uses_its_directory_for_both_acp_and_the_process() {
    let f = Fixture::open().await;
    let project = f._dir.path().join("project with spaces");
    fs::create_dir(&project).unwrap();
    let session = f
        .api("sessions", json!({"agent_id":"acp","project_dir":project}))
        .await;
    for context in [
        json!({"kind":"other","app":"fixture"}),
        json!({"kind":"other","app":"fixture","task_class":"other"}),
    ] {
        let created = f.api("tasks", json!({
            "session_id":session["id"], "agent_id":"acp", "prompt":"inspect project", "context":context
        })).await;
        let task = f
            .state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.id, created["id"]);
        conversations::execute_task(&f.state, task.clone()).await;
        let finished = f.state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(finished.status, "completed", "{:?}", finished.last_error);
        for log in [&f.cwd_log, &f.cwd_log.with_extension("txt.actual")] {
            let path = fs::read_to_string(log).unwrap();
            assert_eq!(
                Path::new(path.trim()).canonicalize().unwrap(),
                project.canonicalize().unwrap()
            );
        }
        assert_eq!(f.mode(&task.id).await["mode"], MODE_DEFAULT);
    }
    assert_clean(&f.repo);
}

#[tokio::test]
async fn missing_or_non_git_targets_cannot_borrow_the_manifest_checkout() {
    let f = Fixture::open().await;
    let dir = f._dir.path().join("unrelated");
    fs::create_dir(&dir).unwrap();
    for (id, path) in [("non-repo", dir.clone()), ("gone", dir.join("missing"))] {
        let mut task = f.task(id, "repository_write");
        task.execution_dir = Some(path.display().to_string());
        assert!(prepare(&f.state, &task, &f.entrypoint()).await.is_err());
        assert_eq!(f.mode(id).await["mode"], MODE_BLOCKED);
        assert!(f
            .state
            .task_cwd(Some(&task), None, &f.entrypoint())
            .await
            .is_err());
    }
    let stale = f.task("old-tree", "repository_write");
    let lost = dir.join("lost").display().to_string();
    assert!(f
        .state
        .task_cwd(Some(&stale), Some(&lost), &f.entrypoint())
        .await
        .is_err());
    assert!(!worktree_root(&f.state).exists());
    assert_clean(&f.repo);
}

#[tokio::test]
async fn unclassified_native_git_tasks_must_never_run_on_the_original() {
    let f = Fixture::open().await;
    for protocol in ["codex-app-server", "claude-cli"] {
        let mut task = f.task(protocol, "repository_write");
        task.context = Some(json!({"kind":"other","app":"fixture"}));
        task.source = "web".into();
        let mut entry = f.entrypoint();
        entry.extra.insert("protocol".into(), json!(protocol));
        let prepared = prepare(&f.state, &task, &entry).await;
        assert!(prepared.is_err(), "{protocol}: {prepared:?}");
        assert_eq!(f.mode(protocol).await["mode"], MODE_BLOCKED);
    }
    assert_clean(&f.repo);
}
