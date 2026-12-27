use super::*;

fn link_dir(target: &FsPath, link: &FsPath) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, link).unwrap();
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // Local directory junctions do not require the symlink privilege.
        let out = std::process::Command::new("cmd.exe")
            .creation_flags(0x0800_0000)
            .args(["/D", "/c", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

async fn isolated() -> Fixture {
    isolated_runtime(None).await
}

async fn isolated_runtime(protocol: Option<&str>) -> Fixture {
    let mut f = Fixture::with_protocol(protocol).await;
    f.state = f
        .state
        .with_isolation_root(f.dir.path().join("runtime"))
        .unwrap()
        .with_accounts_directory(f.dir.path().join("accounts"));
    let session = open_session_for_agent(&f.state, "buddy").await.unwrap();
    f.scope = live_turn(&f.state, &session).await;
    f
}

#[tokio::test]
async fn native_coding_receipts_confirm_the_actual_account_checkout() {
    for protocol in ["codex-app-server", "claude-cli"] {
        let mut f = isolated_runtime(Some(protocol)).await;
        let project = create_project_tool(&f.scope, json!({"name":"Actual"}))
            .await
            .unwrap();
        f.repo = PathBuf::from(project["project"]["path"].as_str().unwrap());
        f.project_id = project["project"]["id"].as_str().unwrap().into();
        f.init_repo();
        start(&f.scope, f.request()).await.unwrap();
        let task = claim(&f.state).await;
        execute_task(&f.state, task.clone()).await;
        let done = f.state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(
            done.status, "completed",
            "{protocol}: {:?}",
            done.last_error
        );
        let output = run_output(&f.state, &done).await.unwrap().unwrap();
        let receipt: Value = serde_json::from_str(&output).unwrap();
        let cwd = FsPath::new(receipt["cwd"].as_str().unwrap())
            .canonicalize()
            .unwrap();
        assert!(cwd.starts_with(task_workspace::worktree_root(&f.state)));
        assert_ne!(cwd, f.repo.canonicalize().unwrap());
        assert_eq!(done.context.unwrap()["workspace"]["mode"], "worktree");
    }
}

#[tokio::test]
async fn a_redirected_agent_root_never_authorizes_another_accounts_directory() {
    let f = Fixture::new().await;
    let root = f
        .state
        .with_accounts_directory(f.dir.path().join("accounts"));
    for id in ["one", "two"] {
        root.accounts
            .create_account(id, None, Default::default(), false)
            .unwrap();
    }
    let one = root.for_account_id("one").await.unwrap();
    let two = root.for_account_id("two").await.unwrap();
    let target = workspace_root(&two, "buddy");
    let link = workspace_root(&one, "buddy");
    fs::create_dir_all(&target).unwrap();
    fs::create_dir_all(link.parent().unwrap()).unwrap();
    link_dir(&target, &link);
    assert!(one
        .check_conversation_paths("buddy", target.to_str(), None)
        .is_err());
    assert!(active_project_dir_for_agent(&one, "buddy").await.is_err());
    assert_eq!(fs::read_dir(target).unwrap().count(), 0);
}

#[tokio::test]
async fn queued_session_rejects_retargeting_to_a_different_in_scope_folder() {
    let f = isolated().await;
    let selected = create_project_tool(&f.scope, json!({"name":"Before","select":true}))
        .await
        .unwrap();
    let session = open_session_for_agent(&f.state, "buddy").await.unwrap();
    enqueue_prompt(&f.state, &session, "pinned", "web", None)
        .await
        .unwrap();
    let task = claim(&f.state).await;
    let dir = PathBuf::from(selected["project"]["path"].as_str().unwrap());
    let alternate = dir.with_file_name("alternate");
    fs::rename(&dir, &alternate).unwrap();
    link_dir(&alternate, &dir);
    assert!(deployment::for_attempt(&f.state, &task).await.is_err());
    assert!(enqueue_prompt(&f.state, &session, "next", "web", None)
        .await
        .is_err());
    assert!(!alternate.join("export.txt").exists());
}

#[tokio::test]
async fn owner_creation_attachment_and_selection_never_escape_the_account_root() {
    let f = isolated().await;
    let home = f.state.runtime_home().unwrap().unwrap();
    let other = f.dir.path().join("outside");
    fs::create_dir(&other).unwrap();
    let link = home.workspace.join("redirect");
    link_dir(&other, &link);
    for path in [
        json!(other),
        json!("../outside"),
        json!("redirect"),
        json!("redirect/../redirect"),
    ] {
        assert!(
            create_thread_tool(&f.scope, json!({"title":"Outside","project_dir":path}))
                .await
                .is_err()
        );
        assert!(
            create_project_tool(&f.scope, json!({"name":"Outside","path":path}))
                .await
                .is_err()
        );
        assert!(
            create_project_tool(&f.scope, json!({"name":"Outside","root":path}))
                .await
                .is_err()
        );
    }
    assert!(create_project_tool(
        &f.scope,
        json!({"name":"Escape","root":"redirect/missing/subdir"})
    )
    .await
    .is_err());
    assert_eq!(fs::read_dir(&other).unwrap().count(), 0);
    // This registration was admitted before the operator enabled isolation.
    assert!(select_project_tool(&f.scope, json!({"id":f.project_id}))
        .await
        .is_err());
    assert!(
        create_project_tool(&f.scope, json!({"name":"Selected","on_collision":"reuse"}))
            .await
            .is_err()
    );
    assert!(start(&f.scope, f.request()).await.is_err());
    let list = list_projects_tool(&f.scope, json!({})).await.unwrap();
    assert!(list["projects"].as_array().unwrap().is_empty());
    let created = create_project_tool(
        &f.scope,
        json!({"name":"Lighting","root":"nested/new","select":true}),
    )
    .await
    .unwrap();
    let dir = created["project"]["path"].as_str().unwrap();
    assert!(FsPath::new(dir)
        .canonicalize()
        .unwrap()
        .starts_with(&home.workspace));
    let thread = create_thread_tool(&f.scope, json!({"title":"Pinned"}))
        .await
        .unwrap();
    assert_eq!(thread["projectDir"], dir);
    let id = thread["sessionId"].as_str().unwrap();
    let attached = home.workspace.join("attached");
    fs::create_dir(&attached).unwrap();
    create_project_tool(&f.scope, json!({"name":"Attached","path":"attached"}))
        .await
        .unwrap();
    select_project_tool(&f.scope, json!({"path":"attached"}))
        .await
        .unwrap();
    let old = f
        .state
        .session_workspace(id, "buddy", None)
        .await
        .unwrap()
        .cwd
        .unwrap();
    assert!(worktree_reclaim::same_path(
        FsPath::new(&old),
        FsPath::new(dir)
    ));
    let active = f
        .state
        .session_workspace("new", "buddy", None)
        .await
        .unwrap()
        .cwd
        .unwrap();
    assert!(worktree_reclaim::same_path(FsPath::new(&active), &attached));

    fs::remove_dir(&attached).unwrap();
    link_dir(&other, &attached);
    assert!(create_thread_tool(&f.scope, json!({"title":"Stale"}))
        .await
        .is_err());
    assert!(f
        .state
        .session_workspace("new", "buddy", Some(dir.into()))
        .await
        .is_err());
    let list = list_projects_tool(&f.scope, json!({})).await.unwrap();
    assert!(list["activeProject"].is_null() && list["activeProjectId"].is_null());
    assert_eq!(list["projects"].as_array().unwrap().len(), 1);
    assert!(select_project_tool(&f.scope, json!({"name":"Attached"}))
        .await
        .is_err());
    assert!(
        create_project_tool(&f.scope, json!({"name":"Attached","on_collision":"reuse"}))
            .await
            .is_err()
    );
    assert_eq!(fs::read_dir(other).unwrap().count(), 0);
}

#[tokio::test]
async fn exact_coding_project_runs_in_an_account_worktree_despite_a_stale_selection() {
    let mut f = isolated().await;
    let home = f.state.runtime_home().unwrap().unwrap();
    let stale = create_project_tool(&f.scope, json!({"name":"Stale","select":true}))
        .await
        .unwrap();
    fs::remove_dir(stale["project"]["path"].as_str().unwrap()).unwrap();
    let project = create_project_tool(&f.scope, json!({"name":"Coding"}))
        .await
        .unwrap();
    f.repo = PathBuf::from(project["project"]["path"].as_str().unwrap());
    f.project_id = project["project"]["id"].as_str().unwrap().into();
    f.init_repo();
    let queued = start(&f.scope, f.request()).await.unwrap();
    let task = claim(&f.state).await;
    assert_eq!(task.id, queued["runId"]);
    assert_eq!(task.execution_dir.as_deref(), f.repo.to_str());
    let admitted = deployment::for_attempt(&f.state, &task).await.unwrap();
    let contract = admitted.deployment.as_deref().unwrap();
    assert_eq!(
        contract.accessible_resources.workspace_roots,
        [home.workspace.clone()]
    );
    assert!(!contract
        .accessible_resources
        .mcp_servers
        .contains_key("cuemesh_automation"));
    execute_task(&f.state, task.clone()).await;
    let done = f.state.store.get_task(&task.id).await.unwrap().unwrap();
    assert_eq!(done.status, "completed", "{:?}", done.last_error);
    let cwd = PathBuf::from(done.context.unwrap()["workspace"]["cwd"].as_str().unwrap());
    assert!(cwd.canonicalize().unwrap().starts_with(&home.workspace));
    assert!(cwd.join("export.txt").is_file());
    assert!(!f.repo.join("export.txt").exists());
}

#[tokio::test]
async fn swapped_coding_checkout_never_reaches_git_or_the_runtime() {
    let mut f = isolated().await;
    let project = create_project_tool(&f.scope, json!({"name":"Pinned"}))
        .await
        .unwrap();
    f.repo = PathBuf::from(project["project"]["path"].as_str().unwrap());
    f.project_id = project["project"]["id"].as_str().unwrap().into();
    f.init_repo();
    start(&f.scope, f.request()).await.unwrap();
    let task = claim(&f.state).await;
    let moved = f.dir.path().join("moved");
    fs::rename(&f.repo, &moved).unwrap();
    link_dir(&moved, &f.repo);
    execute_task(&f.state, task.clone()).await;
    let done = f.state.store.get_task(&task.id).await.unwrap().unwrap();
    assert_eq!(done.status, "failed", "{:?}", done.last_error);
    assert!(!moved.join("export.txt").exists());
    assert!(!moved.join(".git/worktrees").exists());
}
