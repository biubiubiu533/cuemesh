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

#[tokio::test]
async fn account_paths_are_checked_before_create_update_and_after_a_directory_swap() {
    let f = Fixture::new("{}").await;
    let (token, alice) = f.account("alice").await;
    let (_, bob) = f.account("bob").await;
    let a = alice.runtime_home().unwrap().unwrap();
    let b = bob.runtime_home().unwrap().unwrap();
    let link = a.workspace.join("link");
    link_dir(&b.workspace, &link);
    let sid = create(&f.app, &token, "worker").await;
    let session = format!("/api/v1/sessions/{sid}");
    let paths = [
        json!(b.workspace),
        json!(a.home),
        json!(".."),
        json!("child/.."),
        json!("..\\outside"),
        json!("missing"),
        json!("link"),
    ];
    for key in ["worktree_path", "project_dir"] {
        for path in &paths {
            let body = json!({"agent_id":"worker", (key):path});
            for (method, url) in [("POST", "/api/v1/sessions"), ("PATCH", session.as_str())] {
                let result = request(
                    &f.app,
                    method,
                    url,
                    &token,
                    body.clone(),
                    StatusCode::BAD_REQUEST,
                )
                .await;
                assert!(result["error"].as_str().unwrap().contains(key), "{result}");
            }
        }
    }
    assert_eq!(alice.store.list_sessions().await.unwrap().len(), 1);
    let raw = request(
        &f.app,
        "POST",
        "/api/v1/agents/worker/acp",
        &token,
        json!({"method":"session/new","params":{"cwd":b.workspace}}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(raw["error"].as_str().unwrap().contains("cwd"));
    let project = a.workspace.join("project");
    fs::create_dir(&project).unwrap();
    request(
        &f.app,
        "PATCH",
        &session,
        &token,
        json!({"project_dir":"project"}),
        StatusCode::OK,
    )
    .await;
    let queued = queue(&f.app, &token, &sid).await;
    let id = queued["id"].as_str().unwrap();
    fs::remove_dir(&project).unwrap();
    link_dir(&b.workspace, &project);
    execute(&alice, id).await;
    let failed = run(&f.app, &token, id).await;
    assert_eq!(failed["status"], "failed", "{failed}");
    assert!(
        failed["error"].as_str().unwrap().contains("workspace"),
        "{failed}"
    );
    assert!(!b.workspace.join("receipt.json").exists());
    assert!(!a.workspace.join("receipt.json").exists());
    request(
        &f.app,
        "POST",
        &format!("{session}/runs"),
        &token,
        json!({"content":"test"}),
        StatusCode::BAD_REQUEST,
    )
    .await;
}

#[tokio::test]
async fn the_same_real_acp_executable_sees_separate_logins_and_the_recorded_contract() {
    let f = Fixture::new("{}").await;
    let mut workspaces = Vec::new();
    for name in ["alice", "bob"] {
        let (token, state) = f.account(name).await;
        let paths = state.runtime_home().unwrap().unwrap();
        let project = paths.workspace.join("nested");
        fs::create_dir(&project).unwrap();
        let session = request(
            &f.app,
            "POST",
            "/api/v1/sessions",
            &token,
            json!({"agent_id":"worker","project_dir":paths.workspace,"worktree_path":"nested"}),
            StatusCode::CREATED,
        )
        .await;
        let sid = session["id"].as_str().unwrap();
        let queued = queue(&f.app, &token, sid).await;
        let id = queued["id"].as_str().unwrap();
        execute(&state, id).await;
        let done = run(&f.app, &token, id).await;
        assert_eq!(done["status"], "completed", "{done}");
        let receipt: Value =
            serde_json::from_slice(&fs::read(project.join("receipt.json")).unwrap()).unwrap();
        for key in ["cwd", "processCwd"] {
            assert_eq!(
                FsPath::new(receipt[key].as_str().unwrap())
                    .canonicalize()
                    .unwrap(),
                project
            );
        }
        let env = &receipt["env"];
        assert_eq!(env["HOME"], json!(paths.home));
        assert_eq!(env["USERPROFILE"], env["HOME"]);
        assert_eq!(env["CUEMESH_WORKSPACE"], json!(paths.workspace));
        for key in [
            "CODEX_HOME",
            "CLAUDE_CONFIG_DIR",
            "XDG_CONFIG_HOME",
            "CUEMESH_MCP_DIR",
            "CUEMESH_SECRETS_DIR",
        ] {
            let dir = FsPath::new(env[key].as_str().unwrap());
            assert!(dir.is_dir() && dir.starts_with(&paths.home), "{key}");
        }
        assert!(env.get("FIXTURE_HOST_ONLY").is_none());
        assert!(env.get("CUEMESH_TOKEN").is_none());
        assert!(receipt["previous"].is_null());
        assert_eq!(
            fs::read_to_string(paths.home.join(".codex/fixture-login")).unwrap(),
            name
        );
        let contract = &done["deployment_contract"];
        assert_eq!(contract["permission_boundary"]["account_id"], name);
        assert_eq!(contract["execution_node"], "local");
        assert_eq!(
            contract["accessible_resources"]["workspace_roots"],
            json!([paths.workspace])
        );
        assert_eq!(contract, &queued["deployment_contract"]);
        assert_eq!(contract, &receipt["contract"]);
        assert_eq!(contract, &receipt["promptContract"]);
        assert_eq!(
            contract,
            &serde_json::from_str::<Value>(env["CUEMESH_DEPLOYMENT_CONTRACT"].as_str().unwrap())
                .unwrap()
        );
        assert_eq!(
            done["deployment_attempts"][0]["deployment_contract"],
            *contract
        );
        let handle = state.runtime_sessions.get(sid).await;
        handle
            .session
            .lock()
            .await
            .disconnect(&state, "worker", sid)
            .await;
        workspaces.push(paths.workspace);
    }
    assert_ne!(workspaces[0], workspaces[1]);
}

#[tokio::test]
async fn codex_catalog_and_session_options_are_account_scoped() {
    let f = Fixture::new("runtimes: {catalog: read_only}").await;
    for id in ["alpha", "beta"] {
        let (token, scoped) = f.account(id).await;
        let sid = create(&f.app, &token, "catalog").await;
        let paths = scoped.runtime_home().unwrap().unwrap();
        let model = format!("{id}-model");
        fs::write(paths.home.join(".codex/fixture-model"), &model).unwrap();
        let options = format!("/api/v1/sessions/{sid}/acp-options");
        let view = request(&f.app, "GET", &options, &token, Value::Null, StatusCode::OK).await;
        assert_eq!(view["configOptions"][0]["currentValue"], model);
        request(
            &f.app,
            "PUT",
            &options,
            &token,
            json!({"configId":"model","value":model}),
            StatusCode::FORBIDDEN,
        )
        .await;
        let me = request(
            &f.app,
            "GET",
            "/api/v1/accounts/me",
            &token,
            Value::Null,
            StatusCode::OK,
        )
        .await;
        assert_eq!(me["workspace_root"], json!(paths.workspace));
    }
}

#[tokio::test]
async fn redirected_home_and_linked_git_metadata_are_rejected() {
    let f = Fixture::new("{}").await;
    let (token, scoped) = f.account("alpha").await;
    let (_, other) = f.account("beta").await;
    let a = scoped.runtime_home().unwrap().unwrap();
    let b = other.runtime_home().unwrap().unwrap();
    fs::write(
        a.workspace.join(".git"),
        format!("gitdir: {}\n", b.workspace.display()),
    )
    .unwrap();
    assert!(a.git_checkout(&a.workspace).is_err());
    fs::remove_dir(&a.home).unwrap();
    link_dir(&b.home, &a.home);
    request(
        &f.app,
        "POST",
        "/api/v1/sessions",
        &token,
        json!({"agent_id":"worker"}),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
}
