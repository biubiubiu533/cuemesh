//! Replace only the OS-specific wsb invocation. The registry, lease, request
//! and response files, task state and teardown gate are the shipping ones.
use super::*;
use crate::execution_nodes::{task, Binding, Response, Workspace, PROTOCOL, VERSION};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Guest {
    commands: Mutex<Vec<Vec<String>>>,
    failed_share: bool,
}

impl SandboxCli for Guest {
    async fn run(&self, args: &[&str]) -> Result<()> {
        let mut commands = self.commands.lock().unwrap();
        let id = args[2];
        assert_eq!(args[1], "--id");
        assert!(Uuid::parse_str(id).is_ok());
        if let Some(start) = commands.first() {
            assert_eq!(start[2], id);
        }
        commands.push(args.iter().map(|s| (*s).to_owned()).collect());
        match args[0] {
            "start" => {
                assert_eq!(args[3], "--config");
                assert!(args[4].contains("<Networking>Disable</Networking>"));
                assert!(args[4].contains("<ClipboardRedirection>Disable</ClipboardRedirection>"));
            }
            "share" => {
                if self.failed_share {
                    return Err(Fault::ExecutionNodeUnavailable);
                }
                assert_eq!(args.contains(&"--allow-write"), args[6] == OUTBOX);
            }
            "exec" => {
                assert_eq!(args[4], "ExistingLogin");
                let nonce = args[6].split_whitespace().last().unwrap();
                assert_eq!(nonce.len(), 32);
                let folder = |target: &str| {
                    PathBuf::from(
                        &commands
                            .iter()
                            .find(|v| v[0] == "share" && v[6] == target)
                            .unwrap()[4],
                    )
                };
                let bytes = std::fs::read(folder(INBOX).join(nonce)).unwrap();
                let request: Request = serde_json::from_slice(&bytes).unwrap();
                request.validate().unwrap();
                let reply = Response {
                    admission_digest: crate::execution_nodes::digest(&request.admission).unwrap(),
                    protocol: PROTOCOL.into(),
                    nonce: request.nonce,
                    binding: request.binding,
                    run_id: request.run_id,
                    attempt: request.attempt,
                    outcome: Ok(Snapshot {
                        workspace: Workspace {
                            cwd: r"C:\guest\task".into(),
                            base_commit: "a".repeat(40),
                        },
                        status: "waiting".into(),
                        result: None,
                        receipt: None,
                        reclamation: None,
                        pending: None,
                        replayed: false,
                    }),
                };
                std::fs::write(
                    folder(OUTBOX).join(nonce),
                    serde_json::to_vec(&reply).unwrap(),
                )
                .unwrap();
            }
            "stop" => {}
            _ => panic!("unexpected sandbox invocation"),
        }
        Ok(())
    }
}

#[tokio::test]
async fn failed_share_stops_only_the_just_created_empty_guest() {
    let temp = tempfile::tempdir().unwrap();
    let cli = Guest {
        failed_share: true,
        ..Default::default()
    };
    let id = Uuid::new_v4().to_string();
    assert_eq!(
        start(&cli, &id, temp.path(), temp.path())
            .await
            .unwrap_err(),
        Fault::ExecutionNodeUnavailable
    );
    let commands = cli.commands.lock().unwrap();
    assert_eq!(
        commands.iter().map(|v| v[0].as_str()).collect::<Vec<_>>(),
        ["start", "share", "stop"]
    );
}

#[tokio::test]
async fn guest_is_pinned_across_reconnect_and_stopped_once_after_reclamation() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let state = AppState::new(
        Directory::new(ManifestSet {
            files: vec![],
            team: Default::default(),
        }),
        store,
        "local",
        "127.0.0.1:0",
        None,
    )
    .unwrap()
    .with_personal_directory(temp.path().join("personal"));
    let cli = Guest::default();
    let seed = temp.path().join("seed");
    std::fs::create_dir_all(seed.join("git/cmd")).unwrap();
    for path in ["cuemesh.exe", "git/cmd/git.exe", "repository.bundle"] {
        std::fs::write(seed.join(path), "offline fixture").unwrap();
    }
    let binding = Binding {
        node_id: "sandbox:fixture".into(),
        instance_id: "guest".into(),
        repository: REPOSITORY.into(),
        runtime_version: VERSION.into(),
        mcp_endpoint: None,
        dcc_instance_id: None,
    };
    std::fs::write(
        seed.join("execution-worker.json"),
        json!({"binding":binding}).to_string(),
    )
    .unwrap();
    let node = Node {
        binding: binding.clone(),
        sandbox_seed: Some(seed),
        ssh_config: None,
        mcp: None,
    };
    let mut request = Request {
        admission: crate::execution_nodes::access::Admission::new(&state, &binding).unwrap(),
        binding,
        protocol: PROTOCOL.into(),
        nonce: Uuid::new_v4().simple().to_string(),
        run_id: format!("node_{}", Uuid::new_v4().simple()),
        attempt: 1,
        workspace: None,
        operation_id: None,
        operation: Action::Prepare,
    };
    let task = task::load_or_create(&state, &node.binding, &request.run_id, 1, true, None)
        .await
        .unwrap();
    for operation in [Action::Prepare, Action::Status] {
        request.operation = operation;
        request.nonce = Uuid::new_v4().simple().to_string();
        let bytes = exchange_with(&cli, &state, temp.path(), &node, &request)
            .await
            .unwrap();
        let response = serde_json::from_slice::<Response>(&bytes).unwrap();
        let snapshot = response.outcome.unwrap();
        transport::validate_snapshot(&request, &snapshot).unwrap();
        request.workspace = Some(snapshot.workspace);
    }
    let bound = state.store.get_task(&task.id).await.unwrap().unwrap();
    let guest_id = bound.context.as_ref().unwrap()["sandbox_guest_id"].clone();
    state
        .store
        .patch_task_context(&task.id, "sandbox_guest_id", &json!(Uuid::new_v4()))
        .await
        .unwrap();
    let mismatch = exchange_with(&cli, &state, temp.path(), &node, &request).await;
    assert_eq!(mismatch.unwrap_err(), Fault::InstanceChanged);
    state
        .store
        .patch_task_context(&task.id, "sandbox_guest_id", &guest_id)
        .await
        .unwrap();
    request.operation = Action::Teardown;
    assert_eq!(
        teardown_with(&cli, &state, &task, &request)
            .await
            .unwrap_err(),
        Fault::TeardownDeferred
    );
    task::finish(&state, &task.id).await.unwrap();
    crate::worktree_reclaim::record_deferral(&state, &task.id, "removed", None)
        .await
        .unwrap();
    let stopped = state.store.get_task(&task.id).await.unwrap().unwrap();
    assert!(
        !teardown_with(&cli, &state, &stopped, &request)
            .await
            .unwrap()
            .replayed
    );
    assert!(
        teardown_with(&cli, &state, &stopped, &request)
            .await
            .unwrap()
            .replayed
    );
    let commands = cli.commands.lock().unwrap();
    assert_eq!(
        commands.iter().map(|v| v[0].as_str()).collect::<Vec<_>>(),
        ["start", "share", "share", "share", "exec", "exec", "stop"]
    );
    for folder in ["inbox", "outbox"] {
        assert_eq!(
            std::fs::read_dir(
                temp.path()
                    .join("guests")
                    .join(&commands[0][2])
                    .join(folder)
            )
            .unwrap()
            .count(),
            0
        );
    }
}
