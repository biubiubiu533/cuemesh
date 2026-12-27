use super::*;
use crate::user_tasks::*;

#[test]
fn user_task_migration_is_appended_once_after_notifications() {
    let notification = include_str!("../postgres/010_notification_policy.sql");
    let journal = include_str!("../user_tasks.sql");
    assert_eq!(MIGRATIONS[17], notification);
    assert_eq!(MIGRATIONS[18], include_str!("../external_wakes.sql"));
    assert_eq!(MIGRATIONS[19], include_str!("../task_checkpoints.sql"));
    assert_eq!(MIGRATIONS[20], journal);
    assert_eq!(MIGRATIONS[21], include_str!("../run_control.sql"));
    assert_eq!(MIGRATIONS[22], include_str!("../hybrid.sql"));
    for sql in [notification, journal] {
        assert_eq!(MIGRATIONS.iter().filter(|step| **step == sql).count(), 1);
    }
}

#[test]
#[ignore = "requires an isolated disposable PostgreSQL database"]
fn postgres_user_tasks_upgrade_and_replay() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let schema = format!("user_tasks_{}", std::process::id());
    let mut client = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    client
        .batch_execute(&format!(
            "CREATE SCHEMA {schema}; SET search_path TO {schema}"
        ))
        .unwrap();
    let db = db::Connection::postgres(client);
    // The direct fixture connection needs the same binding as a pool worker
    // once even the historical prefix has forced row security.
    tenant::Scope::root(&db).unwrap().bind(&db).unwrap();
    migrate_through(&db, &MIGRATIONS[..18]).unwrap();
    let version = || {
        db.query_row(
            "SELECT max(version) FROM cuemesh_schema_migrations",
            params![],
            |r| r.get::<i64>(0),
        )
        .unwrap()
    };
    assert_eq!(version(), 18);
    db.execute_batch(
        "INSERT INTO sessions(id,agent_id,status,created_at,updated_at)
        VALUES('legacy','buddy','open','2026-01-01','2026-01-01')",
    )
    .unwrap();
    assert!(db
        .query_row("SELECT to_regclass('user_tasks') IS NULL", params![], |r| r
            .get::<bool>(0))
        .unwrap());
    let mut url = url::Url::parse(&dsn).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    futures_executor::block_on(async {
        let store = PostgresStore::open_with_pool_size(url.as_str(), 1)
            .await
            .unwrap();
        store.migrate().await.unwrap();
        assert_eq!(version(), PostgresStore::SCHEMA_VERSION as i64);
        assert!(store.get_session("legacy").await.unwrap().is_some());
        store.connect_call("legacy", "call").await.unwrap();
        let control = ControlEvent {
            session_id: "legacy".into(),
            event_id: "change-model".into(),
            digest: "model-event".into(),
            call_id: "call".into(),
        };
        assert!(store
            .voice_control(control.clone(), ControlStep::Reserve)
            .await
            .unwrap()
            .is_none());
        store
            .voice_control(
                control.clone(),
                ControlStep::Finish(serde_json::json!({
                    "accepted":true,"control":"model","model":"fixture","modelRevision":2,
                    "text":"not persisted"
                })),
            )
            .await
            .unwrap();
        let at = now();
        let run: TaskRecord = serde_json::from_value(serde_json::json!({
            "id":"voice-1","session_id":"legacy","agent_id":"buddy","kind":"prompt","source":"live",
            "prompt":"request","status":"queued","attempts":0,"max_attempts":1,
            "run_after":at,"created_at":at,"updated_at":at,
            "options_json":"{\"notification\":\"silent\"}"
        }))
        .unwrap();
        let registration = Registration {
            intent: Intent::New,
            summary: "Verify handoff".into(),
            summary_supplied: true,
            target_id: None,
            target_alias: None,
            alias: Some("draft".into()),
            call_id: Some("call".into()),
            source_digest: Some("digest".into()),
        };
        let key = Some(("utterance", "fingerprint"));
        assert!(
            store
                .admit_request(&run, key, &Default::default(), registration.clone())
                .await
                .unwrap()
                .1
        );
        store
            .bind_voice_echo("legacy", "secondary", "digest", "voice-1")
            .await
            .unwrap();
        drop(store);
        let reopened = PostgresStore::open_with_pool_size(url.as_str(), 1)
            .await
            .unwrap();
        reopened.migrate().await.unwrap();
        reopened.connect_call("legacy", "next").await.unwrap();
        let replay = reopened
            .voice_control(
                ControlEvent {
                    call_id: "next".into(),
                    ..control
                },
                ControlStep::Read,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replay["replayed"], true);
        assert_eq!(replay["modelRevision"], 2);
        assert!(replay.get("text").is_none());
        assert!(
            !reopened
                .admit_request(&run, key, &Default::default(), registration)
                .await
                .unwrap()
                .1
        );
        let (_, id) = reopened
            .voice_receipt("legacy", "secondary", "digest")
            .await
            .unwrap()
            .unwrap();
        let tasks = reopened
            .user_tasks(Filter {
                query: Some("handoff".into()),
                limit: 5,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].id, id);
        assert_eq!(reopened.user_task(&id).await.unwrap().history.len(), 1);
        assert!(db
            .query_row(
                "SELECT notify_outcome=0 FROM tasks WHERE id='voice-1'",
                params![],
                |r| r.get::<bool>(0)
            )
            .unwrap());
    });
}

#[async_trait]
impl UserTaskStore for PostgresStore {
    async fn voice_control(
        &self,
        event: ControlEvent,
        step: ControlStep,
    ) -> Result<Option<Value>, PersistError> {
        dispatch!(self, UserTaskStore::voice_control, event, step)
    }

    async fn admit_request(
        &self,
        task: &TaskRecord,
        idempotency: Option<(&str, &str)>,
        admission: &Admission,
        registration: Registration,
    ) -> Result<(TaskRecord, bool), PersistError> {
        let task = task.clone();
        let admission = admission.clone();
        let receipt = idempotency.map(|(k, v)| (k.to_owned(), v.to_owned()));
        dispatch!(
            self,
            UserTaskStore::admit_request,
            &task,
            receipt.as_ref().map(|(k, v)| (k.as_str(), v.as_str())),
            &admission,
            registration
        )
    }
    async fn task_for_run(&self, run: &str) -> Result<Option<UserTask>, PersistError> {
        let run = run.to_owned();
        dispatch!(self, UserTaskStore::task_for_run, &run)
    }
    async fn request_thread(
        &self,
        session: &str,
        key: &str,
    ) -> Result<Option<String>, PersistError> {
        let (session, key) = (session.to_owned(), key.to_owned());
        dispatch!(self, UserTaskStore::request_thread, &session, &key)
    }
    async fn bind_voice_echo(
        &self,
        session: &str,
        key: &str,
        digest: &str,
        run: &str,
    ) -> Result<(), PersistError> {
        let (session, key, digest, run) = (
            session.to_owned(),
            key.to_owned(),
            digest.to_owned(),
            run.to_owned(),
        );
        dispatch!(
            self,
            UserTaskStore::bind_voice_echo,
            &session,
            &key,
            &digest,
            &run
        )
    }
    async fn voice_receipt(
        &self,
        session: &str,
        key: &str,
        digest: &str,
    ) -> Result<Option<(String, String)>, PersistError> {
        let (session, key, digest) = (session.to_owned(), key.to_owned(), digest.to_owned());
        dispatch!(self, UserTaskStore::voice_receipt, &session, &key, &digest)
    }
    async fn connect_call(
        &self,
        session: &str,
        call: &str,
    ) -> Result<Option<String>, PersistError> {
        let (session, call) = (session.to_owned(), call.to_owned());
        dispatch!(self, UserTaskStore::connect_call, &session, &call)
    }
    async fn user_tasks(&self, filter: Filter) -> Result<Vec<UserTask>, PersistError> {
        dispatch!(self, UserTaskStore::user_tasks, filter)
    }
    async fn voice_call_for_run(&self, run: &str) -> Result<Option<String>, PersistError> {
        let run = run.to_owned();
        dispatch!(self, UserTaskStore::voice_call_for_run, &run)
    }
    async fn task_journal(&self, id: &str, bounded: bool) -> Result<TaskDetail, PersistError> {
        let id = id.to_owned();
        dispatch!(self, UserTaskStore::task_journal, &id, bounded)
    }
    async fn edit_user_task(&self, update: TaskEdit) -> Result<UserTask, PersistError> {
        dispatch!(self, UserTaskStore::edit_user_task, update)
    }
    async fn delete_user_task(&self, id: &str) -> Result<(), PersistError> {
        let id = id.to_owned();
        dispatch!(self, UserTaskStore::delete_user_task, &id)
    }
    async fn prune_user_tasks(&self, days: u32) -> Result<usize, PersistError> {
        dispatch!(self, UserTaskStore::prune_user_tasks, days)
    }
    async fn reserve_action(&self, new: NewAction) -> Result<(Action, bool), PersistError> {
        dispatch!(self, UserTaskStore::reserve_action, new)
    }
    async fn change_action(&self, change: ActionChange) -> Result<Action, PersistError> {
        dispatch!(self, UserTaskStore::change_action, change)
    }
    async fn user_action(&self, id: &str) -> Result<Action, PersistError> {
        let id = id.to_owned();
        dispatch!(self, UserTaskStore::user_action, &id)
    }
    async fn pending_actions(&self, session: &str) -> Result<Vec<Action>, PersistError> {
        let session = session.to_owned();
        dispatch!(self, UserTaskStore::pending_actions, &session)
    }
}
