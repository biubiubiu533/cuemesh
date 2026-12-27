//! Store contracts shared by SQLite and an isolated PostgreSQL database.

use cuemesh_core::{EventRecord, MessageRecord, SessionRecord, TaskRecord, UsageRecord};
use cuemesh_persist::{Bot, BotSchedule, InboxFilter, PostgresStore, SqliteStore, Store};
use serde_json::{json, Value};

const START: &str = "2026-01-01T00:00:00Z";
const RUNNING: &str = "2026-01-01T00:00:01Z";
const END: &str = "2026-01-01T00:00:02Z";
const EXPIRE: &str = "2026-01-01T00:01:00Z";

async fn inbox(store: &dyn Store) -> Value {
    store
        .inbox_page(InboxFilter {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn queue(store: &dyn Store, id: &str, kind: &str, policy: Value) -> TaskRecord {
    let mut task: TaskRecord = serde_json::from_value(json!({
        "id":id,"agent_id":"watcher","kind":kind,"source":"schedule",
        "prompt":"do not infer silent or ALERT from the prompt", "status":"queued",
        "attempts":0,"max_attempts":1,"run_after":START,"created_at":START,"updated_at":START
    }))
    .unwrap();
    if kind == "team" {
        task.source = "bot-schedule".into();
        task.context = Some(json!({"instance_id":"fixture"}));
    } else {
        task.session_id = Some(format!("session-{id}"));
        store
            .upsert_session(&SessionRecord {
                id: task.session_id.clone().unwrap(),
                agent_id: task.agent_id.clone(),
                status: "open".into(),
                created_at: START.into(),
                updated_at: START.into(),
                closed_at: None,
            })
            .await
            .unwrap();
    }
    if !policy.is_null() {
        task.options_json = Some(json!({"notification":policy}).to_string());
    }
    store.enqueue_task(&task, None).await.unwrap();
    task
}

async fn claim(store: &dyn Store, queued: &TaskRecord) -> TaskRecord {
    let task = store
        .claim_next_task(START, EXPIRE, "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.id, queued.id);
    assert_eq!(task.notification(), queued.notification());
    task
}

fn message(task: &TaskRecord, role: &str, content: &str) -> MessageRecord {
    MessageRecord {
        id: format!("msg_{}_{role}", task.id),
        session_id: task.session_id.clone().unwrap(),
        role: role.into(),
        content: content.into(),
        context: None,
        seq: 0,
        created_at: RUNNING.into(),
    }
}

fn event(task: &TaskRecord, kind: &str, request: &str) -> EventRecord {
    EventRecord {
        id: format!("evt_{}_{kind}_{request}", task.id),
        session_id: task.session_id.clone().unwrap(),
        seq: 0,
        event_type: kind.into(),
        data: json!({"run_id": task.id, "approval_id":request, "title":"Please confirm", "channel_id":"local"}),
        created_at: RUNNING.into(),
    }
}

async fn complete(store: &dyn Store, mut task: TaskRecord, status: &str, output: Option<&str>) {
    task.status = status.into();
    task.updated_at = END.into();
    task.completed_at = Some(END.into());
    let reply = output.map(|text| message(&task, "assistant", text));
    let usage = output.map(|_| UsageRecord {
        measurement: Default::default(),
        id: format!("usage-{}", task.id),
        session_id: task.session_id.clone(),
        agent_id: task.agent_id.clone(),
        provider: "test".into(),
        model: "fixture".into(),
        source: task.source.clone(),
        input_tokens: 1,
        output_tokens: 2,
        input_bytes: 3,
        output_bytes: 4,
        cost_micros: 0,
        created_at: END.into(),
    });
    assert!(store
        .finish_claimed_task(&task, reply.as_ref(), usage.as_ref())
        .await
        .unwrap());
    assert!(!store
        .finish_claimed_task(&task, reply.as_ref(), usage.as_ref())
        .await
        .unwrap());
}

async fn quiet_history(store: &dyn Store) {
    let queued = queue(store, "quiet", "prompt", json!("silent")).await;
    let task = claim(store, &queued).await;
    assert!(store
        .start_prompt_attempt(&task, &message(&task, "user", &task.prompt))
        .await
        .unwrap());
    assert!(store
        .append_prompt_delta(&task, &event(&task, "prompt.delta", "progress"))
        .await
        .unwrap());
    complete(store, task, "completed", Some("normal result")).await;
}

async fn check_history(store: &dyn Store) {
    assert_eq!(
        store.get_task("quiet").await.unwrap().unwrap().status,
        "completed"
    );
    let messages = store.list_messages("session-quiet").await.unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[1].content, "normal result");
    assert!(store
        .list_usage()
        .await
        .unwrap()
        .iter()
        .any(|u| u.id == "usage-quiet" && u.output_tokens == 2));
    let events = store.list_events("session-quiet", -1).await.unwrap();
    for kind in [
        "prompt.queued",
        "prompt.started",
        "message.created",
        "prompt.delta",
        "prompt.completed",
    ] {
        assert!(
            events.iter().any(|e| e.event_type == kind),
            "missing {kind}"
        );
    }
    let page = inbox(store).await;
    assert_eq!(page["items"], json!([]));
    assert_eq!(page["counts"]["active_unread"], 0);
    assert_eq!(page["sync_cursor"], 0);
    assert!(store.inbox_changes(0).await.unwrap().is_empty());
}

async fn check_outcomes(store: &dyn Store) {
    let failures = json!({"mode":"on_condition","conditions":["failed"]});
    let other =
        json!({"mode":"on_condition","conditions":["cancelled",{"result_contains":"ALERT"}]});
    for (id, policy, status, output, expected) in [
        ("default", Value::Null, "completed", Some("OK"), 2),
        ("always", json!("always"), "completed", Some("OK"), 2),
        ("failed", json!("silent"), "failed", None, 1),
        ("only-fail", failures.clone(), "failed", None, 1),
        ("no-fail", failures.clone(), "completed", Some("failed"), 0),
        ("no-cancel", failures, "cancelled", None, 0),
        ("cancel", other.clone(), "cancelled", None, 1),
        ("ignore-fail", other.clone(), "failed", None, 0),
        ("miss", other.clone(), "completed", Some("alert"), 0),
        ("hit", other.clone(), "completed", Some("disk ALERT"), 1),
        ("legacy-cancel", Value::Null, "cancelled", None, 0),
    ] {
        let before = inbox(store).await["sync_cursor"].as_i64().unwrap();
        let queued = queue(store, id, "prompt", policy).await;
        if status == "cancelled" {
            store.cancel_task(id, END).await.unwrap();
        } else {
            complete(store, claim(store, &queued).await, status, output).await;
        }
        assert_eq!(
            store.inbox_changes(before).await.unwrap().len(),
            expected,
            "{id}"
        );
        if expected > 0 {
            let item = store
                .inbox_item(&format!("run_outcome:{id}"))
                .await
                .unwrap();
            assert_eq!(item["target"]["run_id"], id);
            assert!(item["unread"].as_bool().unwrap());
            if id == "hit" {
                assert_eq!(item["preview"], "disk ALERT");
            }
        }
    }

    for (id, policy, status, text, notify) in [
        ("team-ok", json!("silent"), "completed", "OK", false),
        ("team-fail", json!("silent"), "failed", "", true),
        ("team-cancel", other.clone(), "cancelled", "", true),
        ("team-miss", other.clone(), "completed", "OK", false),
        ("team-hit", other, "completed", "ALERT", true),
        ("team-default", Value::Null, "completed", "OK", true),
    ] {
        let queued = queue(store, id, "team", policy).await;
        let task = claim(store, &queued).await;
        let checkpoint = json!({"results":[{"id":"ALERT","output":{"text":text}}]});
        store
            .checkpoint_team_task(&task, RUNNING, 0, checkpoint.clone())
            .await
            .unwrap();
        complete(store, task, status, None).await;
        assert_eq!(
            store.settings(&format!("team-run:{id}")).await.unwrap().1,
            checkpoint
        );
        let item = store.inbox_item(&format!("run_outcome:{id}")).await;
        assert_eq!(item.is_ok(), notify, "{id}");
        if notify {
            assert_eq!(item.unwrap()["target"]["team_run_id"], id);
        }
    }
}

async fn check_schedule_storage(store: &dyn Store) {
    let bot = Bot {
        id: "checks".into(),
        revision: 0,
        config: serde_json::from_value(json!({"name":"Checks","agent_id":"watcher",
            "workflow_id":"check","instance_id":"fixture","enabled":true,"notification":"silent"}))
        .unwrap(),
    };
    let bot = store.save_bot(&bot).await.unwrap();
    let schedule = BotSchedule {
        id: "morning".into(),
        bot_id: bot.id.clone(),
        revision: 0,
        next_run_at_unix: 60,
        config: serde_json::from_value(json!({
            "calendar":{"timezone":"UTC","local_time":"08:00:00","weekdays":[1,2,3,4,5]},
            "enabled":true,"notification":"always"
        }))
        .unwrap(),
        last_run_id: None,
        last_error: None,
    };
    let mut saved = store.save_bot_schedule(&schedule).await.unwrap();
    assert_eq!(
        serde_json::to_value(saved.config.notification.as_ref()).unwrap(),
        "always"
    );
    saved.config.notification = None;
    saved.next_run_at_unix = 3600;
    store.save_bot_schedule(&saved).await.unwrap();
    let (bot, schedule) = store.due_bot_schedules(60).await.unwrap().pop().unwrap();
    assert_eq!(
        serde_json::to_value(&bot.config.notification).unwrap(),
        "silent"
    );
    assert!(schedule.config.calendar.is_some());
    assert!(schedule.config.notification.is_none());
    assert_eq!(schedule.next_run_at_unix, 60);
}

async fn check_attention(store: &dyn Store) {
    let queued = queue(store, "attention", "prompt", json!("silent")).await;
    let task = claim(store, &queued).await;
    for (kind, request) in [
        ("prompt.approval.requested", "decision"),
        ("prompt.input.requested", "answer"),
        ("openmausbot.needs_approval", "remote"),
    ] {
        assert!(store
            .append_prompt_delta(&task, &event(&task, kind, request))
            .await
            .unwrap());
    }
    let page = inbox(store).await;
    assert_eq!(page["counts"]["pending_approvals"], 3);
    assert_eq!(page["items"][0]["target"]["run_id"], "attention");
    assert_eq!(page["items"][0]["pending"], true);
    assert!(store
        .append_prompt_delta(&task, &event(&task, "prompt.approval.resolved", "decision"))
        .await
        .unwrap());
    assert_eq!(inbox(store).await["counts"]["pending_approvals"], 2);
    complete(store, task.clone(), "completed", Some("OK")).await;
    assert_eq!(inbox(store).await["counts"]["pending_approvals"], 0);
    assert!(store.inbox_item("run_outcome:attention").await.is_err());
    let failure = event(&task, "channel.reply.failed", "delivery");
    store.append_event(&failure).await.unwrap();
    let issue = store
        .inbox_item(&format!("delivery_issue:{}", failure.id))
        .await
        .unwrap();
    assert_eq!(issue["kind"], "delivery_issue");
    assert_eq!(issue["target"]["run_id"], "attention");
    assert_eq!(issue["target"]["channel_id"], "local");
}

#[tokio::test]
async fn sqlite_notifications_survive_restart_and_legacy_backfill() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("notify.sqlite");
    {
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
        quiet_history(&store).await;
    }
    {
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
        check_history(&store).await;
        check_outcomes(&store).await;
        check_attention(&store).await;
        check_schedule_storage(&store).await;
    }
    // A restored, unversioned store must not seed conversations or team results
    // for runs which deliberately skipped them.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("PRAGMA user_version=0")
        .unwrap();
    let store = SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    for id in [
        "conversation:session-quiet",
        "run_outcome:team-ok",
        "run_outcome:team-miss",
    ] {
        assert!(store.inbox_item(id).await.is_err(), "backfilled {id}");
    }
}

#[tokio::test]
async fn sqlite_replaces_pre_policy_triggers_without_resetting_the_inbox() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade.sqlite");
    let before = {
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
        let run = queue(&store, "old", "prompt", Value::Null).await;
        complete(
            &store,
            claim(&store, &run).await,
            "completed",
            Some("previous reply"),
        )
        .await;
        inbox(&store).await
    };
    rusqlite::Connection::open(&path).unwrap().execute_batch(
        "DROP TRIGGER inbox_conversation;
         DROP TRIGGER inbox_run_outcome;
         DROP TRIGGER inbox_team_outcome;
         DROP INDEX inbox_pending_requests;
         ALTER TABLE tasks DROP COLUMN notify_outcome;
         ALTER TABLE bot_schedules DROP COLUMN notification_json;
         CREATE TRIGGER inbox_conversation AFTER INSERT ON events BEGIN SELECT RAISE(ABORT,'old trigger'); END;
         CREATE TRIGGER inbox_run_outcome AFTER INSERT ON events BEGIN SELECT RAISE(ABORT,'old trigger'); END;
         CREATE TRIGGER inbox_team_outcome AFTER UPDATE OF status ON tasks BEGIN SELECT RAISE(ABORT,'old trigger'); END;
         PRAGMA user_version=3;"
    ).unwrap();
    let store = SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    quiet_history(&store).await;
    assert_eq!(inbox(&store).await, before);
    assert!(store.bot_schedules("missing").await.unwrap().is_empty());
}

#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn postgres_notification_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let schema = format!("notifications_{}", std::process::id());
    let mut raw = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    raw.batch_execute(&format!("CREATE SCHEMA {schema}"))
        .unwrap();
    let mut url = url::Url::parse(&dsn).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    futures_executor::block_on(postgres_contract(url.as_str()));
}

async fn postgres_contract(dsn: &str) {
    {
        let store = PostgresStore::open_with_pool_size(dsn, 1).await.unwrap();
        store.migrate().await.unwrap();
        quiet_history(&store).await;
    }
    let store = PostgresStore::open_with_pool_size(dsn, 1).await.unwrap();
    store.migrate().await.unwrap();
    check_history(&store).await;
    check_outcomes(&store).await;
    check_attention(&store).await;
    check_schedule_storage(&store).await;
}
