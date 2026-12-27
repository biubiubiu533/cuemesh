//! Only the fixture provider is contacted. The scheduler, store, management
//! API, owner reconciliation and external report admission are real.
use super::*;
use crate::external_wakes;
use cuemesh_persist::{
    external_wakes::ExternalEvent,
    work::{EventSource, Workspace},
};

async fn completion(f: &Fixture, origin: &TaskRecord) -> String {
    f.state
        .store
        .save_workspace(&Workspace {
            id: "studio".into(),
            name: "Studio".into(),
        })
        .await
        .unwrap();
    f.state
        .store
        .create_event_source(&EventSource {
            id: "source".into(),
            workspace_id: "studio".into(),
            secret_env: "CUEMESH_WEBHOOK_FIXTURE".into(),
            enabled: true,
        })
        .await
        .unwrap();
    let path = format!("runs/{}/external-bindings", origin.id);
    let bound = f
        .request(
            "POST",
            &path,
            json!({"source_id":"source","external_id":"job","terminal_events":["ready"]}),
            None,
            StatusCode::OK,
        )
        .await;
    let received = f
        .state
        .store
        .receive_external_event(ExternalEvent {
            source_id: "source".into(),
            external_id: "job".into(),
            event_key: "completion".into(),
            event_type: "ready".into(),
            digest: "digest".into(),
        })
        .await
        .unwrap();
    assert_eq!(received, 1);
    bound["binding_id"].as_str().unwrap().into()
}

async fn admit(f: &Fixture, run: &str) -> String {
    external_wakes::dispatch_pending(&f.state).await.unwrap();
    let bindings = f.get(&format!("runs/{run}/external-bindings")).await;
    bindings["bindings"][0]["wake_run_id"]
        .as_str()
        .unwrap()
        .into()
}

#[tokio::test]
async fn a_report_can_only_be_repeated_by_an_explicit_verified_rewind() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    let origin = f.turn(&session, "launch").await;
    let id = completion(&f, &origin).await;
    let report = admit(&f, &origin.id).await;
    assert_eq!(f.execute(&report).await.status, "completed");
    let before = &f.list(&report).await["checkpoints"][0];
    let retry = f.rewind(&report, before, "retry").await;
    assert_eq!(retry["status"], "needs_reconciliation");
    external_wakes::dispatch_pending(&f.state).await.unwrap();
    f.no_claim().await;
    assert_eq!(f.provider.calls.lock().await.len(), 2);
    assert_eq!(f.approve(&retry).await["status"], "queued");
    let done = f.execute(retry["attempt_id"].as_str().unwrap()).await;
    assert_eq!(done.status, "completed", "{:?}", done.last_error);
    assert_eq!(admit(&f, &origin.id).await, report);
    assert_eq!(f.provider.calls.lock().await.len(), 3);
    let last = f.rewind(&report, before, "cancel-retry").await;
    assert_eq!(f.approve(&last).await["status"], "queued");
    f.state
        .store
        .unbind_external(&origin.id, &id, None)
        .await
        .unwrap();
    assert_eq!(
        f.get(&format!("runs/{}", last["attempt_id"].as_str().unwrap()))
            .await["status"],
        "cancelled"
    );
    f.no_claim().await;
    assert_eq!(f.provider.calls.lock().await.len(), 3);
}

#[tokio::test]
async fn detaching_after_claim_stops_the_unsent_report_before_provider_io() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    let origin = f.turn(&session, "launch").await;
    let id = completion(&f, &origin).await;
    let report = admit(&f, &origin.id).await;
    let claimed = f.claim().await;
    assert_eq!(claimed.id, report);
    f.state
        .store
        .unbind_external(&origin.id, &id, None)
        .await
        .unwrap();
    conversations::execute_task(&f.state, claimed).await;
    assert_eq!(
        f.get(&format!("runs/{report}")).await["status"],
        "cancelled"
    );
    assert_eq!(f.provider.calls.lock().await.len(), 1);
    assert!(f.list(&report).await["checkpoints"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_held_rewind_defers_other_reports_in_the_session_without_consuming_them() {
    let f = Fixture::new().await;
    let session = open_session_for_agent(&f.state, "writer").await.unwrap();
    let origin = f.turn(&session, "launch").await;
    let other = f.turn(&session, "other work").await;
    completion(&f, &origin).await;
    let before = &f.list(&other.id).await["checkpoints"][0];
    let held = f.rewind(&other.id, before, "hold").await;
    assert_eq!(held["status"], "needs_reconciliation");
    external_wakes::dispatch_pending(&f.state).await.unwrap();
    let path = format!("runs/{}/external-bindings", origin.id);
    assert!(f.get(&path).await["bindings"][0]["wake_run_id"].is_null());
    f.no_claim().await;
    f.state
        .store
        .cancel_task(held["attempt_id"].as_str().unwrap(), &now())
        .await
        .unwrap();
    let report = admit(&f, &origin.id).await;
    assert_eq!(f.execute(&report).await.status, "completed");
    assert_eq!(f.provider.calls.lock().await.len(), 3);
}
