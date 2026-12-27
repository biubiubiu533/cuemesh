use super::*;
use std::sync::atomic::Ordering;
use tokio::time::{timeout, Duration};

async fn verify(scope: &Scope, saved: &Value, error: bool) -> Value {
    call(scope, VERIFY, json!({"handle":saved["handle"]}), error).await
}

#[tokio::test]
async fn changing_credentials_or_agent_grants_fences_the_next_provider_request() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["film"]);
    let old = connect(&scope, &upstream.profile("film")).await;
    let before = upstream.count("/repos/alpha/film");
    let items_before = upstream.count(GH_ITEMS);
    let block = upstream.block_once("/user");
    let rotate = async {
        block.entered.notified().await;
        scope
            .state
            .account_secrets
            .write()
            .unwrap()
            .insert("CUEMESH_COLLABORATION_TOKEN_FILM".into(), OTHER.into());
        block.resume.notify_one();
    };
    let (result, _) = timeout(Duration::from_secs(10), async {
        tokio::join!(verify(&scope, &old, true), rotate)
    })
    .await
    .unwrap();
    assert_eq!(result["state"], "identity_changed");
    assert_eq!(upstream.count("/repos/alpha/film"), before);
    assert_eq!(upstream.count(GH_ITEMS), items_before);

    upstream.setup(&scope, &["film"]);
    let block = upstream.block_once("/repos/alpha/film");
    let close = async {
        block.entered.notified().await;
        scope.active.store(false, Ordering::SeqCst);
        block.resume.notify_one();
    };
    let (result, _) = timeout(Duration::from_secs(10), async {
        tokio::join!(verify(&scope, &old, true), close)
    })
    .await
    .unwrap();
    assert_eq!(result["state"], "forbidden");
    assert_eq!(upstream.count(GH_ITEMS), items_before);
}

#[tokio::test]
async fn disconnect_during_identity_check_prevents_the_project_request() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["film"]);
    let saved = connect(&scope, &upstream.profile("film")).await;
    let before = upstream.count("/repos/alpha/film");
    let block = upstream.block_once("/user");
    let revoke = async {
        block.entered.notified().await;
        call(&scope, DISCONNECT, json!({"handle":saved["handle"]}), false).await;
        block.resume.notify_one();
    };
    let (result, _) = timeout(Duration::from_secs(10), async {
        tokio::join!(verify(&scope, &saved, true), revoke)
    })
    .await
    .unwrap();
    assert_eq!(result["state"], "conflict");
    assert_eq!(upstream.count("/repos/alpha/film"), before);
}

#[tokio::test]
async fn duplicate_saves_reconnect_and_replayed_disconnect_are_fenced() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["film", "next"]);
    let plan = preview(&scope, &upstream.profile("film")).await;
    let stale = preview(&scope, &upstream.profile("next")).await;
    let block = upstream.block_once(GH_ITEMS);
    let first = call(&scope, SAVE, plan.clone(), false);
    let duplicate = async {
        block.entered.notified().await;
        block.resume.notify_one();
        call(&scope, SAVE, plan.clone(), false).await
    };
    let (a, b) = timeout(Duration::from_secs(10), async {
        tokio::join!(first, duplicate)
    })
    .await
    .unwrap();
    assert_eq!(a["handle"], b["handle"]);
    assert_eq!(a["revision"], b["revision"]);
    assert_eq!(a["changed"], true);
    assert_eq!(b["changed"], false);
    assert_eq!(call(&scope, SAVE, stale, true).await["state"], "conflict");
    let same = connect(&scope, &upstream.profile("film")).await;
    assert_eq!(same["changed"], false);
    assert_eq!(same["revision"], a["revision"]);
    // A new automation connection in the same account/agent workspace must
    // read persisted state, without using a cached capability from the old run.
    let next = turn(scope.state.clone(), "buddy").await;
    assert_eq!(verify(&next, &a, false).await["handle"], a["handle"]);
    let old = json!({"handle":a["handle"]});
    assert_eq!(
        call(&next, DISCONNECT, old.clone(), false).await["changed"],
        true
    );
    assert_eq!(
        call(&next, DISCONNECT, old.clone(), false).await["changed"],
        false
    );
    assert_eq!(verify(&scope, &a, true).await["state"], "not_connected");
    assert_eq!(call(&scope, SAVE, plan, true).await["state"], "conflict");
    let replacement = connect(&next, &upstream.profile("film")).await;
    assert_ne!(a["handle"], replacement["handle"]);
    assert_eq!(
        call(&scope, DISCONNECT, old, true).await["state"],
        "conflict"
    );
    assert_eq!(verify(&next, &replacement, false).await["verified"], true);
}

#[tokio::test]
async fn failed_staged_replacement_never_publishes_and_preserves_the_prior_revision() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["film", "next"]);
    let old = connect(&scope, &upstream.profile("film")).await;
    let target = upstream.profile("next")["target"].clone();
    let preview = call(&scope, PREVIEW, json!({"target":target}), false).await;
    assert_eq!(preview["operation"], "replace");
    assert_eq!(preview["previous"]["target"], old["target"]);
    assert_eq!(preview["previous"]["handle"], old["handle"]);
    let plan = json!({"target":target,"preview_id":preview["preview_id"]});
    let path = "/repos/alpha/next/issues";
    upstream.force(
        path,
        StatusCode::FORBIDDEN,
        json!({"private":"secret-in-error"}),
    );
    let block = upstream.block_once(path);
    let save = call(&scope, SAVE, plan.clone(), true);
    let inspect = async {
        block.entered.notified().await;
        let active = verify(&scope, &old, false).await;
        assert_eq!(active["revision"], old["revision"]);
        block.resume.notify_one();
    };
    let (failed, _) = timeout(Duration::from_secs(10), async {
        tokio::join!(save, inspect)
    })
    .await
    .unwrap();
    assert_eq!(failed["state"], "insufficient_permissions");
    assert_eq!(failed["verified"], false);
    assert_eq!(
        verify(&scope, &old, false).await["revision"],
        old["revision"]
    );
    upstream.clear();
    let new = call(&scope, SAVE, plan, false).await;
    assert_eq!(new["target"]["project_id"], "next");
    assert_eq!(verify(&scope, &old, true).await["state"], "not_connected");
}

#[tokio::test]
async fn revocation_while_a_read_or_replacement_is_in_flight_is_effective() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["film", "next"]);
    let old = connect(&scope, &upstream.profile("film")).await;
    let block = upstream.block_once(GH_ITEMS);
    let list = call(&scope, LIST, json!({"handle":old["handle"]}), true);
    let revoke = async {
        block.entered.notified().await;
        scope
            .state
            .account_secrets
            .write()
            .unwrap()
            .insert(PROFILES.into(), "[]".into());
        block.resume.notify_one();
    };
    let (result, _) = timeout(Duration::from_secs(10), async {
        tokio::join!(list, revoke)
    })
    .await
    .unwrap();
    assert_eq!(result["state"], "adapter_absent");
    assert!(result.get("items").is_none());
    let before = upstream.count(GH_ITEMS);
    assert_eq!(verify(&scope, &old, true).await["state"], "adapter_absent");
    assert_eq!(upstream.count(GH_ITEMS), before);

    upstream.setup(&scope, &["film", "next"]);
    let plan = preview(&scope, &upstream.profile("next")).await;
    let block = upstream.block_once("/repos/alpha/next/issues");
    let save = call(&scope, SAVE, plan, true);
    let revoke = async {
        block.entered.notified().await;
        call(&scope, DISCONNECT, json!({"handle":old["handle"]}), false).await;
        block.resume.notify_one();
    };
    let (result, _) = timeout(Duration::from_secs(10), async {
        tokio::join!(save, revoke)
    })
    .await
    .unwrap();
    assert_eq!(result["state"], "conflict");
    assert_eq!(verify(&scope, &old, true).await["state"], "not_connected");
}

#[tokio::test]
async fn distinguishes_provider_failures_and_never_echoes_responses_or_credentials() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["film"]);
    let saved = connect(&scope, &upstream.profile("film")).await;
    for (code, expected) in [
        (401, "missing_authorization"),
        (403, "insufficient_permissions"),
        (404, "project_unavailable"),
        (429, "rate_limited"),
        (503, "unreachable"),
        (302, "invalid_response"),
        (200, "invalid_response"),
    ] {
        upstream.force(
            "/user",
            StatusCode::from_u16(code).unwrap(),
            json!({"error":"secret-in-error","login":GITHUB,"id":2}),
        );
        let report = verify(&scope, &saved, true).await;
        assert_eq!(report["state"], expected);
        assert_eq!(report["verified"], false);
    }
    assert_eq!(upstream.count("/unexpected"), 0);
    upstream.force(
        GH_ITEMS,
        StatusCode::FORBIDDEN,
        json!({"private":"secret-in-error"}),
    );
    upstream.force("/user", StatusCode::OK, json!({"id":9,"login":"editor"}));
    let denied = call(&scope, CAPS, json!({"refresh":true}), false).await;
    let denied_domain = &denied["domains"]["collaboration"];
    assert_eq!(denied_domain["read"], false);
    assert_eq!(
        denied_domain["providers"][1]["state"],
        "insufficient_permissions"
    );
    let actions = denied_domain["supported_actions"].as_array().unwrap();
    assert!(!actions.contains(&json!(LIST)) && !actions.contains(&json!(SAVE)));
    assert!(actions.contains(&json!(DISCONNECT)));
    assert!(denied["tools"]["unavailable"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["domain"] == "collaboration" && entry["name"] == LIST));
    upstream.clear();
    let before = upstream.count(GH_ITEMS);
    upstream.force(
        "/user",
        StatusCode::OK,
        json!({"id":10,"login":"different"}),
    );
    assert_eq!(
        verify(&scope, &saved, true).await["state"],
        "identity_changed"
    );
    assert_eq!(upstream.count(GH_ITEMS), before);
    upstream.clear();
    upstream.force(GH_ITEMS, StatusCode::OK, json!([{
        "number":7,"title":"secret-in-error","state":"open","repository_url":format!("{}/repos/beta/film", upstream.origin)
    }]));
    assert_eq!(
        verify(&scope, &saved, true).await["state"],
        "scope_mismatch"
    );
    upstream.force(
        GH_ITEMS,
        StatusCode::OK,
        json!({"payload":"x".repeat(1024 * 1024)}),
    );
    assert_eq!(
        verify(&scope, &saved, true).await["state"],
        "invalid_response"
    );
    upstream.clear();

    let key = "CUEMESH_COLLABORATION_TOKEN_FILM";
    let before = upstream.count("/user");
    scope
        .state
        .account_secrets
        .write()
        .unwrap()
        .insert(key.into(), String::new());
    let capabilities = call(&scope, CAPS, json!({"refresh":true}), false).await;
    let domain = &capabilities["domains"]["collaboration"];
    assert_eq!(domain["providers"][1]["state"], "missing_authorization");
    assert_eq!(domain["read"], false);
    assert!(!domain["supported_actions"]
        .as_array()
        .unwrap()
        .contains(&json!(LIST)));
    assert_eq!(
        verify(&scope, &saved, true).await["state"],
        "missing_authorization"
    );
    assert_eq!(upstream.count("/user"), before);
    scope
        .state
        .account_secrets
        .write()
        .unwrap()
        .insert(key.into(), "fixture-revoked".into());
    assert_eq!(
        verify(&scope, &saved, true).await["state"],
        "missing_authorization"
    );
    let fresh = turn(scope.state.clone(), "buddy").await;
    assert_eq!(
        verify(&fresh, &saved, true).await["state"],
        "missing_authorization"
    );
    upstream.setup(&scope, &["film"]);
    assert_eq!(verify(&fresh, &saved, false).await["verified"], true);
    upstream.stop().await;
    assert_eq!(verify(&scope, &saved, true).await["state"], "unreachable");
    let offline = call(&scope, DISCOVER, json!({}), false).await;
    assert_eq!(offline["providers"][1]["state"], "unreachable");
    assert_eq!(offline["read"], false);
}

#[tokio::test]
async fn rejects_untrusted_input_preview_drift_wrong_turn_and_changed_origin() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["film", "next"]);
    let film = upstream.profile("film");
    let plan = preview(&scope, &film).await;
    let mut injected = film["target"].clone();
    injected["credential_ref"] = json!("CUEMESH_TOKEN");
    assert_eq!(
        call(&scope, PREVIEW, json!({"target":injected}), true).await["state"],
        "adapter_absent"
    );
    for field in [
        "token",
        "url",
        "secret_ref",
        "account",
        "agent_id",
        "secret-in-error",
    ] {
        let mut args = json!({"target":film["target"]});
        args["target"][field] = json!("secret-in-error");
        assert_eq!(
            call(&scope, PREVIEW, args, true).await["state"],
            "invalid_input"
        );
    }
    let mut forged = plan.clone();
    forged["target"] = upstream.profile("next")["target"].clone();
    assert_eq!(
        call(&scope, SAVE, forged, true).await["state"],
        "stale_preview"
    );
    let other = turn(scope.state.clone(), "buddy").await;
    assert_eq!(
        call(&other, SAVE, plan.clone(), true).await["state"],
        "stale_preview"
    );
    upstream.force("/user", StatusCode::OK, json!({"id":17,"login":"other"}));
    assert_eq!(
        call(&scope, SAVE, plan.clone(), true).await["state"],
        "stale_preview"
    );
    upstream.clear();
    let old = call(&scope, SAVE, plan, false).await;
    upstream.setup(&scope, &["next"]);
    let replacement = call(
        &scope,
        PREVIEW,
        json!({"target":upstream.profile("next")["target"]}),
        false,
    )
    .await;
    assert_eq!(replacement["operation"], "replace");
    assert!(replacement["previous"]["target"].is_null());
    assert!(!replacement.to_string().contains("film"));
    let unapproved = Upstream::open().await;
    unapproved.setup(&scope, &["film"]);
    assert_eq!(
        verify(&scope, &old, true).await["state"],
        "identity_changed"
    );
    assert_eq!(unapproved.count("/user"), 0);
    for origin in [
        "http://not-loopback.invalid",
        "https://name:secret-in-error@example.org",
        "https://example.org/path",
        "https://example.org?token=secret-in-error",
        "https://example.org#fragment",
    ] {
        let mut bad = film.clone();
        bad["origin"] = json!(origin);
        scope
            .state
            .account_secrets
            .write()
            .unwrap()
            .insert(PROFILES.into(), json!([bad]).to_string());
        assert_eq!(
            call(&scope, DISCOVER, json!({}), true).await["state"],
            "configuration"
        );
    }
}

#[tokio::test]
async fn turn_filters_fail_closed_for_missing_claims_and_forged_voice_source() {
    let upstream = Upstream::open().await;
    let scope = turn(state().await, "buddy").await;
    upstream.setup(&scope, &["film"]);
    let mut stale = scope.clone();
    stale.lease_generation += 1;
    let mut no_owner = scope.clone();
    no_owner.state.token = None;
    let mut other = scope.clone();
    other.agent = "other".into();
    for denied in [&stale, &no_owner, &other] {
        let list = invoke(denied, "tools/list", json!({})).await;
        assert!(!list.to_string().contains(DISCOVER));
        let caps = call(denied, CAPS, json!({"refresh":true}), false).await;
        assert_eq!(caps["domains"]["collaboration"]["state"], "filtered");
        assert_eq!(
            call(denied, DISCOVER, json!({}), true).await["state"],
            "forbidden"
        );
    }
    let mut task = scope
        .state
        .store
        .get_task(&scope.run)
        .await
        .unwrap()
        .unwrap();
    for source in ["live", "api", "schedule"] {
        task.source = source.into();
        scope.state.store.upsert_task(&task).await.unwrap();
        assert!(scope.live_task().await.is_ok());
        assert_eq!(
            call(&scope, DISCOVER, json!({}), true).await["state"],
            "forbidden"
        );
    }
    assert_eq!(upstream.count("/user"), 0);
    scope.active.store(false, Ordering::SeqCst);
    assert!(!super::super::authorized(&scope).await);
}
