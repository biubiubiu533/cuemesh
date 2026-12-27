use super::*;

#[tokio::test]
async fn concurrent_key_rotation_is_bounded_and_never_uses_stale_keys() {
    let f = Fixture::new().await;
    let old = f.jwt();
    read(&f.app, ME, &old, StatusCode::OK).await;
    let next = Key::new("new");
    let new = next.issue(&claims(&f.issuer));
    f.issuer
        .publish(StatusCode::OK, json!({"keys":[next.jwk()]}));
    let check = || read(&f.app, ME, &new, StatusCode::OK);
    tokio::join!(check(), check(), check(), check());
    read(&f.app, ME, &old, StatusCode::UNAUTHORIZED).await;
    assert_eq!(f.issuer.requests(), 2);

    // Advance only the JWKS cache clock, never the actual issuer or HTTP timers.
    f.issuer.publish(
        StatusCode::BAD_GATEWAY,
        json!({"error":"private diagnostic"}),
    );
    advance_clock(61).await;
    let failure = read(&f.app, ME, &new, StatusCode::SERVICE_UNAVAILABLE).await;
    assert!(!failure.to_string().contains("private diagnostic"));
    read(&f.app, ME, &new, StatusCode::SERVICE_UNAVAILABLE).await;
    assert_eq!(f.issuer.requests(), 3);
    read(&f.app, ME, OWNER, StatusCode::OK).await;
    read(&f.app, ME, &f.alice, StatusCode::OK).await;
    assert_eq!(f.issuer.requests(), 3);
    advance_clock(6).await;
    f.issuer
        .publish(StatusCode::OK, json!({"keys":[next.jwk()]}));
    read(&f.app, ME, &new, StatusCode::OK).await;
    assert_eq!(f.issuer.requests(), 4);
}

async fn advance_clock(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn refuses_non_signing_or_ambiguous_keys_and_broken_jwks() {
    let f = Fixture::new().await;
    let jwt = f.jwt();
    for (field, value) in [
        ("use", json!("enc")),
        ("alg", json!("RS256")),
        ("key_ops", json!(["encrypt"])),
        ("crv", json!("P-384")),
    ] {
        let mut key = f.key.jwk();
        key[field] = value;
        f.issuer.publish(StatusCode::OK, json!({"keys":[key]}));
        read(&f.app, ME, &jwt, StatusCode::SERVICE_UNAVAILABLE).await;
        advance_clock(6).await;
    }
    let key = f.key.jwk();
    for document in [
        json!({"keys":[key, key]}),
        json!({"keys":[]}),
        json!({"wrong":true}),
        json!({"keys":[key],"padding":"x".repeat(256*1024)}),
    ] {
        f.issuer.publish(StatusCode::OK, document);
        read(&f.app, ME, &jwt, StatusCode::SERVICE_UNAVAILABLE).await;
        advance_clock(6).await;
    }
    assert_eq!(f.issuer.requests(), 8);
}

#[tokio::test]
async fn disabling_removing_and_replacing_the_mapping_applies_on_the_next_request() {
    let f = Fixture::new().await;
    let token = f.jwt();
    let mut config = policy(&f.issuer);
    read(&f.app, ME, &token, StatusCode::OK).await;
    config["mappings"][0]["enabled"] = json!(false);
    f.configure(&config);
    read(&f.app, ME, &token, StatusCode::UNAUTHORIZED).await;
    read(&f.app, ME, &f.alice, StatusCode::OK).await;
    config["mappings"][0]["enabled"] = json!(true);
    config["mappings"][0]["account_id"] = json!("missing");
    f.configure(&config);
    read(&f.app, ME, &token, StatusCode::UNAUTHORIZED).await;
    config["mappings"][0]["account_id"] = json!("bob");
    f.configure(&config);
    let current = read(&f.app, ME, &token, StatusCode::OK).await;
    assert_eq!(current["account_id"], "bob");
    config["mappings"] = json!([]);
    f.configure(&config);
    read(&f.app, ME, &token, StatusCode::UNAUTHORIZED).await;
    std::fs::remove_file(&f.file).unwrap();
    read(&f.app, ME, &token, StatusCode::SERVICE_UNAVAILABLE).await;
    std::fs::write(&f.file, "{").unwrap();
    read(&f.app, ME, &token, StatusCode::SERVICE_UNAVAILABLE).await;
    read(&f.app, ME, OWNER, StatusCode::OK).await;
    f.configure(&policy(&f.issuer));
    assert_eq!(
        read(&f.app, ME, &token, StatusCode::OK).await["account_id"],
        "alice"
    );
}

#[tokio::test]
async fn owner_rotation_revokes_assertions_across_restart_and_delete_is_immediate() {
    let f = Fixture::new().await;
    let old = f.jwt();
    let mut timeless = claims(&f.issuer);
    timeless.as_object_mut().unwrap().remove("iat");
    let without_iat = f.key.issue(&timeless);
    read(&f.app, ME, &old, StatusCode::OK).await;
    read(&f.app, ME, &without_iat, StatusCode::OK).await;
    let rotate = bearer(Request::post("/api/v1/accounts/alice/rotate-token"), OWNER);
    let receipt = call(&f.app, rotate, None, StatusCode::OK).await;
    let new_static = receipt["token"].as_str().unwrap();
    let restart = history::state()
        .await
        .with_accounts_directory(f._dir.path().join("accounts"))
        .with_identity_file(f.file.clone())
        .unwrap();
    for app in [&f.app, &router(restart)] {
        for revoked in [&old, &without_iat, &f.alice] {
            read(app, ME, revoked, StatusCode::UNAUTHORIZED).await;
        }
        read(app, ME, new_static, StatusCode::OK).await;
        read(app, ME, &f.bob, StatusCode::OK).await;
    }

    // NumericDate has second precision. A fresh assertion must come from a
    // strictly later second, including on systems where rotation is very fast.
    let until_next_second = 1001 - Utc::now().timestamp_subsec_millis();
    tokio::time::sleep(Duration::from_millis(until_next_second.into())).await;
    let mut after = claims(&f.issuer);
    after["iat"] = json!(Utc::now().timestamp());
    let fresh = f.key.issue(&after);
    read(&f.app, ME, &fresh, StatusCode::OK).await;
    call(
        &f.app,
        bearer(Request::delete("/api/v1/accounts/alice"), OWNER),
        None,
        StatusCode::OK,
    )
    .await;
    read(&f.app, ME, &fresh, StatusCode::UNAUTHORIZED).await;
    read(&f.app, ME, new_static, StatusCode::UNAUTHORIZED).await;
}

#[tokio::test]
async fn no_provider_preserves_loopback_but_a_configured_listener_requires_credentials() {
    let f = Fixture::new().await;
    let mut local = history::state().await;
    local.token = None;
    let old = router(local);
    let owner = call(&old, Request::get(ME), None, StatusCode::OK).await;
    assert_eq!(owner["auth_method"], "loopback");
    assert_eq!(owner["account_id"], "default");
    assert_eq!(owner.as_object().unwrap().len(), 5);
    let local = read(&f.app, ME, &f.alice, StatusCode::OK).await;
    assert_eq!(local["auth_method"], "static_token");
    assert_eq!(local["account_id"], "alice");
    assert_eq!(local.as_object().unwrap().len(), 5);

    let mut state = f.state.clone();
    state.token = None;
    let app = router(state);
    for path in [ME, "/api/v1/super-agent/events", "/api/v1/sessions"] {
        call(
            &app,
            Request::get(path).header("x-cuemesh-user-id", "owner"),
            None,
            StatusCode::UNAUTHORIZED,
        )
        .await;
    }
    read(&app, ME, "not-a-jwt", StatusCode::UNAUTHORIZED).await;
    read(&app, ME, &f.alice, StatusCode::OK).await;
    read(&app, ME, &f.jwt(), StatusCode::OK).await;
    f.issuer.publish(StatusCode::SERVICE_UNAVAILABLE, json!({}));
    advance_clock(61).await;
    read(&app, ME, &f.jwt(), StatusCode::SERVICE_UNAVAILABLE).await;
}

#[tokio::test]
async fn invalid_assertions_never_inherit_an_owner_cookie_or_second_credential() {
    let f = Fixture::new().await;
    let response = f
        .app
        .clone()
        .oneshot(
            bearer(Request::post("/api/v1/web-auth"), OWNER)
                .header("sec-fetch-site", "same-origin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let cookie = response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    let signed_in = |path: &str| {
        Request::get(path)
            .header("sec-fetch-site", "same-origin")
            .header(header::COOKIE, cookie)
    };
    let owner = call(&f.app, signed_in(ME), None, StatusCode::OK).await;
    assert_eq!(owner["account_id"], "default");
    let jwt = f.jwt();
    let user = call(&f.app, bearer(signed_in(ME), &jwt), None, StatusCode::OK).await;
    assert_eq!(user["account_id"], "alice");
    let revoked = Key::new("one").issue(&claims(&f.issuer));
    for request in [
        bearer(signed_in(ME), &revoked),
        bearer(signed_in("/a/missing/"), &revoked),
        bearer(signed_in("/a/missing/"), "default.missing.1.2.invalid"),
        bearer(Request::get(ME), &revoked).header("x-cuemesh-token", OWNER),
        bearer(bearer(Request::get(ME), OWNER), &jwt),
        bearer(Request::get(ME), &jwt).header("x-cuemesh-token", &f.bob),
        signed_in(ME).header("x-cuemesh-token", &jwt),
        signed_in(&format!("/api/v1/sessions/test/events?access_token={jwt}")),
    ] {
        call(&f.app, request, None, StatusCode::UNAUTHORIZED).await;
    }
    call(
        &f.app,
        bearer(Request::post("/api/v1/web-auth/pair"), &jwt),
        None,
        StatusCode::FORBIDDEN,
    )
    .await;
}
