use super::*;
use crate::{context_recall::tests::state, router};
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::routing::post;
use axum::Router;
use cuemesh_core::platform::AuthMethod;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

const UPDATE: &str = "/api/v1/personal/maya/memory/update";
const RECALL: &str = "/api/v1/personal/maya/memory/recall?q=amber";
const OWNER: &str = "Bearer owner-fixture";

async fn request(
    app: &Router,
    path: &str,
    body: Option<Value>,
    auth: bool,
) -> (StatusCode, HeaderMap, Value) {
    let mut req = Request::builder().uri(path);
    if auth {
        req = req.header(header::AUTHORIZATION, OWNER);
    }
    let req = match body {
        Some(data) => req
            .method("POST")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(data.to_string())),
        None => req.body(Body::empty()),
    }
    .unwrap();
    let (parts, body) = app.clone().oneshot(req).await.unwrap().into_parts();
    let bytes = to_bytes(body, 65_536).await.unwrap();
    (
        parts.status,
        parts.headers,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn binding(port: u16) -> Value {
    json!([{
        "kind":"agent","scope":"maya","port":port,"instance":"isolated","token_env":"LOCAL_BRIDGE",
        "allow":["write","read","search","forget"],"capabilities":["write","read","search","forget"],
        "allow_egress":true
    }])
}

#[tokio::test]
async fn owner_uses_one_scoped_receipt_and_never_sends_local_material() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("personal");
    std::fs::create_dir(&root).unwrap();
    let state = state().await.with_personal_directory(root.clone());
    state
        .account_secrets
        .write()
        .unwrap()
        .insert("LOCAL_BRIDGE".into(), "fixture".into());
    let app = router(state);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = binding(socket.local_addr().unwrap().port());
    let configure =
        |v: &Value| std::fs::write(root.join(".memory-bindings.json"), v.to_string()).unwrap();
    configure(&config);
    let calls = Arc::new(Mutex::new(Vec::<Value>::new()));
    let seen = calls.clone();
    let upstream = Router::new().route("/v1/memory", post(move |Json(message): Json<Value>| {
        let seen = seen.clone();
        async move {
            let mut requests = seen.lock().unwrap();
            requests.push(message.clone());
            // A stale upstream continues to return deleted text.
            let hits = if message["op"] == "search" { json!([requests[0]["args"]]) } else { json!([]) };
            Json(json!({"scope":message["scope"], "instance":"isolated", "ok":true, "hits":hits}))
        }
    }));
    let worker = tokio::spawn(async move { axum::serve(socket, upstream).await.unwrap() });

    let save = |content: &str| json!({"action":"remember","source":"desktop","content":content});
    // An existing external binding by itself must not alter either legacy route.
    let (_, _, local) = request(&app, UPDATE, Some(save("private amber note")), true).await;
    assert!(local["gauge"].is_object());
    assert_eq!(request(&app, RECALL, None, true).await.0, StatusCode::OK);
    config[0]["desktop_explicit_facts"] = json!(true);
    configure(&config);
    for local_only in [
        json!({"action":"remember","content":"implicit source"}),
        json!({"action":"remember","content":"automatic","source":"embedded-browser"}),
        json!({"action":"remember","content":"automatic","source":"feed-favorite"}),
        json!({"action":"remember","content":"history","source":"phase2-consolidation"}),
        json!({"action":"remember","content":"note","source":"desktop","source_event_id":"msg_1"}),
        json!({"action":"remember","content":"limited","source":"desktop","until":"tomorrow"}),
        json!({"action":"topic","content":"topic text","topic":"amber","source":"desktop"}),
        save("[amber](memory/amber.md) — topical summary"),
    ] {
        assert_eq!(
            request(&app, UPDATE, Some(local_only), true).await.0,
            StatusCode::OK
        );
    }
    for invalid in [
        save("a\nb"),
        save("[]"),
        save("secret=value"),
        save("https://example.invalid"),
        save(&"x".repeat(4097)),
        json!({"action":"remember","content":"scope override","source":"desktop","scope":"other"}),
        json!({"action":"forget","source":"desktop","content":"amber"}),
    ] {
        assert_eq!(
            request(&app, UPDATE, Some(invalid), true).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        request(&app, &format!("{RECALL}&account=other"), None, true)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert!(calls.lock().unwrap().is_empty());
    let markdown = root.join("maya/MEMORY.md");
    let before = std::fs::read(&markdown).unwrap();
    let (status, headers, receipt) =
        request(&app, UPDATE, Some(save("amber lighting")), true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");
    assert_eq!(receipt["storage"], "memory.v1");
    let source = &receipt["source"];
    assert!(source.as_str().unwrap().starts_with("m_"));
    let (_, headers, recalled) = request(&app, RECALL, None, true).await;
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");
    assert_eq!(recalled, json!({"query":"amber","hits":["amber lighting"]}));
    let forget = json!({"action":"forget","source":"desktop","content":source});
    assert_eq!(
        request(&app, UPDATE, Some(forget), true).await.0,
        StatusCode::OK
    );
    assert_eq!(request(&app, RECALL, None, true).await.2["hits"], json!([]));
    assert_eq!(std::fs::read(markdown).unwrap(), before);
    let requests = calls.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[0]["args"],
        json!({"id":source,"text":"amber lighting"})
    );
    assert_eq!(requests[1]["args"], json!({"query":"amber","limit":5}));
    assert_eq!(requests[2]["args"], json!({"id":source}));
    worker.abort();
}

#[tokio::test]
async fn opt_in_keeps_authentication_and_never_falls_back_on_denial() {
    let tmp = tempfile::tempdir().unwrap();
    let mut state = state().await.with_personal_directory(tmp.path().to_owned());
    let mut config = binding(1);
    config[0]["desktop_explicit_facts"] = json!(true);
    config[0]["allow_egress"] = json!(false);
    std::fs::write(tmp.path().join(".memory-bindings.json"), config.to_string()).unwrap();
    let save = json!({"action":"remember","source":"desktop","content":"amber"});
    let app = router(state.clone());
    assert_eq!(
        request(&app, UPDATE, Some(save.clone()), false).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        request(&app, UPDATE, Some(save.clone()), true).await.0,
        StatusCode::FORBIDDEN
    );
    let mut owner = Principal::local_owner();
    owner.auth_method = AuthMethod::StaticToken;
    owner.scopes = vec!["account:read".into()];
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, OWNER.parse().unwrap());
    assert!(matches!(
        ScopedMemory::desktop_agent(&state, Some(&owner), &headers, "maya", true),
        Err(ServerError::Forbidden)
    ));
    assert!(matches!(
        ScopedMemory::desktop_agent(&state, Some(&owner), &HeaderMap::new(), "maya", false),
        Err(ServerError::Forbidden)
    ));
    state.token = None;
    let anonymous = router(state);
    assert_eq!(
        request(&anonymous, UPDATE, Some(save), false).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request(&anonymous, RECALL, None, false).await.0,
        StatusCode::FORBIDDEN
    );
    assert!(!tmp.path().join("maya/MEMORY.md").exists());
    assert!(!tmp.path().join(".memory-v1.sqlite").exists());
}
