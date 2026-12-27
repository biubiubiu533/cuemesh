//! Only the HTTP providers are substitutes. Tests use real turn claims,
//! automation RPC dispatch, isolated settings stores and provider clients.
use super::super::Scope;
use crate::automation_mcp::{rpc, SessionMeta};
use crate::context_recall::tests::{session, task};
use crate::AppState;
use axum::body::{to_bytes, Bytes};
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use chrono::{Duration, Utc};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{atomic::AtomicBool, Arc, Mutex};
use tokio::sync::Notify;
use uuid::Uuid;

pub(super) const GITHUB: &str = "fixture-gh-alpha";
pub(super) const OTHER: &str = "fixture-gh-beta";
pub(super) const MULTICA: &str = "mpi_fixture_studio";
pub(super) const SCRIPT: &str = "fixture-script-key";
const ACCESS: &str = "fixture-flow-bearer";
pub(super) const MULTICA_WORKSPACE: &str = "c0000000-0000-4000-8000-000000000001";
pub(super) const MULTICA_PROJECT: &str = "d0000000-0000-4000-8000-000000000002";
pub(super) const ISSUE: &str = "a0000000-0000-4000-8000-000000000003";
pub(super) const PROFILES: &str = "CUEMESH_COLLABORATION_PROFILES";
pub(super) const GH_ITEMS: &str = "/repos/alpha/film/issues";

#[derive(Default)]
pub(super) struct Block {
    pub entered: Notify,
    pub resume: Notify,
}

#[derive(Default)]
struct Routes {
    seen: Mutex<Vec<String>>,
    forced: Mutex<HashMap<String, (StatusCode, Value)>>,
    block: Mutex<Option<(String, Arc<Block>)>>,
}

pub(super) struct Upstream {
    pub origin: String,
    routes: Arc<Routes>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Upstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Upstream {
    pub async fn open() -> Self {
        let routes = Arc::new(Routes::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .fallback(provider)
            .with_state((routes.clone(), origin.clone()));
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            origin,
            routes,
            task,
        }
    }

    pub fn force(&self, path: &str, code: StatusCode, response: Value) {
        self.routes
            .forced
            .lock()
            .unwrap()
            .insert(path.to_owned(), (code, response));
    }

    pub fn clear(&self) {
        self.routes.forced.lock().unwrap().clear();
    }

    pub async fn stop(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }

    pub fn count(&self, path: &str) -> usize {
        self.routes
            .seen
            .lock()
            .unwrap()
            .iter()
            .filter(|p| *p == path)
            .count()
    }

    pub fn block_once(&self, path: &str) -> Arc<Block> {
        let block = Arc::new(Block::default());
        *self.routes.block.lock().unwrap() = Some((path.to_owned(), block.clone()));
        block
    }

    pub fn profile(&self, alias: &str) -> Value {
        let mut profile = json!({"agent_id":"buddy", "origin":self.origin});
        let (provider, workspace, project) = match alias {
            "film" => ("github", "alpha", "film"),
            "next" => ("github", "alpha", "next"),
            "beta" => ("github", "beta", "film"),
            "studio" => {
                profile["probe_issue"] = json!("ART-1");
                ("multica", MULTICA_WORKSPACE, MULTICA_PROJECT)
            }
            "fx" => {
                profile["script_name"] = json!("reviewer");
                ("shotgrid", "127.0.0.1", "42")
            }
            _ => panic!("unknown fixture"),
        };
        profile["target"] = json!({
            "provider":provider,"workspace_id":workspace,"project_id":project,"credential_ref":alias,
        });
        profile
    }

    pub fn setup(&self, scope: &Scope, aliases: &[&str]) {
        let profiles: Vec<_> = aliases.iter().map(|alias| self.profile(alias)).collect();
        let mut secrets = scope.state.account_secrets.write().unwrap();
        secrets.insert(PROFILES.into(), json!(profiles).to_string());
        for alias in aliases {
            let token = match *alias {
                "beta" => OTHER,
                "fx" => SCRIPT,
                "studio" => MULTICA,
                _ => GITHUB,
            };
            secrets.insert(
                format!("CUEMESH_COLLABORATION_TOKEN_{}", alias.to_ascii_uppercase()),
                token.to_owned(),
            );
        }
    }
}

async fn provider(
    State((routes, origin)): State<(Arc<Routes>, String)>,
    method: Method,
    uri: Uri,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = uri.path();
    routes.seen.lock().unwrap().push(path.to_owned());
    let block = {
        let mut block = routes.block.lock().unwrap();
        if block.as_ref().is_some_and(|(p, _)| p == path) {
            block.take().map(|(_, b)| b)
        } else {
            None
        }
    };
    if let Some(block) = block {
        block.entered.notify_one();
        block.resume.notified().await;
    }
    if let Some((status, value)) = routes.forced.lock().unwrap().get(path).cloned() {
        return (status, [(header::LOCATION, "/unexpected")], Json(value)).into_response();
    }
    if path == "/api/v1/auth/access_token" {
        assert_eq!(method, Method::POST);
        assert!(!headers.contains_key(header::AUTHORIZATION));
        assert!(
            body.as_ref()
                == format!(
                    "grant_type=client_credentials&client_id=reviewer&client_secret={SCRIPT}"
                )
                .as_bytes()
        );
        return Json(json!({"token_type":"Bearer","access_token":ACCESS})).into_response();
    }
    assert_eq!(method, Method::GET);
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    let value = match path {
        "/user" if bearer == GITHUB => json!({"id":9,"login":"editor"}),
        "/user" if bearer == OTHER => json!({"id":10,"login":"artist"}),
        "/repos/alpha/film" if bearer == GITHUB => {
            json!({"id":41,"full_name":"Alpha/Film","has_issues":true})
        }
        "/repos/alpha/next" if bearer == GITHUB => {
            json!({"id":42,"full_name":"alpha/next","has_issues":true})
        }
        "/repos/beta/film" if bearer == OTHER => {
            json!({"id":43,"full_name":"beta/film","has_issues":true})
        }
        GH_ITEMS | "/repos/alpha/next/issues" | "/repos/beta/film/issues" => {
            assert!(query.contains_key("per_page"));
            let (title, expected) = if path.contains("/beta/") {
                ("Beta", OTHER)
            } else {
                ("Alpha", GITHUB)
            };
            assert!(bearer == expected);
            let repo = format!("{}{}", origin, path.trim_end_matches("/issues"));
            json!([{"repository_url":repo, "number":7,"title":title,"state":"open","body":"private-body"}])
        }
        "/api/v1/entity/projects/42" if bearer == ACCESS => {
            assert_eq!(query["fields"], "name");
            json!({"data":{"type":"Project","id":42,"attributes":{"name":"Film"}}})
        }
        "/api/v1/entity/tasks" if bearer == ACCESS => {
            assert_eq!(query["filter[project.id]"], "42");
            assert_eq!(query["fields"], "content,sg_status_list,project");
            assert!(query.contains_key("page[size]"));
            json!({"data":[{"type":"Task","id":83,"attributes":{"content":"Lighting","sg_status_list":"ip"},
                "relationships":{"project":{"data":{"type":"Project","id":42}}}}]})
        }
        "/v1/issues/ART-1" if bearer == MULTICA => multica_row(),
        _ => return (StatusCode::UNAUTHORIZED, Json(json!({"detail":bearer}))).into_response(),
    };
    Json(value).into_response()
}

pub(super) fn multica_row() -> Value {
    json!({"workspace_id":MULTICA_WORKSPACE,"project_id":MULTICA_PROJECT, "id":ISSUE, "identifier":"ART-1",
        "title":"Review", "status":"open","revision":8, "description":"private-body"})
}

pub(super) async fn turn(state: AppState, agent: &str) -> Scope {
    let sid = format!("session_{}", Uuid::new_v4().simple());
    session(&state, &sid, agent).await;
    let mut request = task(&format!("run_{}", Uuid::new_v4().simple()), &sid, agent);
    request.status = "queued".into();
    state.store.upsert_task(&request).await.unwrap();
    let until = (Utc::now() + Duration::minutes(5)).to_rfc3339();
    let claimed = state
        .store
        .claim_next_task(&crate::now(), &until, "fixture")
        .await
        .unwrap()
        .unwrap();
    Scope {
        state,
        agent: claimed.agent_id,
        run: claimed.id,
        lease_generation: claimed.lease_generation,
        session_id: claimed.session_id,
        active: Arc::new(AtomicBool::new(true)),
        session_meta: Arc::new(Mutex::new(SessionMeta::default())),
    }
}

pub(super) async fn invoke(scope: &Scope, method: &str, params: Value) -> Value {
    let response = rpc(
        State(scope.clone()),
        HeaderMap::new(),
        Json(json!({"jsonrpc":"2.0","id":1,"method":method,"params":params})),
    )
    .await
    .into_response();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let reply = serde_json::from_slice::<Value>(&bytes).unwrap();
    clean(&reply);
    reply["result"].clone()
}

pub(super) fn clean(value: &Value) {
    let raw = value.to_string();
    for hidden in [
        GITHUB,
        OTHER,
        SCRIPT,
        MULTICA,
        ACCESS,
        "private-body",
        "secret-in-error",
        "owner-fixture",
    ] {
        assert!(
            !raw.contains(hidden),
            "credential or unprojected content escaped"
        );
    }
}

pub(super) async fn call(scope: &Scope, name: &str, args: Value, error: bool) -> Value {
    let result = invoke(scope, "tools/call", json!({"name":name,"arguments":args})).await;
    assert_eq!(result["isError"], error, "{name}: {result}");
    let report: Value =
        serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
    if super::super::handles(name) {
        assert_eq!(result["structuredContent"], report);
    }
    report
}

pub(super) async fn preview(scope: &Scope, profile: &Value) -> Value {
    let view = call(
        scope,
        "preview_collaboration_connection",
        json!({"target":profile["target"]}),
        false,
    )
    .await;
    assert_eq!(view["changed"], false);
    assert_eq!(view["verified"], false);
    json!({"target":view["target"], "preview_id":view["preview_id"]})
}

pub(super) async fn connect(scope: &Scope, profile: &Value) -> Value {
    let plan = preview(scope, profile).await;
    let receipt = call(scope, "save_collaboration_connection", plan, false).await;
    assert_eq!(receipt["verified"], true);
    receipt
}
