//! Per-turn automation tools. The connection supplies the run and lease.
//! Source management and the signing secret stay with the workspace owner.
use super::*;
use crate::external_wakes::BindRequest;
use cuemesh_persist::external_wakes::BindingClaim;

const BIND: &str = "bind_external_task";
const LIST: &str = "list_external_bindings";
const UNBIND: &str = "unbind_external_task";
const NAMES: [&str; 3] = [BIND, LIST, UNBIND];

pub(super) fn handles(name: &str) -> bool {
    NAMES.contains(&name)
}

pub(super) fn extend(tools: &mut Vec<Value>) {
    tools.extend([
        json!({
            "name": BIND,
            "description": "Bind a job you started to this run before it finishes. The first matching signed terminal event schedules one report in this conversation. Use a configured event source ID and a unique external job ID. Never supply a secret.",
            "inputSchema": {
                "type": "object", "additionalProperties": false,
                "required": ["source_id", "external_id", "terminal_events"],
                "properties": {
                    "source_id": {"type":"string","minLength":1,"maxLength":96},
                    "external_id": {"type":"string","minLength":1,"maxLength":240},
                    "terminal_events": {"type":"array","minItems":1,"maxItems":16,
                        "items":{"type":"string","minLength":1,"maxLength":96},
                        "description":"Exact event names for terminal or stable outcomes. Exclude progress events."}
                }
            },
            "annotations": {"idempotentHint":true, "destructiveHint":false}
        }),
        json!({
            "name": LIST,
            "description": "List this run's external job bindings and recorded results.",
            "inputSchema": {"type":"object","properties":{},"additionalProperties":false},
            "annotations": {"readOnlyHint":true}
        }),
        json!({
            "name": UNBIND,
            "description": "Detach one external job from this run and cancel its queued report. The job keeps running.",
            "inputSchema": {"type":"object","additionalProperties":false,"required":["binding_id"],
                "properties":{"binding_id":{"type":"string","minLength":1,"maxLength":96}}},
            "annotations": {"idempotentHint":true}
        }),
    ]);
}

pub(super) fn unavailable(items: &mut Vec<Value>) {
    items.extend(NAMES.map(|name| {
        json!({
            "name":name, "domain":"external_tasks", "state":"filtered",
            "reason":"requires an active owner prompt with a live lease, excluding report turns"
        })
    }));
}

async fn live_claim(scope: &Scope) -> Result<BindingClaim, ServerError> {
    // The signed work event router serves the owner's workspace store. Never
    // look up a source or a run in that store on behalf of an isolated account.
    if !scope.active.load(Ordering::SeqCst)
        || scope.state.account_id != accounts::DEFAULT_ACCOUNT_ID
        || scope.lease_generation <= 0
    {
        return Err(ServerError::Forbidden);
    }
    let claim = BindingClaim {
        run_id: scope.run.clone(),
        agent_id: scope.agent.clone(),
        session_id: scope.session_id.clone().ok_or(ServerError::Forbidden)?,
        generation: scope.lease_generation,
    };
    let task = scope
        .state
        .store
        .get_task(&scope.run)
        .await?
        .ok_or(ServerError::Forbidden)?;
    if !claim.matches(&task) || !scope.active.load(Ordering::SeqCst) {
        return Err(ServerError::Forbidden);
    }
    Ok(claim)
}

pub(super) async fn available(scope: &Scope) -> bool {
    live_claim(scope).await.is_ok()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Unbind {
    binding_id: String,
}

pub(super) async fn call(scope: &Scope, name: &str, args: Value) -> Result<Value, ServerError> {
    let claim = live_claim(scope).await?;
    let store = &scope.state.store;
    match name {
        BIND => {
            let request: BindRequest = serde_json::from_value(args)
                .map_err(|_| invalid("expected source_id, external_id and terminal_events"))?;
            let binding = store
                .bind_external(request.for_run(scope.run.clone(), Some(claim)))
                .await?;
            Ok(json!(binding))
        }
        LIST => {
            serde_json::from_value::<EmptyArgs>(args)
                .map_err(|_| invalid("list_external_bindings takes no arguments"))?;
            let items = store.external_bindings(&scope.run).await?;
            live_claim(scope).await?;
            Ok(json!({"bindings":items}))
        }
        UNBIND => {
            let request: Unbind =
                serde_json::from_value(args).map_err(|_| invalid("expected binding_id"))?;
            store
                .unbind_external(&scope.run, &request.binding_id, Some(claim))
                .await?;
            Ok(json!({"unbound":true, "binding_id":request.binding_id}))
        }
        _ => Err(ServerError::Forbidden),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context_recall::tests::{session, state, task};
    use cuemesh_persist::work::{EventSource, Workspace};

    async fn invoke(scope: &Scope, method: &str, args: Value) -> Value {
        let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":args});
        let reply = rpc(State(scope.clone()), HeaderMap::new(), Json(request))
            .await
            .into_response();
        assert_eq!(reply.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(reply.into_body(), 128 * 1024)
            .await
            .unwrap();
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
    }

    async fn tool(scope: &Scope, name: &str, args: Value) -> Value {
        let result = invoke(scope, "tools/call", json!({"name":name,"arguments":args})).await;
        assert_eq!(result["isError"], false, "{result}");
        serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn only_the_live_turn_can_bind_list_or_unbind_its_own_work() {
        let state = state().await;
        session(&state, "session", "artist").await;
        state
            .store
            .save_workspace(&Workspace {
                id: "studio".into(),
                name: "Studio".into(),
            })
            .await
            .unwrap();
        state
            .store
            .create_event_source(&EventSource {
                id: "source".into(),
                workspace_id: "studio".into(),
                enabled: true,
                secret_env: "CUEMESH_WEBHOOK_FIXTURE".into(),
            })
            .await
            .unwrap();
        let mut origin = task("origin", "session", "artist");
        origin.status = "queued".into();
        state.store.upsert_task(&origin).await.unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "owner")
            .await
            .unwrap()
            .unwrap();
        let scope = Scope {
            state: state.clone(),
            agent: claimed.agent_id.clone(),
            run: claimed.id.clone(),
            session_id: claimed.session_id.clone(),
            lease_generation: claimed.lease_generation,
            active: Arc::new(AtomicBool::new(true)),
            session_meta: Arc::new(std::sync::Mutex::new(SessionMeta::default())),
        };
        let listed = invoke(&scope, "tools/list", json!({})).await;
        let capabilities = tool(&scope, "get_effective_capabilities", json!({})).await;
        assert_eq!(capabilities["domains"]["external_tasks"]["scope"], "run");
        for name in NAMES {
            assert!(listed["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == name));
            assert!(capabilities["tools"]["available"]
                .as_array()
                .unwrap()
                .contains(&json!(name)));
        }
        let args = json!({"source_id":"source","external_id":"job","terminal_events":["ready"]});
        let mut forged = args.clone();
        forged["run_id"] = json!("someone-else");
        assert_eq!(
            invoke(
                &scope,
                "tools/call",
                json!({"name":BIND,"arguments":forged})
            )
            .await["isError"],
            true
        );
        assert!(state
            .store
            .external_bindings("origin")
            .await
            .unwrap()
            .is_empty());
        let binding = tool(&scope, BIND, args.clone()).await;
        assert_eq!(binding["run_id"], "origin");
        assert_eq!(
            tool(&scope, LIST, json!({})).await["bindings"],
            json!([binding])
        );
        let unbind = json!({"binding_id":binding["binding_id"]});
        let mut stale = scope.clone();
        stale.lease_generation += 1;
        for (name, arguments) in [(BIND, args), (LIST, json!({})), (UNBIND, unbind.clone())] {
            assert_eq!(
                invoke(
                    &stale,
                    "tools/call",
                    json!({"name":name,"arguments":arguments})
                )
                .await["isError"],
                true
            );
        }
        assert_eq!(
            state.store.external_bindings("origin").await.unwrap().len(),
            1
        );
        assert_eq!(tool(&scope, UNBIND, unbind).await["unbound"], true);
        assert!(state
            .store
            .external_bindings("origin")
            .await
            .unwrap()
            .is_empty());
        state.store.cancel_task("origin", &now()).await.unwrap();
        let listed = invoke(&scope, "tools/list", json!({})).await;
        assert!(!listed["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == BIND));
        assert_eq!(
            invoke(&scope, "tools/call", json!({"name":LIST})).await["isError"],
            true
        );
    }
}
