//! Codex keeps command approvals on its native thread. Bind the tool catalog to
//! that thread, but dispatch each callback under the current run's own lease.
//! No listener address or bearer capability survives into the next turn.
use super::*;
use std::collections::HashSet;

const PREFIX: &str = "cuemesh_automation__";

pub(crate) struct NativeTurn {
    scope: Scope,
    specs: Vec<Value>,
    names: HashSet<String>,
    used: HashSet<(String, String)>,
}

impl Drop for NativeTurn {
    fn drop(&mut self) {
        self.scope.active.store(false, Ordering::SeqCst);
    }
}

impl NativeTurn {
    pub(crate) async fn open(
        state: &AppState,
        task: &TaskRecord,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> Result<Option<Self>, ServerError> {
        let Some(scope) = Scope::for_task(state, task, entry)? else {
            return Ok(None);
        };
        let catalog = scope.available_tools(scope.tool_access().await).await;
        let mut names = HashSet::new();
        let mut specs = Vec::new();
        for tool in catalog["tools"].as_array().ok_or(ServerError::Forbidden)? {
            let name = tool["name"].as_str().ok_or(ServerError::Forbidden)?;
            if name.is_empty()
                || !names.insert(name.to_owned())
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                || !tool["inputSchema"].is_object()
                || !tool["description"].is_string()
            {
                return Err(ServerError::Forbidden);
            }
            specs.push(json!({"type":"function", "name":format!("{PREFIX}{name}"),
                "description":tool["description"], "inputSchema":tool["inputSchema"]}));
        }
        specs.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        Ok(Some(Self {
            scope,
            specs,
            names,
            used: HashSet::new(),
        }))
    }

    pub(crate) fn specs(&self) -> &[Value] {
        &self.specs
    }

    pub(crate) async fn reply(&mut self, params: &Value, thread: &str, turn: &str) -> Value {
        let rejected = || json!({"success":false, "contentItems":[{"type":"inputText","text":"Tool call unavailable for this turn"}]});
        let Some(name) = params["tool"].as_str().and_then(|v| v.strip_prefix(PREFIX)) else {
            return rejected();
        };
        let Some(id) = params["callId"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 256)
        else {
            return rejected();
        };
        if params["threadId"] != thread
            || params["turnId"] != turn
            || !params["namespace"].is_null()
            || !self.names.contains(name)
            || !params["arguments"].is_object()
            || self.used.len() >= 1024
            || !self.used.insert((turn.to_owned(), id.to_owned()))
        {
            return rejected();
        }
        let request = json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
            "params":{"name":name,"arguments":params["arguments"]}});
        let response = rpc(State(self.scope.clone()), HeaderMap::new(), Json(request))
            .await
            .into_response();
        if !response.status().is_success() {
            return rejected();
        }
        let Ok(bytes) = axum::body::to_bytes(response.into_body(), 2 * 1024 * 1024).await else {
            return rejected();
        };
        let Ok(reply) = serde_json::from_slice::<Value>(&bytes) else {
            return rejected();
        };
        if reply["id"] != id || reply.get("error").is_some() {
            return rejected();
        }
        let result = &reply["result"];
        let Some(items) = result["content"].as_array() else {
            return rejected();
        };
        let content: Vec<_> = items
            .iter()
            .filter_map(|item| item["text"].as_str())
            .map(|text| json!({"type":"inputText","text":text}))
            .collect();
        if content.is_empty() {
            return rejected();
        }
        json!({"success":result["isError"] != true,"contentItems":content})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context_recall::tests::{session, state, task};

    #[tokio::test]
    async fn tool_catalog_is_reusable_but_invocations_belong_to_one_live_run() {
        let state = state().await;
        session(&state, "personal_buddy", "buddy").await;
        let mut turn = task("native", "personal_buddy", "buddy");
        turn.status = "queued".into();
        state.store.upsert_task(&turn).await.unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
            .await
            .unwrap()
            .unwrap();
        let entry =
            serde_json::from_value(json!({"command":["native"], "protocol":"codex-app-server"}))
                .unwrap();
        let mut bridge = NativeTurn::open(&state, &claimed, &entry)
            .await
            .unwrap()
            .unwrap();
        let active = bridge.scope.active.clone();
        assert!(active.load(Ordering::SeqCst));
        let tool = format!("{PREFIX}list_schedules");
        assert!(bridge.specs().iter().any(|spec| spec["name"] == tool));
        let valid =
            json!({"threadId":"thread","turnId":"turn","tool":tool,"callId":"call","arguments":{}});
        for (key, value) in [
            ("threadId", json!("other")),
            ("turnId", json!("old")),
            ("namespace", json!("unrelated")),
            ("tool", json!("foreign_tool")),
            ("arguments", json!(true)),
            ("callId", json!("")),
        ] {
            let mut request = valid.clone();
            request[key] = value;
            assert_eq!(
                bridge.reply(&request, "thread", "turn").await["success"],
                false
            );
        }
        let answer = bridge.reply(&valid, "thread", "turn").await;
        assert_eq!(answer["success"], true, "{answer}");
        assert_eq!(answer["contentItems"][0]["type"], "inputText");
        assert_eq!(
            bridge.reply(&valid, "thread", "turn").await["success"],
            false
        );
        drop(bridge);
        assert!(!active.load(Ordering::SeqCst));
    }
}
