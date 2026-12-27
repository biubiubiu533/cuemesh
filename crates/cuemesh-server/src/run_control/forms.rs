//! Codex MCP form elicitation. The question is durable. Answer values are
//! handed directly to the worker that owns this exact JSON-RPC exchange.
use super::*;
use cuemesh_persist::run_control::Question;
use tokio::sync::oneshot;

mod schema;

const MAX_WAIT: Duration = Duration::from_secs(300);

#[derive(Clone, Default)]
pub(super) struct Waiters(Arc<std::sync::Mutex<HashMap<String, oneshot::Sender<Value>>>>);

impl Waiters {
    fn remove(&self, request: &str) -> Option<oneshot::Sender<Value>> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(request)
    }

    fn live(&self, request: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(request)
            .is_some_and(|tx| !tx.is_closed())
    }
}

struct Registration<'a> {
    waiters: &'a Waiters,
    id: String,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.waiters.remove(&self.id);
    }
}

pub(crate) fn form_request(params: &Value) -> bool {
    if params.get("mode").and_then(Value::as_str).unwrap_or("form") != "form" {
        return false;
    }
    let Some(schema) = params.get("requestedSchema") else {
        return false;
    };
    // Unknown schema shapes must never fall through to an empty "accept".
    if !schema.is_object() || schema.get("type").is_some_and(|t| t != "object") {
        return true;
    }
    schema
        .get("properties")
        .is_some_and(|v| !v.as_object().is_some_and(|o| o.is_empty()))
        || schema
            .get("required")
            .is_some_and(|v| !v.as_array().is_some_and(|a| a.is_empty()))
}

pub(crate) async fn request_form(
    sink: DeltaSink<'_>,
    params: &Value,
) -> Result<Value, ServerError> {
    let session = sink
        .task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let decline = || json!({"action":"decline","content":null,"_meta":null});
    let Some(requested_schema) = schema::project(&params["requestedSchema"], sink.privacy) else {
        let rejected = event(
            session,
            "prompt.input.rejected",
            json!({
                "run_id":sink.task.id,"attempt":sink.task.attempts,"reason":"unsupported_form_schema",
            }),
        );
        sink.store.append_prompt_delta(sink.task, &rejected).await?;
        return Ok(decline());
    };
    let message = ["message", "title", "description"]
        .iter()
        .find_map(|key| {
            params[*key]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("MCP server requested input");
    let question = sink.privacy.complete(message).chars().take(4096).collect();
    let ttl = params["timeoutMs"]
        .as_u64()
        .filter(|ms| *ms > 0)
        .map(|ms| Duration::from_millis(ms).min(MAX_WAIT))
        .unwrap_or(MAX_WAIT);
    let deadline = Instant::now() + ttl;
    let created = Utc::now();
    let id = format!("question_{}", Uuid::new_v4().simple());
    let waiters = &sink.approvals.controls().forms;
    let (tx, mut rx) = oneshot::channel();
    waiters
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(id.clone(), tx);
    let _guard = Registration {
        waiters,
        id: id.clone(),
    };
    sink.store
        .ask_question(
            sink.task,
            Question {
                request_id: id.clone(),
                run_id: sink.task.id.clone(),
                session_id: session.to_owned(),
                attempt: sink.task.attempts,
                question,
                requested_schema,
                created_at: created.to_rfc3339(),
                expires_at: (created + ChronoDuration::milliseconds(ttl.as_millis() as i64))
                    .to_rfc3339(),
            },
        )
        .await?;
    let content = match tokio::time::timeout_at(deadline, &mut rx).await {
        Ok(answer) => answer,
        Err(_) => {
            // The same transaction arbitrates deadline vs answer. If the
            // answer won, its sender owns the last hop to this waiter.
            if sink.store.expire_question(sink.task, &id).await? {
                return Ok(decline());
            }
            timeout(Duration::from_secs(2), rx)
                .await
                .map_err(|_| ServerError::Conflict("input waiter unavailable".into()))?
        }
    }
    .map_err(|_| ServerError::Conflict("run stopped while waiting for input".into()))?;
    Ok(json!({"action":"accept","content":content,"_meta":null}))
}

pub(super) async fn answer(
    state: &AppState,
    task: &TaskRecord,
    control: Control,
    request_id: String,
    content: Value,
) -> Result<Value, ServerError> {
    identifier(&request_id, "request_id")?;
    let question = state
        .store
        .pending_questions(Some(&task.id), 1)
        .await?
        .into_iter()
        .find(|q| q.request_id == request_id);
    let Some(question) = question else {
        return Ok(state
            .store
            .apply_control(control, Effect::Refuse("question_not_pending"))
            .await?
            .receipt);
    };
    if !schema::valid(&question.requested_schema, &content) {
        return Err(ServerError::InvalidRequest(
            "answer must be a nonempty object matching all requested fields and constraints".into(),
        ));
    }
    let waiters = &state.pending_run_approvals.controls().forms;
    dcc_context::verify_run_host(state, task).await?;
    if !waiters.live(&request_id) {
        return Err(ServerError::Conflict(
            "the original input worker is unavailable".into(),
        ));
    }
    let committed = state
        .store
        .apply_control(
            control,
            Effect::Answer {
                request_id: request_id.clone(),
            },
        )
        .await?;
    if !committed.replay && committed.receipt["outcome"] == "answered" {
        // The durable acknowledgement covers admission. If the process
        // disconnected after commit, recovery fences the original attempt.
        if let Some(sender) = waiters.remove(&request_id) {
            let _ = sender.send(content);
        }
    }
    Ok(committed.receipt)
}
