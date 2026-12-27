use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Input {
    kind: String,
    #[serde(default = "empty")]
    payload: Value,
    idempotency_key: String,
    source: Option<String>,
    account_id: Option<String>,
}

fn empty() -> Value {
    json!({})
}

impl Input {
    pub(crate) fn bound(self) -> Result<(String, Signal), ServerError> {
        if self.account_id.is_some() {
            return Err(ServerError::Forbidden);
        }
        let signal = self.signal()?;
        Ok((self.idempotency_key, signal))
    }

    fn signal(&self) -> Result<Signal, ServerError> {
        serde_json::from_value(json!({"kind":self.kind, "payload":self.payload}))
            .map_err(|_| ServerError::InvalidRequest("invalid control kind or payload".into()))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
    after: Option<i64>,
    limit: Option<i64>,
    account_id: Option<String>,
}

async fn scope(
    state: &AppState,
    caller: Caller<'_>,
    account: Option<&str>,
) -> Result<AppState, ServerError> {
    if account.is_some() {
        caller.approver(state)?;
    }
    owner_approval_scope(state, account).await
}

async fn read(
    state: &AppState,
    caller: Caller<'_>,
    run: &str,
    page: Page,
) -> Result<Value, ServerError> {
    let state = scope(state, caller, page.account_id.as_deref()).await?;
    let after = page.after.unwrap_or(0);
    let limit = page.limit.unwrap_or(50);
    if after < 0 || !(1..=100).contains(&limit) {
        return Err(ServerError::InvalidRequest(
            "invalid control cursor or limit".into(),
        ));
    }
    Ok(state.store.control_page(run, after, limit).await?)
}

pub(crate) async fn list(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(run): Path<String>,
    Query(page): Query<Page>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        read(&state, Caller::new(&principal, "http"), &run, page).await?,
    ))
}

pub(crate) async fn post(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(run): Path<String>,
    Json(input): Json<Input>,
) -> Result<Json<Value>, ServerError> {
    let source = input.source.as_deref().unwrap_or("http");
    let caller = Caller::new(&principal, source);
    let state = scope(&state, caller, input.account_id.as_deref()).await?;
    Ok(Json(
        submit(
            &state,
            &run,
            caller,
            Some(&input.idempotency_key),
            input.signal()?,
        )
        .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Conversation {
    conversation_id: String,
}

/// Authenticated buttons/replies can address a previously bound channel
/// conversation. This must never create a new binding or infer a command from text.
pub(crate) async fn channel(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((channel, run)): Path<(String, String)>,
    Query(binding): Query<Conversation>,
    Json(input): Json<Input>,
) -> Result<Json<Value>, ServerError> {
    find_channel(&state, &channel)?;
    identifier(&binding.conversation_id, "conversation_id")?;
    if input.account_id.is_some()
        || !state
            .store
            .channel_owns_run(&channel, &binding.conversation_id, &run)
            .await?
    {
        return Err(ServerError::NotFound(run));
    }
    let source = format!("channel:{channel}");
    Ok(Json(
        submit(
            &state,
            &run,
            Caller::new(&principal, &source),
            Some(&input.idempotency_key),
            input.signal()?,
        )
        .await?,
    ))
}

pub(crate) async fn mcp(
    state: &AppState,
    principal: Option<&Principal>,
    mut args: Value,
) -> Result<Value, ServerError> {
    let caller = Caller {
        principal,
        source: "mcp",
    };
    let object = args
        .as_object_mut()
        .ok_or_else(|| ServerError::InvalidRequest("control arguments required".into()))?;
    let action = object.remove("action").unwrap_or_default();
    let id = object
        .remove("run_id")
        .or_else(|| object.remove("id"))
        .unwrap_or_default();
    let run = id
        .as_str()
        .ok_or_else(|| ServerError::InvalidRequest("run_id required".into()))?;
    if action == "controls" {
        let page = serde_json::from_value(args)
            .map_err(|_| ServerError::InvalidRequest("invalid controls query".into()))?;
        return read(state, caller, run, page).await;
    }
    let input: Input = serde_json::from_value(args).map_err(|_| {
        ServerError::InvalidRequest(
            "control requires kind, idempotency_key and a valid payload".into(),
        )
    })?;
    let state = scope(state, caller, input.account_id.as_deref()).await?;
    submit(
        &state,
        run,
        caller,
        Some(&input.idempotency_key),
        input.signal()?,
    )
    .await
}
