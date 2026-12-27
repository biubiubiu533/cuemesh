use super::*;
use accounts::ScopedState;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/user-tasks", get(list))
        .route(
            "/api/v1/user-tasks/{id}",
            get(read).patch(edit).delete(remove),
        )
        .route("/api/v1/user-tasks/{id}/export", get(export))
        .route("/api/v1/user-tasks/{id}/requests/{run}", get(request))
        .route("/api/v1/user-tasks/retention", post(prune))
        .route("/api/v1/sessions/{id}/user-tasks/recover", post(recovery))
        .route("/api/v1/user-actions/{id}", get(action))
        .route("/api/v1/user-actions/{id}/decision", post(buddy::decide))
        .route("/api/v1/user-actions/{id}/reconcile", post(reconcile))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Search {
    session_id: Option<String>,
    status: Option<String>,
    q: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

async fn list(
    ScopedState(state): ScopedState,
    Query(query): Query<Search>,
) -> Result<Json<Value>, ServerError> {
    let limit = query.limit.unwrap_or(30).clamp(1, 100);
    let offset = query.offset.unwrap_or_default().max(0);
    let items = state
        .store
        .user_tasks(Filter {
            session_id: query.session_id,
            query: query.q,
            status: query.status,
            limit,
            offset,
            ..Default::default()
        })
        .await?;
    Ok(Json(json!({"items":items,"limit":limit,"offset":offset})))
}

async fn read(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<Json<TaskDetail>, ServerError> {
    Ok(Json(state.store.user_task(&id).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    revision: i64,
    change: Edit,
}

async fn edit(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
    Json(mut req): Json<Update>,
) -> Result<Json<UserTask>, ServerError> {
    sanitize_edit(&state, &mut req.change)?;
    let updated = state
        .store
        .edit_user_task(TaskEdit {
            task_id: id,
            revision: req.revision,
            edit: req.change,
            actor: None,
        })
        .await?;
    Ok(Json(updated))
}

async fn request(
    ScopedState(state): ScopedState,
    Path((id, run)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let task = state
        .store
        .task_for_run(&run)
        .await?
        .filter(|t| t.id == id)
        .ok_or_else(|| ServerError::NotFound("task request".into()))?;
    let original = state
        .store
        .get_task(&run)
        .await?
        .filter(|r| r.session_id.as_deref() == Some(&task.session_id))
        .ok_or_else(|| ServerError::NotFound("task request".into()))?;
    Ok(Json(
        json!({"task_id":id,"run_id":run,"source":original.source,"created_at":original.created_at,
        "redacted_request":stream_privacy::Stream::new(&state).complete(&original.prompt)}),
    ))
}

async fn export(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let detail = state.store.user_task(&id).await?;
    Ok((
        [
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"user-task.json\"",
            ),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Json(json!({"schema":"cuemesh.user-task/v1","exported_at":now(),"record":detail})),
    ))
}

async fn remove(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<StatusCode, ServerError> {
    state.store.delete_user_task(&id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Retention {
    completed_older_than_days: u32,
}

async fn prune(
    ScopedState(state): ScopedState,
    Json(req): Json<Retention>,
) -> Result<Json<Value>, ServerError> {
    let count = state
        .store
        .prune_user_tasks(req.completed_older_than_days)
        .await?;
    Ok(Json(json!({"deleted":count,"batch_limit":500})))
}

async fn recovery(
    ScopedState(state): ScopedState,
    Path(session): Path<String>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &session).await?;
    Ok(Json(recover(&state, &session).await?))
}

async fn action(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Action>, ServerError> {
    Ok(Json(state.store.user_action(&id).await?))
}

async fn reconcile(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Action>, ServerError> {
    let current = state.store.user_action(&id).await?;
    Ok(Json(buddy::reconcile(&state, current).await?))
}
