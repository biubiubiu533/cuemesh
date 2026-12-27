//! Account-token API. The request can name a visibility class, never a
//! database, origin, bearer or remote principal.
use super::*;
use accounts::ScopedState;
use axum::body::Body;
use collaboration::agent_namespace;
use cuemesh_persist::SyncRole;

pub(crate) fn account_routes(state: &AppState) -> Router<AppState> {
    Router::new()
        .route("/api/v1/sync/memory/status", get(status))
        .route("/api/v1/sync/memory/enabled", put(enable))
        .route("/api/v1/sync/memory/conflicts", get(conflicts))
        .route("/api/v1/sync/memory/conflicts/{id}", post(acknowledge))
        .route("/api/v1/sync/memory/agents/{id}", post(add))
        .route("/api/v1/sync/memory/agents/{id}/promote", post(promote))
        .route("/api/v1/sync/memory/agents/{id}/retire", post(retire))
        .route(
            "/api/v1/sync/memory/agents/{id}/recall",
            post(recall::recall),
        )
        .route(
            "/api/v1/sync/memory/agents/{id}/local/{memory_id}",
            axum::routing::delete(forget),
        )
        .layer(DefaultBodyLimit::max(32 * 1024))
        .layer(middleware::from_fn_with_state(state.clone(), account_guard))
        .layer(middleware::map_response(no_store))
}

/// Retain the stricter explicit-credential check for the default owner,
/// including on an otherwise anonymous local listener.
async fn account_guard(
    ScopedState(state): ScopedState,
    request: Request<Body>,
    next: Next,
) -> Response {
    if state.account_id == accounts::DEFAULT_ACCOUNT_ID {
        collaboration::require_instance_owner(State(state), request, next).await
    } else if !request
        .extensions()
        .get::<cuemesh_core::platform::Principal>()
        .is_some_and(|p| {
            p.auth_method == cuemesh_core::platform::AuthMethod::StaticToken
                && crate::identity::account_id(p) == Some(state.account_id.as_str())
        })
    {
        // A per-user grant or a role label is not the account's node pairing.
        ServerError::Forbidden.into_response()
    } else {
        next.run(request).await
    }
}

pub(super) struct View {
    pub store: Arc<dyn cuemesh_persist::hybrid::HybridStore>,
    pub space: Space,
    pub hub: bool,
    pub peer: Option<Arc<Peer>>,
}

impl View {
    pub async fn open(
        root: &AppState,
        state: &AppState,
        scope: Scope,
        write: bool,
    ) -> Result<Self, ServerError> {
        if state.sync.is_hub() {
            // The hub's central database holds only explicitly scoped records
            // here. It can be PostgreSQL even when the account has local files.
            let access = hub::account_access(state).await?;
            return Ok(Self {
                store: access.hub_store(root)?,
                space: access.space(scope, write)?,
                hub: true,
                peer: None,
            });
        }
        let mapping = bound(state).await?;
        let peer = state.sync.memories.get(&state.account_id).cloned();
        if peer.as_ref().is_some_and(|p| p.binding != mapping.binding) {
            return Err(ServerError::Forbidden);
        }
        let access = Access {
            binding: mapping.binding.remote,
            team: peer.as_ref().map_or(Permission::None, |p| p.team),
        };
        Ok(Self {
            store: state.store.clone(),
            space: access.space(scope, write)?,
            hub: false,
            peer,
        })
    }

    async fn write(self, operation: MemoryWrite) -> Result<StoredMemory, ServerError> {
        let result = self
            .store
            .write_scoped_memory(self.space, operation)
            .await?;
        if let Some(peer) = self.peer {
            peer.wake.notify_one();
        }
        Ok(result)
    }
}

async fn bound(state: &AppState) -> Result<Mapping, ServerError> {
    state
        .store
        .memory_mapping()
        .await?
        .filter(|m| m.binding.local_account == state.account_id)
        .ok_or_else(|| ServerError::Conflict("memory_sync_not_bound".into()))
}

pub(super) async fn private_store(state: &AppState) -> Result<(), ServerError> {
    if state.store.sync_identity().await?.role != SyncRole::Off {
        // The legacy single-owner protocol would upload this note automatically.
        bound(state).await?;
    }
    Ok(())
}

async fn status(ScopedState(state): ScopedState) -> Result<Json<Value>, ServerError> {
    let status = state.store.sync_status().await?;
    let mapping = state.store.memory_mapping().await?;
    let peer = state.sync.memories.get(&state.account_id);
    let enabled = peer.is_some_and(|p| {
        mapping
            .as_ref()
            .is_some_and(|m| !m.paused && m.binding == p.binding)
    });
    Ok(Json(json!({
        "local_account": state.account_id, "node_id": status.node_id,
        "enabled": enabled, "mapping": mapping, "status": status,
        "team": peer.map_or(Permission::None, |p| p.team),
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Enable {
    enabled: bool,
}

async fn enable(
    ScopedState(state): ScopedState,
    Json(input): Json<Enable>,
) -> Result<Json<Value>, ServerError> {
    let mapping = bound(&state).await?;
    let peer = state
        .sync
        .memories
        .get(&state.account_id)
        .filter(|peer| peer.binding == mapping.binding)
        .ok_or_else(|| ServerError::Conflict("memory_sync_not_configured".into()))?;
    let _transfer = peer.transfer.write().await;
    state.store.pause_memory_node(!input.enabled).await?;
    peer.wake.notify_one();
    Ok(Json(json!({ "enabled": input.enabled })))
}

async fn conflicts(
    ScopedState(state): ScopedState,
) -> Result<Json<Vec<SyncConflict>>, ServerError> {
    bound(&state).await?;
    Ok(Json(state.store.list_conflicts(true).await?))
}

async fn acknowledge(
    ScopedState(state): ScopedState,
    Path(id): Path<i64>,
) -> Result<Json<SyncConflict>, ServerError> {
    bound(&state).await?;
    Ok(Json(
        state
            .store
            .resolve_conflict(id, ConflictResolution::Acknowledge)
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Add {
    #[serde(default)]
    scope: Scope,
    memory: NewMemory,
}

async fn add(
    State(root): State<AppState>,
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
    Json(input): Json<Add>,
) -> Result<Json<Value>, ServerError> {
    agent_namespace(&id)?;
    if input.scope == Scope::LocalOnly {
        private_store(&state).await?;
        let memory = state.store.add_private_memory(id, input.memory).await?;
        return Ok(Json(json!({ "scope": input.scope, "memory": memory })));
    }
    let view = View::open(&root, &state, input.scope, true).await?;
    let result = view
        .write(MemoryWrite::Add {
            agent_id: id,
            memory: input.memory,
        })
        .await?;
    Ok(Json(serde_json::to_value(result)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Promote {
    local_id: i64,
}

async fn promote(
    State(root): State<AppState>,
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
    Json(input): Json<Promote>,
) -> Result<Json<StoredMemory>, ServerError> {
    agent_namespace(&id)?;
    let view = View::open(&root, &state, Scope::PersonalCloud, true).await?;
    Ok(Json(
        view.write(MemoryWrite::Promote {
            agent_id: id,
            id: input.local_id,
        })
        .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Retire {
    scope: Scope,
    source: String,
    event_key: String,
}

async fn retire(
    State(root): State<AppState>,
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
    Json(input): Json<Retire>,
) -> Result<StatusCode, ServerError> {
    agent_namespace(&id)?;
    let view = View::open(&root, &state, input.scope, true).await?;
    let key = MemoryKey {
        agent_id: id,
        source: input.source,
        event_key: input.event_key,
    };
    view.write(MemoryWrite::Retire(key)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn forget(
    ScopedState(state): ScopedState,
    Path((id, memory_id)): Path<(String, i64)>,
) -> Result<StatusCode, ServerError> {
    agent_namespace(&id)?;
    private_store(&state).await?;
    if state.store.remove_memory(&id, memory_id).await? {
        state.hot_memory.invalidate(&id);
        if let Some(peer) = state.sync.memories.get(&state.account_id) {
            peer.wake.notify_one();
        }
    }
    Ok(StatusCode::NO_CONTENT)
}
