//! A distinct protocol keeps a new node from accidentally talking to the
//! single-owner feed (and vice versa). The client's target is an assertion,
//! never a selector. The grant is rechecked on every operation.
use super::*;
use axum::Extension;
use hub::MemoryNode;

pub(super) const HELLO: &str = "/api/v1/sync/hub/memory/hello";
pub(super) const PUSH: &str = "/api/v1/sync/hub/memory/push";
pub(super) const CHANGES: &str = "/api/v1/sync/hub/memory/changes";
pub(super) const RECALL: &str = "/api/v1/sync/hub/memory/recall";

pub(in crate::sync) fn hub_routes(state: &AppState) -> Router<AppState> {
    Router::new()
        .route(HELLO, get(hello))
        .route(PUSH, post(push))
        .route(CHANGES, post(changes))
        .route(RECALL, post(recall))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            hub::memory_guard,
        ))
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    pub node_id: String,
    pub hub_lineage: String,
    pub access: Access,
}

impl From<MemoryNode> for Target {
    fn from(node: MemoryNode) -> Self {
        Self {
            node_id: node.node_id,
            hub_lineage: node.hub_lineage,
            access: node.access,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Bound<T> {
    pub target: Target,
    pub request: T,
}

impl<T> Bound<T> {
    fn authorize(self, node: MemoryNode) -> Result<(Target, T), ServerError> {
        let grant = Target::from(node);
        if grant != self.target {
            return Err(ServerError::Forbidden);
        }
        Ok((grant, self.request))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Changes {
    pub scope: Scope,
    pub after: i64,
    pub limit: usize,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Recall {
    pub scope: Scope,
    pub search: MemorySearch,
    /// Only keys in the requested remote space. No private local candidates.
    pub known: Vec<MemoryKey>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Candidates {
    pub items: Vec<Envelope>,
    pub known: Vec<Envelope>,
}

async fn hello(Extension(node): Extension<MemoryNode>) -> Json<Target> {
    Json(node.into())
}

async fn push(
    State(state): State<AppState>,
    Extension(node): Extension<MemoryNode>,
    Json(body): Json<Bound<Vec<SyncRecord>>>,
) -> Result<Json<SyncPushOutcome>, ServerError> {
    let (target, records) = body.authorize(node)?;
    hub::validate_batch(&records)?;
    let result = target
        .access
        .hub_store(&state)?
        .push_memories(
            target.node_id,
            target.access.binding,
            target.access.team.allows(true),
            records,
        )
        .await;
    match result {
        Err(PersistError::InvalidInput("memory_scope_mismatch")) => Err(ServerError::Forbidden),
        other => Ok(Json(other?)),
    }
}

async fn changes(
    State(state): State<AppState>,
    Extension(node): Extension<MemoryNode>,
    Json(body): Json<Bound<Changes>>,
) -> Result<Json<SyncChangePage>, ServerError> {
    let (target, query) = body.authorize(node)?;
    let space = target.access.space(query.scope, false)?;
    Ok(Json(
        target
            .access
            .hub_store(&state)?
            .memory_changes(space, query.after, query.limit)
            .await?,
    ))
}

async fn recall(
    State(state): State<AppState>,
    Extension(node): Extension<MemoryNode>,
    Json(body): Json<Bound<Recall>>,
) -> Result<Json<Candidates>, ServerError> {
    let (target, query) = body.authorize(node)?;
    let space = target.access.space(query.scope, false)?;
    if query
        .known
        .iter()
        .any(|key| key.agent_id != query.search.agent_id)
    {
        return Err(ServerError::Forbidden);
    }
    let store = target.access.hub_store(&state)?;
    let items = store
        .scoped_memories(space.clone(), query.search)
        .await?
        .into_iter()
        .map(|stored| stored.envelope)
        .collect();
    let known = store.known_memories(space, query.known).await?;
    Ok(Json(Candidates { items, known }))
}
