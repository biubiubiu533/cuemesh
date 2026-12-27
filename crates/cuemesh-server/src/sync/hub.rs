//! The hub side: routes for node credentials only. A node presents one
//! random `cm_node_` bearer whose SHA-256 the operator pinned to exactly one
//! node ID in `CUEMESH_SYNC_NODES_FILE`. The file is re-read (bounded) on every
//! request; replacing it atomically revokes. A malformed file or duplicated
//! digest fails closed. Owner tokens, relay tokens and cookies grant nothing.
use super::*;
use axum::body::Body;
use axum::Extension;
use cuemesh_persist::{SyncChangePage, SyncPushOutcome, SyncRecord};
use sha2::Digest;
use std::collections::{HashMap, HashSet};
use subtle::ConstantTimeEq;
use tokio::io::AsyncReadExt;

pub(super) const MAX_PUSH_BODY: usize = 1024 * 1024;
pub(super) const MAX_RECORDS: usize = 100;
const MAX_NODES_FILE: usize = 256 * 1024;

fn bearer(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

/// Reserve the node prefix on every route outside the hub routes (relay
/// tokens are reserved separately), including tokenless loopback and browser
/// auth. A second header or cookie cannot turn a node credential into an owner.
pub(crate) async fn reject_node_credentials(request: Request<Body>, next: Next) -> Response {
    let headers = request.headers();
    let scoped = headers
        .get_all(header::AUTHORIZATION)
        .iter()
        .filter_map(|v| v.to_str().ok().and_then(bearer))
        .chain(
            headers
                .get_all("x-cuemesh-token")
                .iter()
                .filter_map(|v| v.to_str().ok()),
        )
        .any(|t| t.starts_with(NODE_PREFIX));
    if scoped {
        ServerError::Unauthorized.into_response()
    } else {
        next.run(request).await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    node_id: String,
    token_sha256: String,
    // A malformed or explicit null binding must never select legacy access.
    #[serde(default, deserialize_with = "memory_grant")]
    memory: Option<memory::Access>,
}

fn memory_grant<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<memory::Access>, D::Error> {
    memory::Access::deserialize(d).map(Some)
}

#[derive(Clone)]
pub(super) struct MemoryNode {
    pub(super) node_id: String,
    pub(super) hub_lineage: String,
    pub(super) access: memory::Access,
}

struct RegisteredNode {
    hash: [u8; 32],
    node_id: String,
    memory: Option<memory::Access>,
}

fn canonical_node_id(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| id.hyphenated().to_string() == value)
}

/// Read and validate the complete grant file on every request. Never logs or
/// caches the document. A hub account maps to just one user and permission.
async fn grants(path: &std::path::Path) -> Result<Vec<RegisteredNode>, ServerError> {
    let fail = || ServerError::Unauthorized;
    let metadata = tokio::fs::metadata(path).await.map_err(|_| fail())?;
    if !metadata.is_file() || metadata.len() > MAX_NODES_FILE as u64 {
        return Err(fail());
    }
    let mut data = Vec::with_capacity(metadata.len() as usize);
    tokio::fs::File::open(path)
        .await
        .map_err(|_| fail())?
        .take(MAX_NODES_FILE as u64 + 1)
        .read_to_end(&mut data)
        .await
        .map_err(|_| fail())?;
    if data.len() > MAX_NODES_FILE {
        return Err(fail());
    }
    let grants: Vec<Grant> = serde_json::from_slice(&data).map_err(|_| fail())?;
    let mut used = HashSet::new();
    let mut nodes = Vec::with_capacity(grants.len());
    let mut accounts = HashMap::new();
    let mut identities = HashMap::new();
    for row in grants {
        let mut hash = [0u8; 32];
        if !canonical_node_id(&row.node_id)
            || row.token_sha256.len() != 64
            || row.token_sha256.bytes().any(|b| b.is_ascii_uppercase())
            || hex::decode_to_slice(&row.token_sha256, &mut hash).is_err()
            || !used.insert(hash)
        {
            return Err(fail());
        }
        if let Some(access) = &row.memory {
            if !access.valid()
                || accounts
                    .insert(access.binding.account_id.clone(), access.clone())
                    .is_some_and(|old| old != *access)
            {
                return Err(fail());
            }
        }
        if identities
            .insert(row.node_id.clone(), row.memory.clone())
            .is_some_and(|old| old != row.memory)
        {
            return Err(fail());
        }
        nodes.push(RegisteredNode {
            hash,
            node_id: row.node_id,
            memory: row.memory,
        });
    }
    Ok(nodes)
}

pub(super) async fn account_access(state: &AppState) -> Result<memory::Access, ServerError> {
    let path = state.sync.nodes_file().ok_or(ServerError::Forbidden)?;
    grants(path)
        .await?
        .into_iter()
        .filter_map(|g| g.memory)
        .find(|access| access.binding.account_id == state.account_id)
        .ok_or(ServerError::Forbidden)
}

async fn bound_node(
    path: &std::path::Path,
    digest: &[u8; 32],
) -> Result<RegisteredNode, ServerError> {
    let mut matched = None;
    for node in grants(path).await? {
        if bool::from(node.hash.ct_eq(digest)) {
            matched = Some(node);
        }
    }
    matched.ok_or(ServerError::Unauthorized)
}

/// The authenticated node, inserted by [`guard`].
#[derive(Clone)]
pub(super) struct NodeId(pub(super) String);

fn node_digest(headers: &HeaderMap) -> Result<[u8; 32], ServerError> {
    // Exactly one Authorization header, and no second credential channel.
    if headers.contains_key("x-cuemesh-token") {
        return Err(ServerError::Unauthorized);
    }
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next().ok_or(ServerError::Unauthorized)?;
    if values.next().is_some() {
        return Err(ServerError::Unauthorized);
    }
    let token = value
        .to_str()
        .ok()
        .and_then(bearer)
        .ok_or(ServerError::Unauthorized)?;
    if !super::config::well_formed_node_token(token) {
        return Err(ServerError::Unauthorized);
    }
    Ok(Sha256::digest(token.as_bytes()).into())
}

pub(super) async fn guard(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    authenticate_node(state, request, next, false).await
}

pub(super) async fn memory_guard(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    authenticate_node(state, request, next, true).await
}

async fn authenticate_node(
    state: AppState,
    mut request: Request<Body>,
    next: Next,
    scoped: bool,
) -> Response {
    let Some(path) = state.sync.nodes_file() else {
        // Not a hub: indistinguishable from an unknown route for a node.
        return ServerError::NotFound("sync hub is not enabled".into()).into_response();
    };
    let node = match node_digest(request.headers()) {
        Ok(digest) => bound_node(path, &digest).await,
        Err(error) => Err(error),
    };
    match node {
        Ok(node) if node.memory.is_some() == scoped => {
            if let Err(error) = state.policy().and_then(|p| {
                p.device(&format!("sync:{}", node.node_id))
                    .require(crate::Operation::Read)
            }) {
                return no_store(error.into_response()).await;
            }
            if let Some(access) = node.memory {
                let subject = match crate::quotas::memory_node(&state, &access.binding).await {
                    Ok(subject) => subject,
                    Err(error) => return no_store(error.into_response()).await,
                };
                // Resolve the operator's lineage before entering the account
                // context. The node sees only its grant-bound memory view.
                let hub_lineage = match state.store.sync_identity().await {
                    Ok(identity) => identity.node_id,
                    Err(error) => {
                        return no_store(ServerError::Persist(error).into_response()).await
                    }
                };
                request.extensions_mut().insert(MemoryNode {
                    node_id: node.node_id,
                    hub_lineage,
                    access,
                });
                return no_store(subject.scope(next.run(request)).await).await;
            }
            request.extensions_mut().insert(NodeId(node.node_id));
            let response = next.run(request).await;
            no_store(response).await
        }
        Ok(_) => no_store(ServerError::Unauthorized.into_response()).await,
        Err(error) => no_store(error.into_response()).await,
    }
}

pub(super) async fn hello(
    State(state): State<AppState>,
    Extension(NodeId(node_id)): Extension<NodeId>,
) -> Result<Json<Value>, ServerError> {
    let identity = state.store.sync_identity().await?;
    Ok(Json(
        json!({ "node_id": node_id, "hub_lineage": identity.node_id }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PushBody {
    records: Vec<SyncRecord>,
}

pub(super) fn validate_batch(records: &[SyncRecord]) -> Result<(), ServerError> {
    if records.len() > MAX_RECORDS {
        return Err(ServerError::InvalidRequest(format!(
            "a push carries at most {MAX_RECORDS} records"
        )));
    }
    let mut previous = 0;
    for record in records {
        if record.origin_seq <= previous {
            return Err(ServerError::InvalidRequest(
                "origin_seq must be positive and strictly increasing".into(),
            ));
        }
        previous = record.origin_seq;
        if record.kind.is_empty()
            || record.kind.len() > 64
            || record.key.is_empty()
            || record.key.len() > 1024
            || record.key.contains('\0')
        {
            return Err(ServerError::InvalidRequest("invalid sync record".into()));
        }
    }
    Ok(())
}

pub(super) async fn push(
    State(state): State<AppState>,
    Extension(NodeId(node_id)): Extension<NodeId>,
    Json(PushBody { records }): Json<PushBody>,
) -> Result<Json<SyncPushOutcome>, ServerError> {
    validate_batch(&records)?;
    // Conflict("node_lineage_mismatch") becomes 409 for the whole batch.
    Ok(Json(state.store.hub_apply_push(&node_id, &records).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ChangesQuery {
    after: Option<i64>,
    limit: Option<usize>,
}

pub(super) async fn changes(
    State(state): State<AppState>,
    Extension(NodeId(node_id)): Extension<NodeId>,
    Query(query): Query<ChangesQuery>,
) -> Result<Json<SyncChangePage>, ServerError> {
    let after = query.after.unwrap_or(0);
    let limit = query.limit.unwrap_or(MAX_RECORDS);
    if after < 0 || !(1..=MAX_RECORDS).contains(&limit) {
        return Err(ServerError::InvalidRequest(format!(
            "after must be non-negative and limit 1 to {MAX_RECORDS}"
        )));
    }
    Ok(Json(state.store.hub_changes(after, limit, &node_id).await?))
}
