//! Explicit hybrid recall. Only the user's query and already shared keys
//! leave the account. A failed or incomplete remote read is visible even when
//! local results happen to fill the requested page.
use super::*;
use accounts::ScopedState;
use api::View;
use cuemesh_persist::AgentMemory;
use protocol::{Candidates, Recall};
use std::collections::{HashMap, HashSet};

const DEADLINE: Duration = Duration::from_secs(3);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    #[serde(default)]
    scope: Scope,
    #[serde(default)]
    query: String,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct Hit {
    origin: &'static str,
    scope: Scope,
    #[serde(skip_serializing_if = "Option::is_none")]
    local_id: Option<i64>,
    key: MemoryKey,
    content: String,
    priority: i32,
    created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    digest: Option<String>,
}

impl Hit {
    fn private(note: AgentMemory) -> Self {
        Self {
            origin: "local",
            scope: Scope::LocalOnly,
            local_id: Some(note.id),
            key: MemoryKey {
                agent_id: note.agent_id,
                source: note.memory.source,
                event_key: note.memory.event_key,
            },
            content: note.memory.content,
            priority: note.memory.priority,
            created_at: note.created_at,
            digest: None,
        }
    }

    fn shared(scope: Scope, origin: &'static str, local_id: Option<i64>, note: Envelope) -> Self {
        Self {
            origin,
            scope,
            local_id,
            key: note.record.key,
            content: note.record.content.unwrap_or_default(),
            priority: note.record.priority,
            created_at: note.record.created_at,
            digest: Some(note.digest),
        }
    }
}

#[derive(Serialize)]
pub(super) struct ResponsePage {
    items: Vec<Hit>,
    remote_status: &'static str,
    complete: bool,
}

impl ResponsePage {
    fn finish(mut self, limit: usize) -> Json<Self> {
        // Stable ordering keeps local matches ahead on ties.
        self.items
            .sort_by_key(|hit| std::cmp::Reverse(hit.priority));
        self.items.truncate(limit);
        Json(self)
    }
}

pub(super) async fn recall(
    State(root): State<AppState>,
    ScopedState(state): ScopedState,
    Path(agent_id): Path<String>,
    Json(input): Json<Input>,
) -> Result<Json<ResponsePage>, ServerError> {
    collaboration::agent_namespace(&agent_id)?;
    let scope = input.scope;
    let search = MemorySearch {
        agent_id,
        query: input.query,
        limit: input.limit.unwrap_or(12),
    };
    search.validate()?;
    let mut page = ResponsePage {
        items: vec![],
        remote_status: "not_requested",
        complete: true,
    };
    if scope != Scope::TeamShared {
        api::private_store(&state).await?;
        page.items.extend(
            state
                .store
                .local_only_memories(search.clone())
                .await?
                .into_iter()
                .map(Hit::private),
        );
    }
    if scope == Scope::LocalOnly {
        return Ok(page.finish(search.limit));
    }

    let view = View::open(&root, &state, scope, false).await?;
    let local = view
        .store
        .scoped_memories(view.space.clone(), search.clone())
        .await?;
    let mut known = HashMap::new();
    for note in local {
        if !note.envelope.verified(&view.space) {
            page.complete = false;
            continue;
        }
        known.insert(
            note.envelope.record.key.clone(),
            note.envelope.digest.clone(),
        );
        page.items
            .push(Hit::shared(scope, "local", note.local_id, note.envelope));
    }
    if view.hub {
        return Ok(page.finish(search.limit));
    }
    let query = Recall {
        scope,
        search: search.clone(),
        known: known.keys().cloned().collect(),
    };
    let result = match &view.peer {
        Some(peer) => tokio::time::timeout(DEADLINE, client::recall(&state, peer, query))
            .await
            .unwrap_or(Err(Fault::Retry("hub_unreachable"))),
        None => Err(Fault::Retry("paused")),
    };
    match result {
        Ok(remote) => {
            page.remote_status = "available";
            if !merge(&view, &search, scope, known, remote, &mut page.items).await? {
                page.complete = false;
                page.remote_status = "invalid_results";
            }
        }
        Err(error) => {
            page.complete = false;
            page.remote_status = match error {
                Fault::Retry("paused") => "disabled",
                _ => "remote_unavailable",
            };
        }
    }
    Ok(page.finish(search.limit))
}

async fn merge(
    view: &View,
    search: &MemorySearch,
    scope: Scope,
    known: HashMap<MemoryKey, String>,
    remote: Candidates,
    items: &mut Vec<Hit>,
) -> Result<bool, ServerError> {
    if remote.items.len() > search.limit || remote.known.len() > known.len() {
        return Ok(false);
    }
    let mut complete = true;
    let mut retired = HashSet::new();
    for note in remote.known {
        let key = &note.record.key;
        if !note.verified(&view.space) || !known.contains_key(key) {
            complete = false;
        } else if note.record.content.is_none() {
            retired.insert(key.clone());
        } else if known[key] != note.digest {
            // A valid digest computed over different content still cannot
            // replace an immutable key already recorded by this node.
            complete = false;
        }
    }
    items.retain(|hit| hit.scope != scope || !retired.contains(&hit.key));

    let mut verified = Vec::new();
    let query = search.query.to_lowercase();
    let mut seen = HashSet::new();
    for note in remote.items {
        let record = &note.record;
        if !note.verified(&view.space)
            || record.key.agent_id != search.agent_id
            || !record
                .content
                .as_ref()
                .is_some_and(|text| text.to_lowercase().contains(&query))
            || !seen.insert(record.key.clone())
            || known
                .get(&record.key)
                .is_some_and(|digest| digest != &note.digest)
        {
            complete = false;
            continue;
        }
        if !known.contains_key(&record.key) && !retired.contains(&record.key) {
            verified.push(note);
        }
    }
    // An offline retirement can be absent from the live local search. Check
    // every remaining remote key against durable state before returning it.
    let keys = verified
        .iter()
        .map(|note| note.record.key.clone())
        .collect();
    let existing = view.store.known_memories(view.space.clone(), keys).await?;
    let by_key: HashMap<_, _> = existing.iter().map(|n| (&n.record.key, n)).collect();
    for note in verified {
        if let Some(local) = by_key.get(&note.record.key) {
            if !local.verified(&view.space)
                || (local.record.content.is_some() && local.digest != note.digest)
            {
                complete = false;
            }
            continue;
        }
        items.push(Hit::shared(scope, "remote", None, note));
    }
    Ok(complete)
}
