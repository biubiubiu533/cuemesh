//! One independent worker and backoff per configured account. The supervisor
//! owns its JoinSet, so aborting the service handle stops all child workers.
use super::*;
use node::{classify, read_json, send, store_fault};
use protocol::{Bound, Candidates, Changes, Recall, Target};
use serde::de::DeserializeOwned;

pub(in crate::sync) fn spawn(root: AppState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut workers = tokio::task::JoinSet::new();
        if let Role::Node { hub, token } = &root.sync.role {
            workers.spawn(node::run(root.clone(), hub.clone(), token.clone()));
        }
        for (account, peer) in root.sync.memories.iter() {
            if let Ok(state) = root.for_account_id(account).await {
                workers.spawn(run(state, peer.clone()));
            }
        }
        while let Some(result) = workers.join_next().await {
            if result.is_err() {
                eprintln!("CueMesh memory sync worker stopped unexpectedly");
            }
        }
    })
}

async fn run(state: AppState, peer: Arc<Peer>) {
    let Ok(http) = node::client(&peer.hub) else {
        let _ = state.store.set_sync_error("client_failed").await;
        return;
    };
    let mut delay = state.sync.poll;
    loop {
        let result = {
            let _transfer = peer.transfer.read().await;
            cycle(&state, &peer, &http).await
        };
        match result {
            Ok(more) => {
                let _ = state.store.set_sync_success(&now()).await;
                if more {
                    tokio::task::yield_now().await;
                    continue;
                }
            }
            Err(Fault::Retry("paused")) => {}
            Err(error) => {
                let _ = state.store.set_sync_error(error.code()).await;
                if matches!(error, Fault::Stop(_)) {
                    return;
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(state.sync.backoff_max);
                continue;
            }
        }
        delay = state.sync.poll;
        tokio::select! {
            _ = peer.wake.notified() => {},
            _ = tokio::time::sleep(state.sync.poll) => {},
        }
    }
}

/// Revalidate the account generation as well as the stored binding. An old
/// worker cannot resume against an account that was deleted and recreated.
async fn active(state: &AppState, peer: &Peer) -> Result<Mapping, Fault> {
    if state.account_id != accounts::DEFAULT_ACCOUNT_ID {
        let env = state
            .accounts
            .get_or_open_env(&state.account_id)
            .await
            .map_err(|_| Fault::Stop("account_revoked"))?;
        if !Arc::ptr_eq(&env.scope, &state.scope) {
            return Err(Fault::Stop("account_revoked"));
        }
    }
    let mapping = state
        .store
        .memory_mapping()
        .await
        .map_err(store_fault)?
        .filter(|m| m.binding == peer.binding && m.binding.local_account == state.account_id)
        .ok_or(Fault::Stop("memory_binding_mismatch"))?;
    if mapping.paused {
        return Err(Fault::Retry("paused"));
    }
    Ok(mapping)
}

struct Session<'a> {
    state: &'a AppState,
    peer: &'a Peer,
    http: &'a reqwest::Client,
    target: Target,
}

impl<'a> Session<'a> {
    async fn open(
        state: &'a AppState,
        peer: &'a Peer,
        http: &'a reqwest::Client,
    ) -> Result<Self, Fault> {
        active(state, peer).await?;
        let identity = state.store.sync_identity().await.map_err(store_fault)?;
        let response = send(
            http.get(peer.hub.endpoint(protocol::HELLO))
                .bearer_auth(peer.token.expose()),
        )
        .await?;
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        let target: Target = read_json(response).await?;
        if target.node_id != identity.node_id {
            return Err(Fault::Stop("node_mismatch"));
        }
        if target.access.binding != peer.binding.remote {
            return Err(Fault::Stop("memory_binding_mismatch"));
        }
        if Uuid::parse_str(&target.hub_lineage).is_err() {
            return Err(Fault::Retry("invalid_response"));
        }
        state
            .store
            .bind_hub_lineage(&target.hub_lineage)
            .await
            .map_err(store_fault)?;
        Ok(Self {
            state,
            peer,
            http,
            target,
        })
    }

    async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        request: impl Serialize,
    ) -> Result<T, Fault> {
        active(self.state, self.peer).await?;
        let body = Bound {
            target: self.target.clone(),
            request,
        };
        let response = send(
            self.http
                .post(self.peer.hub.endpoint(path))
                .bearer_auth(self.peer.token.expose())
                .json(&body),
        )
        .await?;
        if response.status() == reqwest::StatusCode::CONFLICT {
            let error: Value = read_json(response).await?;
            if error["error"] == "node_lineage_mismatch" {
                return Err(Fault::Stop("node_lineage_mismatch"));
            }
            return Err(Fault::Retry("hub_rejected"));
        }
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        read_json(response).await
    }

    fn can_share(&self, write: bool) -> bool {
        self.peer.team.allows(write) && self.target.access.team.allows(write)
    }

    async fn push(&self, after: i64) -> Result<bool, Fault> {
        let store = &self.state.store;
        let pending = store
            .outbox_batch(after, hub::MAX_RECORDS)
            .await
            .map_err(store_fault)?;
        let mut batch = node::budget(&pending);
        if batch.is_empty() && !pending.is_empty() {
            return Err(Fault::Stop("record_too_large"));
        }
        for (index, record) in batch.iter().enumerate() {
            // Never send a damaged, legacy or mis-bound row, even to the
            // configured origin. The hub repeats these checks independently.
            let envelope = Envelope::decode(&record.kind, &record.key, &record.payload)
                .map_err(|_| Fault::Stop("invalid_memory_outbox"))?;
            let space = &envelope.record.space;
            let binding = &self.target.access.binding;
            if *space != binding.personal() && *space != binding.team() {
                return Err(Fault::Stop("memory_scope_mismatch"));
            }
            if space.is_team() && !self.can_share(true) {
                if index == 0 {
                    // Surface a permission downgrade as a durable conflict
                    // without uploading the note or blocking personal sync.
                    let denied = cuemesh_persist::SyncResult {
                        origin_seq: record.origin_seq,
                        status: "rejected".into(),
                        code: Some("team_write_denied".into()),
                        hub_revision: None,
                        current: None,
                    };
                    store
                        .ack_outbox(record.origin_seq, &[denied])
                        .await
                        .map_err(store_fault)?;
                    return Ok(true);
                }
                batch = &batch[..index];
                break;
            }
        }
        if let Some(last) = batch.last() {
            let outcome: SyncPushOutcome = self.post(protocol::PUSH, batch).await?;
            if outcome.acked_through != last.origin_seq
                || outcome.results.len() != batch.len()
                || outcome.results.iter().zip(batch).any(|(r, sent)| {
                    r.origin_seq != sent.origin_seq
                        || r.current.is_some()
                        || r.hub_revision.is_some()
                        || !matches!(
                            (r.status.as_str(), r.code.as_deref()),
                            ("applied", None)
                                | ("duplicate", None | Some("retired"))
                                | ("conflict", Some("content_mismatch"))
                        )
                })
            {
                return Err(Fault::Retry("invalid_response"));
            }
            store
                .ack_outbox(last.origin_seq, &outcome.results)
                .await
                .map_err(store_fault)?;
        }
        Ok(batch.len() < pending.len() || pending.len() == hub::MAX_RECORDS)
    }

    async fn pull(&self, scope: Scope, after: i64) -> Result<bool, Fault> {
        let space = self
            .target
            .access
            .space(scope, false)
            .map_err(|_| Fault::Retry("unauthorized"))?;
        let page: SyncChangePage = self
            .post(
                protocol::CHANGES,
                Changes {
                    scope,
                    after,
                    limit: hub::MAX_RECORDS,
                },
            )
            .await?;
        let more = page.has_more;
        if !page.changes.is_empty() || more || page.next_after != after {
            self.state
                .store
                .apply_memory_changes(space, page)
                .await
                .map_err(|e| match e {
                    PersistError::InvalidInput(_) => Fault::Retry("invalid_response"),
                    _ => store_fault(e),
                })?;
        }
        Ok(more)
    }
}

pub(in crate::sync) async fn cycle(
    state: &AppState,
    peer: &Peer,
    http: &reqwest::Client,
) -> Result<bool, Fault> {
    let session = Session::open(state, peer, http).await?;
    let status = state.store.sync_status().await.map_err(store_fault)?;
    let mut more = session.push(status.pushed_through).await?;
    more |= session
        .pull(Scope::PersonalCloud, status.pull_after)
        .await?;
    if session.can_share(false) {
        let mapping = active(state, peer).await?;
        more |= session.pull(Scope::TeamShared, mapping.team_after).await?;
    }
    Ok(more)
}

pub(super) async fn recall(
    state: &AppState,
    peer: &Peer,
    query: Recall,
) -> Result<Candidates, Fault> {
    let _transfer = peer.transfer.read().await;
    let http = node::client(&peer.hub).map_err(|_| Fault::Retry("client_failed"))?;
    let session = Session::open(state, peer, &http).await?;
    if query.scope == Scope::TeamShared && !session.can_share(false) {
        return Err(Fault::Retry("unauthorized"));
    }
    session.post(protocol::RECALL, query).await
}
