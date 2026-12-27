//! Opt-in, account-bound memory sync. Configuration chooses the only remote
//! a local account can contact. Only the hub grant selects a remote space.
use super::config::{HubTarget, NodeToken, Role};
use super::node::{self, Fault};
use super::*;
use cuemesh_persist::hybrid::{
    Binding, Envelope, Mapping, MemoryKey, MemorySearch, MemoryWrite, NodeBinding, Space,
    StoredMemory,
};
use cuemesh_persist::{NewMemory, SyncChangePage, SyncPushOutcome, SyncRecord};
use serde::Serialize;
use std::collections::BTreeMap;

mod api;
mod client;
mod protocol;
mod recall;
mod settings;

pub(crate) use api::account_routes;
#[cfg(test)]
pub(super) use client::cycle;
pub(super) use client::spawn;
pub(super) use protocol::hub_routes;
#[cfg(test)]
pub(super) use settings::parse_peers;
pub(super) use settings::{configure, load_peers};

pub(super) type Peers = Arc<BTreeMap<String, Arc<Peer>>>;

pub(super) struct Peer {
    binding: NodeBinding,
    team: Permission,
    hub: HubTarget,
    token: NodeToken,
    wake: Notify,
    // A successful pause completes after any already authorized requests.
    transfer: tokio::sync::RwLock<()>,
}

pub(super) use cuemesh_persist::hybrid::TeamAccess as Permission;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Access {
    pub(super) binding: Binding,
    #[serde(default)]
    pub(super) team: Permission,
}

impl Access {
    fn hub_store(
        &self,
        root: &AppState,
    ) -> Result<Arc<dyn cuemesh_persist::hybrid::HybridStore>, ServerError> {
        if !root.sync.is_hub() || root.account_id != accounts::DEFAULT_ACCOUNT_ID || !self.valid() {
            return Err(ServerError::Forbidden);
        }
        match root.store.tenants() {
            Some(tenants) => Ok(tenants.hub_memories(&self.binding, self.team)?),
            None => Ok(root.store.clone()),
        }
    }

    pub(super) fn valid(&self) -> bool {
        self.binding.valid() && accounts::validate_account_id(&self.binding.account_id).is_ok()
    }

    fn space(&self, scope: Scope, write: bool) -> Result<Space, ServerError> {
        match scope {
            Scope::PersonalCloud => Ok(self.binding.personal()),
            Scope::TeamShared if self.team.allows(write) => Ok(self.binding.team()),
            _ => Err(ServerError::Forbidden),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Scope {
    #[default]
    LocalOnly,
    PersonalCloud,
    TeamShared,
}
