//! Account-bound memory replication. Only the node's explicit memory commands
//! and retirement of a linked personal note may append to its outbox. The hub
//! never puts these records into the single-owner memory or change feed.
use super::*;
use crate::{NewMemory, PostgresStore, RelationalStore};
use async_trait::async_trait;
use sha2::{Digest, Sha256};

mod records;
mod replication;
mod store;

pub(super) use records::retire_linked;
pub(super) use store::is_bound;
pub use store::{HybridStore, MemoryWrite};

/// The hub grants team reads and writes independently of a personal space.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamAccess {
    #[default]
    None,
    Read,
    Write,
}

impl TeamAccess {
    pub fn allows(self, write: bool) -> bool {
        self == Self::Write || (!write && self == Self::Read)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub account_id: String,
    pub tenant_id: String,
    pub user_id: String,
}

impl Binding {
    pub fn valid(&self) -> bool {
        [&self.account_id, &self.tenant_id, &self.user_id]
            .into_iter()
            .all(|id| {
                !id.is_empty()
                    && id.len() <= 128
                    && id.trim() == id
                    && !id.chars().any(char::is_control)
            })
    }

    pub fn personal(&self) -> Space {
        Space::PersonalCloud {
            binding: self.clone(),
        }
    }

    pub fn team(&self) -> Space {
        Space::TeamShared {
            tenant_id: self.tenant_id.clone(),
        }
    }
}

/// A local account is free to have a different name from the hub account.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeBinding {
    pub local_account: String,
    pub hub_origin: String,
    pub remote: Binding,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Mapping {
    pub binding: NodeBinding,
    pub paused: bool,
    pub team_after: i64,
}

/// There is deliberately no wire representation for a local-only space.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case", deny_unknown_fields)]
pub enum Space {
    PersonalCloud { binding: Binding },
    TeamShared { tenant_id: String },
}

impl Space {
    pub fn is_team(&self) -> bool {
        matches!(self, Self::TeamShared { .. })
    }

    fn belongs_to(&self, binding: &Binding) -> bool {
        match self {
            Self::PersonalCloud { binding: owner } => owner == binding,
            Self::TeamShared { tenant_id } => tenant_id == &binding.tenant_id,
        }
    }

    pub(crate) fn storage_key(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryKey {
    pub agent_id: String,
    pub source: String,
    pub event_key: String,
}

impl MemoryKey {
    fn check(&self, content: Option<&str>) -> Result<()> {
        feed::check_memory(&self.agent_id, &self.source, &self.event_key, content)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryState {
    pub space: Space,
    pub key: MemoryKey,
    pub content: Option<String>,
    pub priority: i32,
    pub created_at: String,
}

impl MemoryState {
    fn add(space: Space, agent_id: String, memory: NewMemory, created_at: String) -> Self {
        Self {
            space,
            key: MemoryKey {
                agent_id,
                source: memory.source,
                event_key: memory.event_key,
            },
            content: Some(memory.content),
            priority: memory.priority,
            created_at,
        }
    }

    fn retire(space: Space, key: MemoryKey) -> Self {
        Self {
            space,
            key,
            content: None,
            priority: 0,
            created_at: crate::now(),
        }
    }

    fn validate(&self) -> Result<()> {
        self.key.check(self.content.as_deref())?;
        if (self.content.is_none() && self.priority != 0)
            || self.created_at.len() > 64
            || chrono::DateTime::parse_from_rfc3339(&self.created_at).is_err()
        {
            return Err(PersistError::InvalidInput("invalid memory state"));
        }
        Ok(())
    }

    fn kind(&self) -> &'static str {
        if self.content.is_some() {
            "memory.add"
        } else {
            "memory.retire"
        }
    }

    fn entity_key(&self) -> Result<String> {
        checksum(&(&self.space, &self.key))
    }
}

fn checksum(value: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(value)?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

/// The digest is computed at commit, persisted, and never reissued on read.
/// It binds the entire value (including the natural key and space).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Envelope {
    pub record: MemoryState,
    pub digest: String,
}

impl Envelope {
    fn seal(record: MemoryState) -> Result<Self> {
        record.validate()?;
        Ok(Self {
            digest: checksum(&record)?,
            record,
        })
    }

    pub fn verified(&self, expected: &Space) -> bool {
        &self.record.space == expected
            && self.record.validate().is_ok()
            && checksum(&self.record).is_ok_and(|digest| digest == self.digest)
    }

    pub fn decode(kind: &str, key: &str, payload: &Value) -> Result<Self> {
        let invalid = || PersistError::InvalidInput("invalid scoped memory record");
        let envelope: Self = serde_json::from_value(payload.clone()).map_err(|_| invalid())?;
        if envelope.record.kind() != kind
            || envelope.record.entity_key()? != key
            || !envelope.verified(&envelope.record.space)
        {
            return Err(invalid());
        }
        Ok(envelope)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StoredMemory {
    pub envelope: Envelope,
    /// Only personal notes projected into this account's native memory have an ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_id: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySearch {
    pub agent_id: String,
    pub query: String,
    pub limit: usize,
}

impl MemorySearch {
    pub fn validate(&self) -> Result<()> {
        feed::check_memory(&self.agent_id, "search", "search", None)?;
        if self.query.len() > 512 || self.query.contains('\0') || !(1..=32).contains(&self.limit) {
            return Err(PersistError::InvalidInput("invalid memory search"));
        }
        Ok(())
    }

    fn pattern(&self) -> String {
        let literal = self
            .query
            .replace('!', "!!")
            .replace('%', "!%")
            .replace('_', "!_");
        format!("%{literal}%")
    }
}
