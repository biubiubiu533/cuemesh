//! Operator-managed, digest-only credentials for individual humans in a
//! shared account. A member grant never confers instance administration.
use cuemesh_core::platform::{AuthMethod, Principal, DEFAULT_WORKSPACE_ID};
use serde::Deserialize;
use std::collections::HashSet;
use subtle::ConstantTimeEq;

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct Members {
    members: Vec<Member>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    account: String,
    id: String,
    token_sha256: String,
    #[serde(default)]
    approver: bool,
}

impl Members {
    pub(crate) fn load() -> Result<Self, String> {
        let Some(path) = std::env::var_os("CUEMESH_MEMBERS_FILE") else {
            return Ok(Self::default());
        };
        let file = std::fs::File::open(path).map_err(|_| "cannot open CUEMESH_MEMBERS_FILE")?;
        Self::parse(file)
    }

    pub(crate) fn parse(reader: impl std::io::Read) -> Result<Self, String> {
        const INVALID: &str = "invalid or duplicate entry in CUEMESH_MEMBERS_FILE";
        let config: Self = serde_json::from_reader(reader).map_err(|_| INVALID)?;
        let mut keys = HashSet::new();
        let mut names = HashSet::new();
        for member in &config.members {
            if crate::accounts::validate_account_id(&member.account).is_err()
                || !(1..=128).contains(&member.id.len())
                || !member
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'@'))
                || member.token_sha256.len() != 64
                || !member
                    .token_sha256
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                || !keys.insert(&member.token_sha256)
                || !names.insert((&member.account, &member.id))
            {
                return Err(INVALID.into());
            }
        }
        Ok(config)
    }

    pub(crate) fn configured(&self) -> bool {
        !self.members.is_empty()
    }

    pub(crate) fn resolve(&self, digest: &str) -> Option<Principal> {
        let member = self
            .members
            .iter()
            .find(|m| bool::from(m.token_sha256.as_bytes().ct_eq(digest.as_bytes())))?;
        let mut roles = vec!["account-user".into()];
        if member.approver {
            roles.push("approver".into());
        }
        Some(Principal {
            subject_id: format!("member:{}", member.id),
            tenant_id: member.account.clone(),
            workspace_id: DEFAULT_WORKSPACE_ID.into(),
            roles,
            scopes: vec!["account:read".into(), "account:write".into()],
            auth_method: AuthMethod::StaticToken,
        })
    }
}
