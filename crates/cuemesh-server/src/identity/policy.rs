//! Operator-owned trust anchors and explicit account grants. Nothing in this
//! file is selected by an HTTP tenant, account or workspace hint.
use super::jwks::KeyCache;
use crate::accounts;
use cuemesh_core::platform::{AuthMethod, Principal};
use jsonwebtoken::Algorithm;
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyFile {
    providers: Vec<Provider>,
    mappings: Vec<Mapping>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Provider {
    id: String,
    pub kind: AuthMethod,
    pub issuer: String,
    pub audience: String,
    pub jwks_url: String,
    pub algorithms: Vec<Algorithm>,
    #[serde(default = "default_ttl")]
    pub jwks_ttl_seconds: u64,
    #[serde(default)]
    claim_roles: Vec<ClaimRole>,
}

fn default_ttl() -> u64 {
    300
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClaimRole {
    /// JSON Pointer, e.g. /realm_access/roles.
    claim: String,
    value: String,
    role: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mapping {
    provider: String,
    issuer: String,
    external_subject: String,
    account_id: String,
    /// Optional stable internal quota subject for users sharing an account.
    #[serde(default)]
    user_id: Option<String>,
    tenant_id: String,
    workspace_id: String,
    #[serde(default)]
    roles: Vec<String>,
    #[serde(default = "enabled")]
    enabled: bool,
}

fn enabled() -> bool {
    true
}

pub(super) struct Issuer {
    pub provider: Provider,
    pub cache: KeyCache,
    mappings: HashMap<String, Mapping>,
}

pub(super) struct Policy {
    issuers: HashMap<String, Issuer>,
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && value == value.trim()
        && !value.chars().any(char::is_control)
}

// External users are always isolated accounts. Neither an issuer nor a
// misconfigured mapping may provide host privileges or a wildcard scope.
fn account_role(role: &str) -> bool {
    !role.is_empty()
        && role.len() <= 64
        && role
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b))
        && !role
            .split(['-', '_'])
            .any(|part| matches!(part, "owner" | "admin"))
}

fn trusted_endpoint(raw: &str) -> bool {
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    let local = url.host_str().is_some_and(|host| {
        host.trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    });
    identifier(raw)
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https" || (local && url.scheme() == "http"))
}

impl Provider {
    fn valid(&self) -> bool {
        matches!(self.kind, AuthMethod::OidcJwt | AuthMethod::ExternalGateway)
            && identifier(&self.id)
            && identifier(&self.issuer)
            && identifier(&self.audience)
            && trusted_endpoint(&self.jwks_url)
            && (1..=3600).contains(&self.jwks_ttl_seconds)
            && !self.algorithms.is_empty()
            && self
                .algorithms
                .iter()
                .all(|alg| matches!(alg, Algorithm::RS256 | Algorithm::ES256))
            && self.claim_roles.iter().all(|rule| {
                rule.claim.starts_with('/')
                    && identifier(&rule.claim)
                    && identifier(&rule.value)
                    && account_role(&rule.role)
            })
    }
}

impl Policy {
    pub fn parse(raw: &[u8]) -> Result<Self, &'static str> {
        let file: PolicyFile = serde_json::from_slice(raw).map_err(|_| "invalid identity JSON")?;
        let mut issuers = HashMap::new();
        let mut ids = HashSet::new();
        for provider in file.providers {
            if !provider.valid() {
                return Err("invalid identity provider or claim rule");
            }
            // The untrusted issuer hint must select exactly one trust anchor.
            if !ids.insert(provider.id.clone()) || issuers.contains_key(&provider.issuer) {
                return Err("duplicate provider id or issuer");
            }
            issuers.insert(
                provider.issuer.clone(),
                Issuer {
                    provider,
                    cache: KeyCache::default(),
                    mappings: HashMap::new(),
                },
            );
        }
        if issuers.is_empty() {
            return Err("no identity providers");
        }
        for mapping in file.mappings {
            let issuer = issuers
                .get_mut(&mapping.issuer)
                .filter(|i| i.provider.id == mapping.provider)
                .ok_or("unknown mapping provider or issuer")?;
            if !identifier(&mapping.external_subject)
                || accounts::validate_account_id(&mapping.account_id).is_err()
                || mapping
                    .user_id
                    .as_ref()
                    .is_some_and(|id| !identifier(id) || id.len() > 128)
                || !identifier(&mapping.tenant_id)
                || !identifier(&mapping.workspace_id)
                || !mapping.roles.iter().all(|r| account_role(r))
            {
                return Err("invalid identity mapping");
            }
            if issuer
                .mappings
                .insert(mapping.external_subject.clone(), mapping)
                .is_some()
            {
                return Err("duplicate identity mapping");
            }
        }
        Ok(Self { issuers })
    }

    pub fn issuer(&self, hint: &str) -> Option<&Issuer> {
        self.issuers.get(hint)
    }
}

impl Issuer {
    pub fn principal(&self, subject: &str, claims: &Value) -> Option<Principal> {
        let grant = self.mappings.get(subject).filter(|m| m.enabled)?;
        let mut roles = vec!["account-user".to_owned()];
        let matched = self.provider.claim_roles.iter().filter_map(|rule| {
            let claim = claims.pointer(&rule.claim)?;
            let matches = claim == &rule.value
                || claim
                    .as_array()
                    .is_some_and(|values| values.iter().any(|v| v == &rule.value));
            matches.then_some(&rule.role)
        });
        for role in grant.roles.iter().chain(matched) {
            if !roles.contains(role) {
                roles.push(role.clone());
            }
        }
        Some(Principal {
            subject_id: match &grant.user_id {
                Some(user) => format!("account:{}:user:{user}", grant.account_id),
                None => format!("account:{}", grant.account_id),
            },
            tenant_id: grant.tenant_id.clone(),
            workspace_id: grant.workspace_id.clone(),
            roles,
            scopes: vec!["account:read".into(), "account:write".into()],
            auth_method: self.provider.kind.clone(),
        })
    }
}
