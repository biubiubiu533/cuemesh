//! Optional, provider-neutral bearer authentication. The only application
//! identity that leaves this module is a server-mapped Principal.
mod jwks;
mod policy;
mod routes;
mod token;

#[cfg(test)]
mod tests;

use crate::{accounts, AppState, ServerError};
use cuemesh_core::platform::{AuthContext, AuthError, AuthMethod, AuthProvider, Principal};
use cuemesh_core::AdapterError;
use http::{header, HeaderMap};
use policy::Policy;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

pub(super) use routes::{isolate_viewer_credentials, mapped_memory_request, scope_request};

const MAX_FILE_BYTES: u64 = 1024 * 1024;

pub(super) struct ExternalIdentity {
    path: PathBuf,
    client: reqwest::Client,
    snapshot: Mutex<(Vec<u8>, Arc<Policy>)>,
}

fn unavailable() -> AuthError {
    AuthError::Provider("external identity unavailable".into())
}

fn read_policy(path: &Path) -> Result<Vec<u8>, &'static str> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes))
        .map_err(|_| "cannot read identity file")?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err("identity file exceeds 1 MiB");
    }
    Ok(bytes)
}

impl AppState {
    /// Select an operator-owned identity file without changing the environment.
    pub fn with_identity_file(mut self, path: PathBuf) -> Result<Self, AdapterError> {
        self.identity = Some(ExternalIdentity::open(path)?);
        if self.quotas.is_none() {
            self.quotas = crate::quotas::Policy::load(true).map_err(AdapterError::Failed)?;
        }
        Ok(self)
    }
}

impl ExternalIdentity {
    pub(super) fn from_env() -> Result<Option<Arc<Self>>, AdapterError> {
        std::env::var_os("CUEMESH_IDENTITY_FILE")
            .map(|path| Self::open(path.into()))
            .transpose()
    }

    fn open(path: PathBuf) -> Result<Arc<Self>, AdapterError> {
        let invalid = |msg: &str| AdapterError::Failed(format!("CUEMESH_IDENTITY_FILE: {msg}"));
        let raw = read_policy(&path).map_err(invalid)?;
        let policy = Policy::parse(&raw).map_err(invalid)?;
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| invalid("cannot initialize JWKS client"))?;
        Ok(Arc::new(Self {
            path,
            client,
            snapshot: Mutex::new((raw, Arc::new(policy))),
        }))
    }

    async fn policy(&self) -> Result<Arc<Policy>, AuthError> {
        // Compare the complete bounded file, not just mtime or size. Never
        // authorize with the old mappings on a read/parse failure. Release the
        // lock before any network I/O or signature verification.
        let mut snapshot = self.snapshot.lock().await;
        let path = self.path.clone();
        let raw = tokio::task::spawn_blocking(move || read_policy(&path))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        if snapshot.0 != raw {
            let policy = Policy::parse(&raw).map_err(|_| unavailable())?;
            *snapshot = (raw, Arc::new(policy));
        }
        Ok(Arc::clone(&snapshot.1))
    }
}

/// The internal subject is stable across providers. A tenant id is not
/// necessarily an account id, and artifact-capability principals are not users.
pub(crate) fn account_id(principal: &Principal) -> Option<&str> {
    let id = principal.mapped_account_id()?;
    accounts::validate_account_id(id).ok()?;
    Some(id)
}

/// Map credentials to the physical account. Keep the external tenant and
/// workspace labels on the original Principal for authorization and audit.
/// Machine capabilities can select storage, never a mapped human identity.
pub(crate) fn storage_account(principal: &Principal) -> Option<&str> {
    if let Some(id) = account_id(principal) {
        return Some(id);
    }
    let id = principal.tenant_id.as_str();
    let subject = principal.subject_id.as_str();
    let valid = match principal.auth_method {
        AuthMethod::Loopback | AuthMethod::StaticToken
            if subject == cuemesh_core::platform::LOCAL_OWNER_SUBJECT =>
        {
            id == accounts::DEFAULT_ACCOUNT_ID && principal.has_role("owner")
        }
        AuthMethod::StaticToken if subject.starts_with("member:") => {
            accounts::validate_account_id(id).is_ok() && subject.len() > "member:".len()
        }
        AuthMethod::ExternalGateway if subject.starts_with("gateway:") => {
            principal.roles.iter().any(|role| role == "gateway")
        }
        AuthMethod::ExternalGateway if subject.strip_prefix("artifact-capability:") == Some(id) => {
            principal
                .roles
                .iter()
                .any(|role| role == "artifact-capability")
        }
        _ => false,
    };
    (valid && !id.is_empty()).then_some(id)
}

struct Verifier<'a> {
    identity: &'a ExternalIdentity,
    accounts: &'a accounts::AccountRegistry,
}

#[async_trait::async_trait]
impl AuthProvider for Verifier<'_> {
    fn provider_name(&self) -> &'static str {
        "external-identity"
    }

    async fn authenticate(&self, context: &AuthContext) -> Result<Principal, AuthError> {
        let token = context
            .bearer_token
            .as_deref()
            .ok_or(AuthError::Unauthorized)?;
        let policy = self.identity.policy().await?;
        let (principal, issued_at) = token::verify(&policy, &self.identity.client, token).await?;
        let id = account_id(&principal).ok_or(AuthError::Unauthorized)?;
        if !self.accounts.accepts_external(id, issued_at) {
            return Err(AuthError::Unauthorized);
        }
        Ok(principal)
    }
}

pub(crate) async fn authenticate(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ServerError> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
        .map(|(_, token)| token)
        .filter(|token| !token.is_empty() && token.len() <= 16 * 1024)
        .ok_or(ServerError::Unauthorized)?;
    let verifier = Verifier {
        identity: state.identity.as_deref().ok_or(ServerError::Unauthorized)?,
        accounts: &state.accounts,
    };
    verifier
        .authenticate(&AuthContext {
            bearer_token: Some(token.to_owned()),
            ..Default::default()
        })
        .await
        .map_err(|error| match error {
            AuthError::Provider(message) => ServerError::Unavailable(message),
            AuthError::Unauthorized => ServerError::Unauthorized,
            AuthError::Forbidden(_) => ServerError::Forbidden,
        })
}
