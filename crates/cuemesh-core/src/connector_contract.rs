//! Transport-neutral cloud connector/provider contract (`cuemesh.connector-provider.v1`).
//!
//! Cloud account authorizations are distinct from node-scoped executable/package
//! registrations (`app_registry_contract`). Provider-supplied metadata is never
//! authority: install/stage does not imply enable/grant, and raw credentials
//! never cross this wire envelope or enter receipts, errors, or model context.
//!
//! This module deliberately owns no scheduler, event bus, or token database.
//! Callers reuse `HarnessKernel` bindings, `DeploymentContract` admission, and
//! existing persistence/event-ingress layers.

use crate::deployment::{DeploymentContract, Operation};
use crate::harness::{HarnessError, HarnessKernel, ProviderBinding};
use cuemesh_manifest::profile::validate_plugin_id;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

pub const CONNECTOR_CONTRACT_V1: &str = "cuemesh.connector-provider.v1";
pub const MAX_CONNECTOR_CAPABILITIES: usize = 64;
pub const MAX_CONNECTOR_ID_BYTES: usize = 64;
pub const MAX_EVENT_TYPES_PER_CAPABILITY: usize = 16;
pub const MAX_EVENT_TYPE_BYTES: usize = 96;
pub const MAX_LABEL_BYTES: usize = 128;
pub const MAX_ERROR_MESSAGE_BYTES: usize = 256;

const FORBIDDEN_SECRET_KEYS: &[&str] = &[
    "token",
    "accesstoken",
    "access_token",
    "refreshtoken",
    "refresh_token",
    "clientsecret",
    "client_secret",
    "apikey",
    "api_key",
    "authorization",
    "password",
    "secret",
    "privatekey",
    "private_key",
];

const RAW_SECRET_PREFIXES: &[&str] = &[
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "sk-",
    "xoxb-",
    "xoxp-",
    "bearer ",
    "basic ",
    "eyj",
];

/// Requested access level for a connector capability.
/// This is a declaration only and still passes through normal server admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestedAccess {
    Read,
    Change,
}

impl RequestedAccess {
    pub fn operation(self) -> Operation {
        match self {
            Self::Read => Operation::Read,
            Self::Change => Operation::Change,
        }
    }
}

/// Provider lifecycle state. Install/stage is strictly separate from enable/grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderLifecycle {
    Uninstalled,
    Installed,
    Disabled,
    Enabled,
}

/// Explicit account consent state. Only `Granted` authorizes calls or events.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsentState {
    Pending,
    Granted,
    Revoked,
    Expired,
}

/// Machine-readable, sanitized error codes returned across the wire contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorErrorCode {
    ContractMismatch,
    InvalidEnvelope,
    SecretForbidden,
    ProviderUnavailable,
    ProviderDisabled,
    ConsentRequired,
    CredentialExpired,
    CredentialInvalid,
    AccountMismatch,
    BindingStale,
    ConnectionRevoked,
    CapabilityUnavailable,
    IdempotencyConflict,
    SignatureInvalid,
    RateLimited,
    UpstreamFailed,
}

/// Sanitized error payload safe for receipts, logs, and model context.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SanitizedError {
    pub code: ConnectorErrorCode,
    pub message: String,
    pub retryable: bool,
}

impl SanitizedError {
    pub fn new(code: ConnectorErrorCode, raw_message: &str, retryable: bool) -> Self {
        Self {
            code,
            message: sanitize_message(raw_message),
            retryable,
        }
    }
}

/// Strip raw secret patterns and bound error message length before returning across boundaries.
pub fn sanitize_message(raw: &str) -> String {
    let mut cleaned = raw.trim().replace(['\r', '\n'], " ");
    let lower = cleaned.to_ascii_lowercase();
    for prefix in RAW_SECRET_PREFIXES {
        if lower.contains(prefix) {
            return "[redacted: message contained credential-like material]".to_string();
        }
    }
    if cleaned.len() > MAX_ERROR_MESSAGE_BYTES {
        let mut end = MAX_ERROR_MESSAGE_BYTES;
        while !cleaned.is_char_boundary(end) {
            end -= 1;
        }
        cleaned.truncate(end);
    }
    cleaned
}

#[derive(Debug, Error)]
pub enum ConnectorContractError {
    #[error("invalid connector envelope: {0}")]
    Invalid(#[from] serde_json::Error),
    #[error("incompatible connector contract: {0}")]
    Incompatible(String),
    #[error("invalid provider identifier or catalog revision")]
    InvalidProvider,
    #[error("capability catalog exceeds {MAX_CONNECTOR_CAPABILITIES} entries")]
    TooManyCapabilities,
    #[error("invalid, duplicate, or foreign capability identifier: {0}")]
    InvalidCapability(String),
    #[error("capability schema must be a JSON object: {0}")]
    InvalidSchema(String),
    #[error("invalid event subscription type: {0}")]
    InvalidEventType(String),
    #[error("raw secret material or forbidden credential field rejected: {0}")]
    SecretRejected(String),
    #[error("invalid opaque credential reference")]
    InvalidCredentialRef,
    #[error("invalid account scope or binding identifier")]
    InvalidScope,
    #[error("provider is not enabled")]
    ProviderNotEnabled,
    #[error("explicit consent is required (current state: {0:?})")]
    ConsentRequired(ConsentState),
    #[error("connection has been revoked")]
    ConnectionRevoked,
    #[error("account scope mismatch")]
    AccountMismatch,
    #[error("capability not granted: {0}")]
    CapabilityNotGranted(String),
    #[error("idempotency key reused with a different request payload")]
    IdempotencyConflict,
    #[error("event signature verification failed")]
    SignatureInvalid,
    #[error("binding revision mismatch or stale harness binding")]
    StaleBinding,
    #[error(transparent)]
    Harness(#[from] HarnessError),
}

/// Opaque reference to a credential stored in the existing vault or env layer.
/// Never carries a raw token value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CredentialRef(String);

impl CredentialRef {
    pub fn parse(raw: impl Into<String>) -> Result<Self, ConnectorContractError> {
        let value = raw.into();
        let trimmed = value.trim();
        if trimmed.is_empty()
            || trimmed.len() > MAX_LABEL_BYTES
            || trimmed.chars().any(char::is_control)
            || looks_like_raw_secret(trimmed)
        {
            return Err(ConnectorContractError::InvalidCredentialRef);
        }
        let Some((scheme, rest)) = trimmed.split_once(':') else {
            return Err(ConnectorContractError::InvalidCredentialRef);
        };
        if !matches!(scheme, "vault" | "env" | "ref") || rest.trim().is_empty() {
            return Err(ConnectorContractError::InvalidCredentialRef);
        }
        if rest.chars().any(char::is_whitespace) {
            return Err(ConnectorContractError::InvalidCredentialRef);
        }
        Ok(Self(trimmed.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn looks_like_raw_secret(value: &str) -> bool {
    let lower = value.to_ascii_lowercase();
    RAW_SECRET_PREFIXES
        .iter()
        .any(|prefix| lower.contains(prefix))
}

fn valid_label(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= MAX_LABEL_BYTES
        && !value.chars().any(char::is_control)
}

fn valid_contract_version(value: &Value) -> Result<(), ConnectorContractError> {
    match value.get("contract").and_then(Value::as_str) {
        Some(CONNECTOR_CONTRACT_V1) => Ok(()),
        Some(other) => Err(ConnectorContractError::Incompatible(other.to_string())),
        None => Err(ConnectorContractError::Incompatible(
            "missing contract".into(),
        )),
    }
}

fn valid_event_type(value: &str) -> bool {
    !value.is_empty()
        && value == value.trim()
        && value.len() <= MAX_EVENT_TYPE_BYTES
        && !value.chars().any(char::is_control)
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-' | '/'))
}

fn reject_secret_keys(value: &Value, path: &str) -> Result<(), ConnectorContractError> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let normalized = key.to_ascii_lowercase();
                if FORBIDDEN_SECRET_KEYS.contains(&normalized.as_str()) {
                    let full = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    return Err(ConnectorContractError::SecretRejected(full));
                }
                let next_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                reject_secret_keys(child, &next_path)?;
            }
        }
        Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                reject_secret_keys(item, &format!("{path}[{idx}]"))?;
            }
        }
        Value::String(text) => {
            if looks_like_raw_secret(text) {
                return Err(ConnectorContractError::SecretRejected(format!(
                    "{path} contains credential-like prefix"
                )));
            }
        }
        _ => {}
    }
    Ok(())
}

/// Capability descriptor advertised by a connector provider.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CapabilityDescriptor {
    pub id: String,
    pub requested_access: RequestedAccess,
    pub requires_approval: bool,
    pub available: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub event_types: Vec<String>,
    pub input_schema: Value,
    pub output_schema: Value,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CatalogEnvelope {
    contract: String,
    provider: String,
    revision: u64,
    capabilities: Vec<CapabilityDescriptor>,
}

/// Structurally validated connector capability catalog.
/// Discovery does not imply authorization or account binding.
#[derive(Clone, Debug, PartialEq)]
pub struct ConnectorCatalog {
    provider: String,
    revision: u64,
    capabilities: Vec<CapabilityDescriptor>,
}

impl ConnectorCatalog {
    pub fn parse(value: Value) -> Result<Self, ConnectorContractError> {
        valid_contract_version(&value)?;
        reject_secret_keys(&value, "")?;
        let envelope: CatalogEnvelope = serde_json::from_value(value)?;
        if envelope.contract != CONNECTOR_CONTRACT_V1 {
            return Err(ConnectorContractError::Incompatible(envelope.contract));
        }
        if validate_plugin_id(&envelope.provider).is_err() || envelope.revision == 0 {
            return Err(ConnectorContractError::InvalidProvider);
        }
        if envelope.capabilities.len() > MAX_CONNECTOR_CAPABILITIES {
            return Err(ConnectorContractError::TooManyCapabilities);
        }
        let mut ids = BTreeSet::new();
        let namespace = format!("{}/", envelope.provider);
        for cap in &envelope.capabilities {
            if cap.id.len() > MAX_CONNECTOR_ID_BYTES
                || !cap.id.strip_prefix(&namespace).is_some_and(|suffix| {
                    !suffix.contains('/') && validate_plugin_id(suffix).is_ok()
                })
                || !ids.insert(cap.id.as_str())
            {
                return Err(ConnectorContractError::InvalidCapability(cap.id.clone()));
            }
            if !cap.input_schema.is_object() || !cap.output_schema.is_object() {
                return Err(ConnectorContractError::InvalidSchema(cap.id.clone()));
            }
            if cap.event_types.len() > MAX_EVENT_TYPES_PER_CAPABILITY {
                return Err(ConnectorContractError::InvalidEventType(cap.id.clone()));
            }
            let mut event_set = BTreeSet::new();
            for event_type in &cap.event_types {
                if !valid_event_type(event_type) || !event_set.insert(event_type.as_str()) {
                    return Err(ConnectorContractError::InvalidEventType(event_type.clone()));
                }
            }
        }
        Ok(Self {
            provider: envelope.provider,
            revision: envelope.revision,
            capabilities: envelope.capabilities,
        })
    }

    pub fn provider(&self) -> &str {
        &self.provider
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn capabilities(&self) -> &[CapabilityDescriptor] {
        &self.capabilities
    }

    pub fn capability(&self, id: &str) -> Option<&CapabilityDescriptor> {
        self.capabilities
            .iter()
            .find(|cap| cap.id == id && cap.available)
    }

    pub fn into_wire(self) -> Value {
        json!({
            "contract": CONNECTOR_CONTRACT_V1,
            "provider": self.provider,
            "revision": self.revision,
            "capabilities": self.capabilities,
        })
    }
}

/// Exact authenticated scope for a cloud account connection.
/// Never deserialized from caller requests or matched on workstation aliases.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AccountScope {
    pub tenant_id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub connection_id: String,
}

impl AccountScope {
    pub fn new(
        tenant_id: impl Into<String>,
        account_id: impl Into<String>,
        workspace_id: impl Into<String>,
        connection_id: impl Into<String>,
    ) -> Result<Self, ConnectorContractError> {
        let scope = Self {
            tenant_id: tenant_id.into(),
            account_id: account_id.into(),
            workspace_id: workspace_id.into(),
            connection_id: connection_id.into(),
        };
        if !valid_label(&scope.tenant_id)
            || !valid_label(&scope.account_id)
            || !valid_label(&scope.workspace_id)
            || !valid_label(&scope.connection_id)
        {
            return Err(ConnectorContractError::InvalidScope);
        }
        Ok(scope)
    }
}

/// Scoped cloud account binding coupled to a `HarnessKernel` `ProviderBinding`.
/// Holds only an opaque `CredentialRef`, never raw OAuth/API tokens.
#[derive(Clone, Debug)]
pub struct AccountBinding {
    scope: AccountScope,
    provider_binding: ProviderBinding,
    lifecycle: ProviderLifecycle,
    consent: ConsentState,
    credential_ref: CredentialRef,
    granted_capabilities: BTreeSet<String>,
    binding_revision: u64,
}

impl AccountBinding {
    pub fn stage(
        scope: AccountScope,
        provider_binding: ProviderBinding,
        credential_ref: CredentialRef,
    ) -> Self {
        Self {
            scope,
            provider_binding,
            lifecycle: ProviderLifecycle::Installed,
            consent: ConsentState::Pending,
            credential_ref,
            granted_capabilities: BTreeSet::new(),
            binding_revision: 1,
        }
    }

    pub fn scope(&self) -> &AccountScope {
        &self.scope
    }

    pub fn provider_binding(&self) -> &ProviderBinding {
        &self.provider_binding
    }

    pub fn lifecycle(&self) -> ProviderLifecycle {
        self.lifecycle
    }

    pub fn consent(&self) -> ConsentState {
        self.consent
    }

    pub fn credential_ref(&self) -> &CredentialRef {
        &self.credential_ref
    }

    pub fn binding_revision(&self) -> u64 {
        self.binding_revision
    }

    pub fn enable(&mut self) -> Result<(), ConnectorContractError> {
        if self.lifecycle == ProviderLifecycle::Uninstalled {
            return Err(ConnectorContractError::ProviderNotEnabled);
        }
        if self.consent == ConsentState::Revoked {
            return Err(ConnectorContractError::ConnectionRevoked);
        }
        self.lifecycle = ProviderLifecycle::Enabled;
        self.binding_revision += 1;
        Ok(())
    }

    pub fn disable(&mut self) {
        self.lifecycle = ProviderLifecycle::Disabled;
        self.binding_revision += 1;
    }

    pub fn uninstall(&mut self) {
        self.lifecycle = ProviderLifecycle::Uninstalled;
        self.consent = ConsentState::Revoked;
        self.granted_capabilities.clear();
        self.binding_revision += 1;
    }

    pub fn grant(
        &mut self,
        capabilities: impl IntoIterator<Item = String>,
    ) -> Result<(), ConnectorContractError> {
        if self.lifecycle != ProviderLifecycle::Enabled {
            return Err(ConnectorContractError::ProviderNotEnabled);
        }
        if self.consent == ConsentState::Revoked {
            return Err(ConnectorContractError::ConnectionRevoked);
        }
        self.granted_capabilities = capabilities.into_iter().collect();
        self.consent = ConsentState::Granted;
        self.binding_revision += 1;
        Ok(())
    }

    pub fn mark_expired(&mut self) {
        if self.consent == ConsentState::Granted {
            self.consent = ConsentState::Expired;
            self.binding_revision += 1;
        }
    }

    pub fn refresh(
        &mut self,
        new_credential_ref: CredentialRef,
    ) -> Result<(), ConnectorContractError> {
        if self.consent == ConsentState::Revoked {
            return Err(ConnectorContractError::ConnectionRevoked);
        }
        if self.lifecycle != ProviderLifecycle::Enabled {
            return Err(ConnectorContractError::ProviderNotEnabled);
        }
        self.credential_ref = new_credential_ref;
        if self.consent == ConsentState::Expired {
            self.consent = ConsentState::Granted;
        }
        self.binding_revision += 1;
        Ok(())
    }

    pub fn revoke(&mut self) {
        self.consent = ConsentState::Revoked;
        self.granted_capabilities.clear();
        self.binding_revision += 1;
    }

    /// Admit an invocation or receipt against scope, lifecycle, consent,
    /// harness binding, capability grant, and deployment contract.
    pub fn admit_capability(
        &self,
        expected_scope: &AccountScope,
        harness: &HarnessKernel,
        deployment: &DeploymentContract,
        capability: &CapabilityDescriptor,
    ) -> Result<(), ConnectorContractError> {
        if &self.scope != expected_scope {
            return Err(ConnectorContractError::AccountMismatch);
        }
        if self.lifecycle != ProviderLifecycle::Enabled {
            return Err(ConnectorContractError::ProviderNotEnabled);
        }
        match self.consent {
            ConsentState::Revoked => return Err(ConnectorContractError::ConnectionRevoked),
            ConsentState::Granted => {}
            other => return Err(ConnectorContractError::ConsentRequired(other)),
        }
        harness.verify_provider_binding(&self.provider_binding)?;
        if !self.granted_capabilities.contains(&capability.id) {
            return Err(ConnectorContractError::CapabilityNotGranted(
                capability.id.clone(),
            ));
        }
        deployment
            .require_tool_provider(
                self.provider_binding.provider_id(),
                capability.requested_access.operation(),
            )
            .map_err(|_| ConnectorContractError::CapabilityNotGranted(capability.id.clone()))?;
        Ok(())
    }
}

/// Wire invocation request envelope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InvocationRequest {
    pub contract: String,
    pub provider: String,
    pub capability: String,
    pub catalog_revision: u64,
    pub connection_id: String,
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_ref: Option<String>,
    pub input: Value,
}

impl InvocationRequest {
    pub fn parse(value: Value) -> Result<Self, ConnectorContractError> {
        valid_contract_version(&value)?;
        reject_secret_keys(&value, "")?;
        let req: Self = serde_json::from_value(value)?;
        if validate_plugin_id(&req.provider).is_err() || req.catalog_revision == 0 {
            return Err(ConnectorContractError::InvalidProvider);
        }
        let namespace = format!("{}/", req.provider);
        if !req.capability.starts_with(&namespace) || req.capability.len() > MAX_CONNECTOR_ID_BYTES
        {
            return Err(ConnectorContractError::InvalidCapability(req.capability));
        }
        if !valid_label(&req.connection_id) || !valid_label(&req.idempotency_key) {
            return Err(ConnectorContractError::InvalidScope);
        }
        if let Some(cred_ref) = &req.credential_ref {
            CredentialRef::parse(cred_ref.clone())?;
        }
        if !req.input.is_object() {
            return Err(ConnectorContractError::InvalidSchema(req.capability));
        }
        Ok(req)
    }

    pub fn payload_fingerprint(&self) -> String {
        let canonical = json!({
            "provider": self.provider,
            "capability": self.capability,
            "catalogRevision": self.catalog_revision,
            "connectionId": self.connection_id,
            "input": self.input,
        });
        sha256_hex(canonical.to_string().as_bytes())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptStatus {
    Succeeded,
    Denied,
    Failed,
    Revoked,
}

/// Typed invocation receipt returned by a connector provider.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InvocationReceipt {
    pub contract: String,
    pub provider: String,
    pub capability: String,
    pub catalog_revision: u64,
    pub connection_id: String,
    pub idempotency_key: String,
    pub receipt_id: String,
    pub binding_revision: u64,
    pub status: ReceiptStatus,
    pub payload_fingerprint: String,
    pub replayed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<SanitizedError>,
}

impl InvocationReceipt {
    pub fn parse(value: Value) -> Result<Self, ConnectorContractError> {
        valid_contract_version(&value)?;
        reject_secret_keys(&value, "")?;
        let receipt: Self = serde_json::from_value(value)?;
        if !valid_label(&receipt.receipt_id)
            || !valid_label(&receipt.connection_id)
            || !valid_label(&receipt.idempotency_key)
        {
            return Err(ConnectorContractError::InvalidScope);
        }
        Ok(receipt)
    }

    /// Reject stale or in-flight receipts after a binding has been revoked or rotated.
    pub fn verify_binding_current(
        &self,
        binding: &AccountBinding,
    ) -> Result<(), ConnectorContractError> {
        if binding.consent() == ConsentState::Revoked {
            return Err(ConnectorContractError::ConnectionRevoked);
        }
        if binding.lifecycle() != ProviderLifecycle::Enabled {
            return Err(ConnectorContractError::ProviderNotEnabled);
        }
        if self.binding_revision != binding.binding_revision() {
            return Err(ConnectorContractError::StaleBinding);
        }
        if self.connection_id != binding.scope().connection_id {
            return Err(ConnectorContractError::AccountMismatch);
        }
        Ok(())
    }
}

/// Deterministic in-memory reference ledger for scoped idempotent receipts.
/// Production callers persist the same 5-tuple in `cuemesh-persist`.
#[derive(Default)]
pub struct ReceiptLedger {
    entries: BTreeMap<(String, String, String, String, String), InvocationReceipt>,
}

impl ReceiptLedger {
    fn key(
        scope: &AccountScope,
        req: &InvocationRequest,
    ) -> (String, String, String, String, String) {
        (
            scope.tenant_id.clone(),
            scope.account_id.clone(),
            scope.connection_id.clone(),
            req.capability.clone(),
            req.idempotency_key.clone(),
        )
    }

    pub fn lookup(
        &self,
        scope: &AccountScope,
        req: &InvocationRequest,
    ) -> Result<Option<InvocationReceipt>, ConnectorContractError> {
        let key = Self::key(scope, req);
        let Some(existing) = self.entries.get(&key) else {
            return Ok(None);
        };
        if existing.payload_fingerprint != req.payload_fingerprint() {
            return Err(ConnectorContractError::IdempotencyConflict);
        }
        let mut replay = existing.clone();
        replay.replayed = true;
        Ok(Some(replay))
    }

    pub fn record(
        &mut self,
        scope: &AccountScope,
        req: &InvocationRequest,
        receipt: InvocationReceipt,
    ) -> Result<InvocationReceipt, ConnectorContractError> {
        if let Some(existing) = self.lookup(scope, req)? {
            return Ok(existing);
        }
        let key = Self::key(scope, req);
        self.entries.insert(key, receipt.clone());
        Ok(receipt)
    }
}

/// Signed event ingress envelope delivered from a connector provider.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConnectorEventEnvelope {
    pub contract: String,
    pub provider: String,
    pub connection_id: String,
    pub event_id: String,
    pub event_type: String,
    pub timestamp: i64,
    pub signature: String,
    pub payload: Value,
}

impl ConnectorEventEnvelope {
    pub fn parse(value: Value) -> Result<Self, ConnectorContractError> {
        valid_contract_version(&value)?;
        reject_secret_keys(&value, "")?;
        let env: Self = serde_json::from_value(value)?;
        if validate_plugin_id(&env.provider).is_err() {
            return Err(ConnectorContractError::InvalidProvider);
        }
        if !valid_label(&env.connection_id) || !valid_label(&env.event_id) {
            return Err(ConnectorContractError::InvalidScope);
        }
        if !valid_event_type(&env.event_type) {
            return Err(ConnectorContractError::InvalidEventType(env.event_type));
        }
        if !env.payload.is_object() {
            return Err(ConnectorContractError::InvalidSchema(env.event_type));
        }
        Ok(env)
    }

    pub fn payload_digest(&self) -> String {
        sha256_hex(self.payload.to_string().as_bytes())
    }

    pub fn signing_message(&self) -> String {
        format!(
            "{}.{}.{}.{}.{}",
            self.provider,
            self.connection_id,
            self.event_id,
            self.timestamp,
            self.payload_digest()
        )
    }

    pub fn verify_signature(&self, secret: &[u8]) -> Result<(), ConnectorContractError> {
        let Some(hex_sig) = self.signature.strip_prefix("v1,") else {
            return Err(ConnectorContractError::SignatureInvalid);
        };
        let expected = hmac_sha256_hex(secret, self.signing_message().as_bytes());
        if !constant_time_eq(hex_sig.as_bytes(), expected.as_bytes()) {
            return Err(ConnectorContractError::SignatureInvalid);
        }
        Ok(())
    }
}

pub fn sign_event_payload(
    secret: &[u8],
    provider: &str,
    connection_id: &str,
    event_id: &str,
    timestamp: i64,
    payload: &Value,
) -> String {
    let digest = sha256_hex(payload.to_string().as_bytes());
    let msg = format!("{provider}.{connection_id}.{event_id}.{timestamp}.{digest}");
    format!("v1,{}", hmac_sha256_hex(secret, msg.as_bytes()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventAdmission {
    Accepted,
    Duplicate,
}

/// Deterministic hashed event-ID + payload-digest deduplication ledger.
/// Mirrors `cuemesh-persist::external_wakes` semantics without storing raw bodies.
#[derive(Default)]
pub struct EventDedupeLedger {
    seen: BTreeMap<(String, String, String), String>,
}

impl EventDedupeLedger {
    pub fn admit(
        &mut self,
        binding: &AccountBinding,
        event: &ConnectorEventEnvelope,
        signing_secret: &[u8],
    ) -> Result<EventAdmission, ConnectorContractError> {
        if binding.lifecycle() != ProviderLifecycle::Enabled {
            return Err(ConnectorContractError::ProviderNotEnabled);
        }
        if binding.consent() != ConsentState::Granted {
            return if binding.consent() == ConsentState::Revoked {
                Err(ConnectorContractError::ConnectionRevoked)
            } else {
                Err(ConnectorContractError::ConsentRequired(binding.consent()))
            };
        }
        if event.connection_id != binding.scope().connection_id {
            return Err(ConnectorContractError::AccountMismatch);
        }
        event.verify_signature(signing_secret)?;
        let hashed_id = sha256_hex(event.event_id.as_bytes());
        let digest = event.payload_digest();
        let key = (
            binding.scope().tenant_id.clone(),
            binding.scope().connection_id.clone(),
            hashed_id,
        );
        if let Some(existing_digest) = self.seen.get(&key) {
            return if existing_digest == &digest {
                Ok(EventAdmission::Duplicate)
            } else {
                Err(ConnectorContractError::IdempotencyConflict)
            };
        }
        self.seen.insert(key, digest);
        Ok(EventAdmission::Accepted)
    }
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// RFC 2104 HMAC-SHA256 implemented over the existing `sha2` crate.
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let digest = Sha256::digest(key);
        key_block[..digest.len()].copy_from_slice(&digest);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    hex::encode(outer.finalize())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deployment::{AccessibleResources, DeploymentMode, HostKind, PermissionBoundary};
    use cuemesh_manifest::profile::PluginEntry;
    use std::path::PathBuf;

    fn sample_catalog(provider: &str, cap: &str) -> Value {
        json!({
            "contract": CONNECTOR_CONTRACT_V1,
            "provider": provider,
            "revision": 1,
            "capabilities": [{
                "id": format!("{provider}/{cap}"),
                "requestedAccess": "read",
                "requiresApproval": false,
                "available": true,
                "eventTypes": ["item.created", "item.updated"],
                "inputSchema": {"type": "object", "properties": {"repo": {"type": "string"}}},
                "outputSchema": {"type": "object", "properties": {"items": {"type": "array"}}}
            }]
        })
    }

    fn setup_kernel(provider_id: &str) -> HarnessKernel {
        let kernel = HarnessKernel::default_local();
        kernel
            .mount_plugin(PluginEntry {
                id: provider_id.into(),
                name: format!("Connector {provider_id}"),
                disabled: false,
                order: 100,
                config: json!({"contract": CONNECTOR_CONTRACT_V1}),
            })
            .unwrap();
        kernel
    }

    fn deployment(provider_id: &str, mode: crate::deployment::AccessMode) -> DeploymentContract {
        let mut tool_providers = BTreeMap::new();
        tool_providers.insert(provider_id.to_string(), mode);
        DeploymentContract {
            deployment_mode: DeploymentMode::Local,
            host_kind: HostKind::DesktopOwned,
            execution_node: "node-1".into(),
            permission_boundary: PermissionBoundary {
                account_id: "acct-a".into(),
                scope: "ws-a".into(),
                access_level: crate::deployment::AccessMode::Allow,
                device: None,
            },
            accessible_resources: AccessibleResources {
                workspace_access: "read".into(),
                workspace_roots: vec![PathBuf::from(".")],
                dcc_instances: BTreeMap::new(),
                mcp_servers: BTreeMap::new(),
                tool_providers,
                runtimes: BTreeMap::new(),
            },
        }
    }

    #[test]
    fn parses_two_independent_providers_without_product_enums() {
        let alpha = ConnectorCatalog::parse(sample_catalog("acme.scm", "list_items")).unwrap();
        let beta = ConnectorCatalog::parse(sample_catalog("acme.mail", "list_messages")).unwrap();
        assert_eq!(alpha.provider(), "acme.scm");
        assert!(alpha.capability("acme.scm/list_items").is_some());
        assert!(beta.capability("acme.mail/list_messages").is_some());
    }

    #[test]
    fn rejects_version_mismatch_and_unknown_fields() {
        let mut old = sample_catalog("acme.scm", "list_items");
        old["contract"] = json!("cuemesh.connector-provider.v0");
        assert!(matches!(
            ConnectorCatalog::parse(old),
            Err(ConnectorContractError::Incompatible(_))
        ));

        let mut forged = sample_catalog("acme.scm", "list_items");
        forged["capabilities"][0]["permissionGranted"] = json!(true);
        assert!(matches!(
            ConnectorCatalog::parse(forged),
            Err(ConnectorContractError::Invalid(_))
        ));
    }

    #[test]
    fn rejects_raw_tokens_in_wire_envelopes_and_credential_refs() {
        let mut with_token = sample_catalog("acme.scm", "list_items");
        with_token["accessToken"] = json!("ghp_synthetic_raw_secret");
        assert!(matches!(
            ConnectorCatalog::parse(with_token),
            Err(ConnectorContractError::SecretRejected(_))
        ));

        assert!(CredentialRef::parse("vault:conn-a").is_ok());
        assert!(CredentialRef::parse("env:SYNTHETIC_CONN_REF").is_ok());
        assert!(CredentialRef::parse("ghp_synthetic_raw_secret").is_err());
        assert!(CredentialRef::parse("Bearer synthetic_jwt").is_err());
        assert!(CredentialRef::parse("unschemed-ref").is_err());
    }

    #[test]
    fn install_stage_disable_and_consent_are_separate_from_grant() {
        let kernel = setup_kernel("acme.scm");
        let pb = kernel.bind_provider("acme.scm").unwrap();
        let scope = AccountScope::new("tenant-a", "acct-a", "ws-a", "conn-1").unwrap();
        let catalog = ConnectorCatalog::parse(sample_catalog("acme.scm", "list_items")).unwrap();
        let cap = catalog.capability("acme.scm/list_items").unwrap();
        let dep = deployment("acme.scm", crate::deployment::AccessMode::ReadOnly);

        let mut binding =
            AccountBinding::stage(scope.clone(), pb, CredentialRef::parse("vault:c1").unwrap());
        // Installed != enabled != granted
        assert!(matches!(
            binding.admit_capability(&scope, &kernel, &dep, cap),
            Err(ConnectorContractError::ProviderNotEnabled)
        ));

        binding.enable().unwrap();
        assert!(matches!(
            binding.admit_capability(&scope, &kernel, &dep, cap),
            Err(ConnectorContractError::ConsentRequired(
                ConsentState::Pending
            ))
        ));

        binding.grant([cap.id.clone()]).unwrap();
        assert!(binding.admit_capability(&scope, &kernel, &dep, cap).is_ok());

        // Account isolation: different tenant/account must fail without fallback
        let other = AccountScope::new("tenant-b", "acct-b", "ws-b", "conn-1").unwrap();
        assert!(matches!(
            binding.admit_capability(&other, &kernel, &dep, cap),
            Err(ConnectorContractError::AccountMismatch)
        ));

        // Disabling revokes admission even when consent remains Granted
        binding.disable();
        assert!(matches!(
            binding.admit_capability(&scope, &kernel, &dep, cap),
            Err(ConnectorContractError::ProviderNotEnabled)
        ));
    }

    #[test]
    fn harness_reconfiguration_invalidates_stale_binding() {
        let kernel = setup_kernel("acme.scm");
        let pb = kernel.bind_provider("acme.scm").unwrap();
        let scope = AccountScope::new("tenant-a", "acct-a", "ws-a", "conn-1").unwrap();
        let catalog = ConnectorCatalog::parse(sample_catalog("acme.scm", "list_items")).unwrap();
        let cap = catalog.capability("acme.scm/list_items").unwrap();
        let dep = deployment("acme.scm", crate::deployment::AccessMode::ReadOnly);

        let mut binding =
            AccountBinding::stage(scope.clone(), pb, CredentialRef::parse("vault:c1").unwrap());
        binding.enable().unwrap();
        binding.grant([cap.id.clone()]).unwrap();
        assert!(binding.admit_capability(&scope, &kernel, &dep, cap).is_ok());

        // Toggle off and back on bumps revision -> stale binding rejected
        kernel.toggle_plugin("acme.scm", false).unwrap();
        kernel.toggle_plugin("acme.scm", true).unwrap();
        assert!(matches!(
            binding.admit_capability(&scope, &kernel, &dep, cap),
            Err(ConnectorContractError::Harness(
                HarnessError::StaleSeamBinding(_)
            ))
        ));
    }

    #[test]
    fn idempotent_receipt_replay_conflict_and_revoke_block() {
        let kernel = setup_kernel("acme.scm");
        let pb = kernel.bind_provider("acme.scm").unwrap();
        let scope = AccountScope::new("tenant-a", "acct-a", "ws-a", "conn-1").unwrap();
        let mut binding =
            AccountBinding::stage(scope.clone(), pb, CredentialRef::parse("vault:c1").unwrap());
        binding.enable().unwrap();
        binding.grant(["acme.scm/list_items".into()]).unwrap();

        let req = InvocationRequest::parse(json!({
            "contract": CONNECTOR_CONTRACT_V1,
            "provider": "acme.scm",
            "capability": "acme.scm/list_items",
            "catalogRevision": 1,
            "connectionId": "conn-1",
            "idempotencyKey": "idem-001",
            "credentialRef": "vault:c1",
            "input": {"repo": "org/sample"}
        }))
        .unwrap();

        let receipt = InvocationReceipt::parse(json!({
            "contract": CONNECTOR_CONTRACT_V1,
            "provider": "acme.scm",
            "capability": "acme.scm/list_items",
            "catalogRevision": 1,
            "connectionId": "conn-1",
            "idempotencyKey": "idem-001",
            "receiptId": "rcpt-001",
            "bindingRevision": binding.binding_revision(),
            "status": "succeeded",
            "payloadFingerprint": req.payload_fingerprint(),
            "replayed": false,
            "output": {"items": []}
        }))
        .unwrap();

        let mut ledger = ReceiptLedger::default();
        let first = ledger.record(&scope, &req, receipt.clone()).unwrap();
        assert!(!first.replayed);

        let replay = ledger.lookup(&scope, &req).unwrap().unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt_id, "rcpt-001");

        // Same key with modified input -> conflict
        let mut different = req.clone();
        different.input = json!({"repo": "org/other"});
        assert!(matches!(
            ledger.lookup(&scope, &different),
            Err(ConnectorContractError::IdempotencyConflict)
        ));

        // Revoke blocks in-flight/stale receipts
        binding.revoke();
        assert!(matches!(
            receipt.verify_binding_current(&binding),
            Err(ConnectorContractError::ConnectionRevoked)
        ));
    }

    #[test]
    fn signed_event_dedupe_conflict_and_revoke() {
        let kernel = setup_kernel("acme.scm");
        let pb = kernel.bind_provider("acme.scm").unwrap();
        let scope = AccountScope::new("tenant-a", "acct-a", "ws-a", "conn-1").unwrap();
        let mut binding =
            AccountBinding::stage(scope, pb, CredentialRef::parse("vault:c1").unwrap());
        binding.enable().unwrap();
        binding.grant(["acme.scm/list_items".into()]).unwrap();

        let secret = b"synthetic-webhook-signing-key";
        let payload = json!({"itemId": "item-42"});
        let sig = sign_event_payload(secret, "acme.scm", "conn-1", "evt-1", 1700000000, &payload);
        let event = ConnectorEventEnvelope::parse(json!({
            "contract": CONNECTOR_CONTRACT_V1,
            "provider": "acme.scm",
            "connectionId": "conn-1",
            "eventId": "evt-1",
            "eventType": "item.created",
            "timestamp": 1700000000,
            "signature": sig,
            "payload": payload
        }))
        .unwrap();

        let mut dedupe = EventDedupeLedger::default();
        assert_eq!(
            dedupe.admit(&binding, &event, secret).unwrap(),
            EventAdmission::Accepted
        );
        assert_eq!(
            dedupe.admit(&binding, &event, secret).unwrap(),
            EventAdmission::Duplicate
        );

        // Wrong secret fails closed
        assert!(matches!(
            dedupe.admit(&binding, &event, b"wrong-key"),
            Err(ConnectorContractError::SignatureInvalid)
        ));

        // Same event_id with tampered payload -> conflict
        let mut tampered = event.clone();
        tampered.payload = json!({"itemId": "item-99"});
        tampered.signature = sign_event_payload(
            secret,
            "acme.scm",
            "conn-1",
            "evt-1",
            1700000000,
            &tampered.payload,
        );
        assert!(matches!(
            dedupe.admit(&binding, &tampered, secret),
            Err(ConnectorContractError::IdempotencyConflict)
        ));

        // Revoke blocks subsequent event delivery
        binding.revoke();
        assert!(matches!(
            dedupe.admit(&binding, &event, secret),
            Err(ConnectorContractError::ConnectionRevoked)
        ));
    }

    #[test]
    fn sanitize_message_redacts_synthetic_tokens() {
        let err = SanitizedError::new(
            ConnectorErrorCode::CredentialExpired,
            "upstream rejected token ghp_synthetic_secret_value_12345",
            false,
        );
        assert!(!err.message.contains("ghp_"));
        assert!(err.message.contains("redacted"));
    }

    #[test]
    fn catalog_fixture_matches_contract() {
        let fixture = include_str!("../../../examples/connectors/catalog-fixture.json");
        let value: Value = serde_json::from_str(fixture).unwrap();
        let parsed = ConnectorCatalog::parse(value.clone()).unwrap();
        assert_eq!(parsed.into_wire(), value);
    }
}
