//! A bounded, inactive staging slot per workspace allows a real storage
//! readback and scoped provider check without exposing an unverified binding.
//! Only the final revision-checked replacement publishes the new connection.
use super::profiles::{Access, Profile, Target, Workspace};
use super::providers::{self, Item, Read, Resolution};
use super::{digest, guard, Failure, Result, Scope};
use chrono::Utc;
use cuemesh_persist::PersistError;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Handle {
    pub workspace: Workspace,
    pub connection_id: Uuid,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub target: Target,
    profile_digest: String,
    resolution: Resolution,
    connection_id: Uuid,
    request_digest: String,
}

impl Binding {
    fn matches(&self, profile: &Profile, resolution: &Resolution) -> bool {
        self.target == profile.target
            && self.profile_digest == profile.fingerprint()
            && &self.resolution == resolution
    }

    pub(super) fn handle(&self) -> Handle {
        Handle {
            workspace: self.target.workspace(),
            connection_id: self.connection_id,
        }
    }

    fn profile(&self, scope: &Scope) -> Result<Profile> {
        let profile = Profile::resolve(scope, &self.target)?;
        if self.profile_digest != profile.fingerprint() {
            return Err(Failure::IdentityChanged);
        }
        Ok(profile)
    }

    fn receipt(&self, revision: i64, changed: bool) -> Value {
        json!({
            "state": "verified",
            "verified": true,
            "checked_at": crate::now(),
            "target": self.target,
            "resolution": self.resolution,
            "handle": self.handle(),
            "revision": revision,
            "changed": changed,
            "access": [self.target.provider.read_action()],
        })
    }

    async fn probe(&self, scope: &Scope, revision: i64, read: Read<'_>) -> Result<Vec<Item>> {
        let profile = self.profile(scope)?;
        let access = Access::new(scope, &profile, revision)?;
        let (_, items) = providers::inspect(access, Some((&self.resolution, read))).await?;
        Ok(items)
    }
}

async fn load(scope: &Scope, key: &str) -> Result<(i64, Option<Binding>)> {
    let (revision, value) = scope
        .state
        .store
        .settings(key)
        .await
        .map_err(|_| Failure::Storage)?;
    let binding = if value == json!({}) {
        None
    } else {
        Some(serde_json::from_value(value).map_err(|_| Failure::Storage)?)
    };
    Ok((revision, binding))
}

async fn replace(
    scope: &Scope,
    key: &str,
    revision: i64,
    binding: Option<&Binding>,
) -> Result<i64> {
    let value = binding.map_or_else(|| json!({}), |b| json!(b));
    scope
        .state
        .store
        .replace_settings(key, revision, value)
        .await
        .map(|(revision, _)| revision)
        .map_err(|e| match e {
            PersistError::StaleRevision => Failure::Conflict,
            _ => Failure::Storage,
        })
}

pub(super) async fn current(
    scope: &Scope,
    workspace: &Workspace,
) -> Result<(i64, Option<Binding>)> {
    let snapshot = load(scope, &workspace.settings_key(scope)).await?;
    if snapshot
        .1
        .as_ref()
        .is_some_and(|b| b.target.workspace() != *workspace)
    {
        return Err(Failure::Storage);
    }
    Ok(snapshot)
}

// The signed preview is a short-lived confirmation of the exact target,
// provider identity and previous revision. It conveys no authority on its own.
// A subsequent voice turn in the same session may confirm it.
fn preview_mac(
    scope: &Scope,
    profile: &Profile,
    resolution: &Resolution,
    revision: i64,
    until: i64,
) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(scope.state.capability_key.as_bytes())
        .expect("HMAC accepts any key length");
    mac.update(b"cuemesh-collaboration-preview-v1\0");
    mac.update(
        json!([
            scope.state.account_id,
            scope.agent,
            scope.session_id,
            profile.fingerprint(),
            resolution,
            revision,
            until
        ])
        .to_string()
        .as_bytes(),
    );
    mac
}

pub(super) async fn preview(scope: &Scope, target: Target) -> Result<Value> {
    let profile = Profile::resolve(scope, &target)?;
    let (revision, old) = current(scope, &target.workspace()).await?;
    let (resolution, _) = providers::inspect(Access::new(scope, &profile, revision)?, None).await?;
    let until = Utc::now().timestamp() + 600;
    let mac = preview_mac(scope, &profile, &resolution, revision, until);
    let proof = hex::encode(mac.finalize().into_bytes());
    let operation = match &old {
        None => "connect",
        Some(existing) if existing.matches(&profile, &resolution) => "reconnect",
        Some(_) => "replace",
    };
    let previous = old.map(|b| {
        // A removed grant may still have a stored binding. Identify the
        // replacement without disclosing a revoked project or credential alias.
        let target = b.profile(scope).ok().map(|p| p.target);
        json!({"handle":b.handle(), "target":target})
    });
    Ok(json!({
        "state": "preview", "verified": false, "changed": false,
        "target": target, "resolution": resolution, "access": [target.provider.read_action()],
        "operation": operation, "previous": previous,
        "preview_id": format!("{revision}.{until}.{proof}"), "expires_at_unix": until,
    }))
}

fn parse_preview(value: &str) -> Result<(i64, i64, Vec<u8>)> {
    let mut parts = value.split('.');
    let rev = parts
        .next()
        .and_then(|v| v.parse::<i64>().ok())
        .ok_or(Failure::StalePreview)?;
    let until = parts
        .next()
        .and_then(|v| v.parse::<i64>().ok())
        .ok_or(Failure::StalePreview)?;
    let proof = parts
        .next()
        .filter(|s| s.len() == 64)
        .and_then(|s| hex::decode(s).ok())
        .ok_or(Failure::StalePreview)?;
    if parts.next().is_some() || until <= Utc::now().timestamp() {
        return Err(Failure::StalePreview);
    }
    Ok((rev, until, proof))
}

async fn stage(
    scope: &Scope,
    key: &str,
    active_revision: i64,
    candidate: &Binding,
) -> Result<Binding> {
    let staging = format!("{key}:pending");
    let (revision, _) = load(scope, &staging).await?;
    let written = replace(scope, &staging, revision, Some(candidate)).await?;
    let checked = async {
        let (actual, saved) = load(scope, &staging).await?;
        let saved = saved.ok_or(Failure::Storage)?;
        if actual != written || &saved != candidate {
            return Err(Failure::Conflict);
        }
        saved.probe(scope, active_revision, Read::Probe).await?;
        Ok(saved)
    }
    .await;
    // Clear only our own staging revision. A cancelled request leaves at most
    // one inactive candidate, overwritten on the next attempt.
    let cleared = replace(scope, &staging, written, None).await;
    let verified = checked?;
    cleared?;
    Ok(verified)
}

pub(super) async fn save(scope: &Scope, target: Target, preview_id: String) -> Result<Value> {
    let (expected, until, proof) = parse_preview(&preview_id)?;
    let profile = Profile::resolve(scope, &target)?;
    target
        .provider
        .require(scope, &profile, crate::Operation::Change)?;
    let workspace = target.workspace();
    let key = workspace.settings_key(scope);
    // Serialize retries on this host. CAS below also fences competing hosts
    // and disconnects, which must not wait for a slow provider probe.
    let lock = scope.state.identity_lock(&key).await;
    let _guard = lock.lock().await;
    let (revision, old) = current(scope, &workspace).await?;
    let request_digest = digest(json!([scope.session_id, preview_id]));
    if expected != revision
        && !old
            .as_ref()
            .is_some_and(|b| b.request_digest == request_digest)
    {
        return Err(Failure::Conflict);
    }
    let (resolution, _) = providers::inspect(Access::new(scope, &profile, revision)?, None).await?;
    preview_mac(scope, &profile, &resolution, expected, until)
        .verify_slice(&proof)
        .map_err(|_| Failure::StalePreview)?;
    if let Some(existing) = &old {
        if existing.matches(&profile, &resolution) {
            return read(scope, existing.handle(), Read::Probe).await;
        }
    }
    let candidate = Binding {
        target,
        profile_digest: profile.fingerprint(),
        resolution,
        connection_id: Uuid::new_v4(),
        request_digest,
    };
    let saved = stage(scope, &key, revision, &candidate).await?;
    guard(scope).await?;
    saved
        .target
        .provider
        .require(scope, &profile, crate::Operation::Change)?;
    saved.profile(scope)?.credential(scope)?;
    if until <= Utc::now().timestamp() {
        return Err(Failure::StalePreview);
    }
    let written = replace(scope, &key, revision, Some(&saved)).await?;
    match current(scope, &workspace).await {
        Ok((actual, Some(active))) if actual == written && active == saved => {
            Ok(active.receipt(actual, true))
        }
        Ok((actual, _)) if actual != written => Err(Failure::Conflict),
        _ => {
            // A failed readback cannot overwrite a concurrent newer decision.
            replace(scope, &key, written, old.as_ref()).await?;
            Err(Failure::Storage)
        }
    }
}

pub(super) async fn read(scope: &Scope, handle: Handle, read: Read<'_>) -> Result<Value> {
    let (revision, binding) = current(scope, &handle.workspace).await?;
    let binding = binding
        .filter(|b| b.connection_id == handle.connection_id)
        .ok_or(Failure::NotConnected)?;
    let items = binding.probe(scope, revision, read).await?;
    let (version, active) = current(scope, &handle.workspace).await?;
    if version != revision || active.as_ref() != Some(&binding) {
        return Err(Failure::Conflict);
    }
    let mut receipt = binding.receipt(revision, false);
    if !matches!(read, Read::Probe) {
        receipt["items"] = json!(items);
        receipt["count"] = json!(items.len());
    }
    Ok(receipt)
}

pub(super) async fn disconnect(scope: &Scope, handle: Handle) -> Result<Value> {
    let (revision, binding) = current(scope, &handle.workspace).await?;
    if let Some(active) = &binding {
        if active.connection_id != handle.connection_id {
            return Err(Failure::Conflict);
        }
        guard(scope).await?;
        handle.workspace.provider.require(
            scope,
            &active.profile(scope)?,
            crate::Operation::Change,
        )?;
        let key = handle.workspace.settings_key(scope);
        let written = replace(scope, &key, revision, None).await?;
        if current(scope, &handle.workspace).await? != (written, None) {
            return Err(Failure::Conflict);
        }
    }
    Ok(json!({"state":"disconnected", "verified":false, "changed":binding.is_some()}))
}
