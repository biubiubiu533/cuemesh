//! Derive discovery and #218 capability reports from the same grants, bindings
//! and (when requested) live provider checks as the executable tools.
use super::bindings;
use super::profiles::{Profile, Provider};
use super::providers::Read;
use super::tools::{DISCONNECT, DISCOVER, GET, LIST, NAMES, PREVIEW, SAVE, VERIFY};
use super::{digest, guard, Failure, Result, Scope};
use futures_util::{stream, StreamExt};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use tokio::time::{timeout_at, Duration, Instant};

async fn choice(
    scope: &Scope,
    profile: Profile,
    refresh: bool,
    deadline: Instant,
) -> Result<Value> {
    let target = &profile.target;
    let (_, active) = bindings::current(scope, &target.workspace()).await?;
    let binding = active.filter(|b| b.target == *target);
    let mut actions = vec![];
    let mut view = match profile.credential(scope) {
        Err(error) => error.report(),
        Ok(_) => {
            actions.push(PREVIEW);
            if let Some(binding) = &binding {
                if refresh {
                    let probe = bindings::read(scope, binding.handle(), Read::Probe);
                    match timeout_at(deadline, probe)
                        .await
                        .unwrap_or(Err(Failure::RefreshTimeout))
                    {
                        Ok(receipt) => {
                            actions.extend([SAVE, target.provider.read_action()]);
                            receipt
                        }
                        Err(error) => error.report(),
                    }
                } else {
                    actions.push(SAVE);
                    json!({"state":"verification_required", "verified":false})
                }
            } else {
                actions.push(SAVE);
                json!({"state":"not_connected", "verified":false})
            }
        }
    };
    if let Some(binding) = binding {
        actions.extend([VERIFY, DISCONNECT]);
        view["handle"] = json!(binding.handle());
    }
    let access = target.provider.access(scope, &profile)?;
    actions.retain(|name| {
        scope.require_tool(name).is_ok()
            && access
                .require(if matches!(*name, SAVE | DISCONNECT) {
                    crate::Operation::Change
                } else {
                    crate::Operation::Read
                })
                .is_ok()
    });
    access.annotate(&mut view);
    view["target"] = json!(target);
    view["supported_actions"] = json!(actions);
    Ok(view)
}

pub(super) async fn discover(scope: &Scope, refresh: bool) -> Result<Value> {
    let profiles = Profile::grants(scope)?;
    let initial = digest(json!(profiles));
    // Bound a whole refresh even if every provisioned service is offline.
    let deadline = Instant::now() + Duration::from_secs(15);
    let checks = stream::iter(profiles)
        .map(|profile| choice(scope, profile, refresh, deadline))
        .buffered(4)
        .collect::<Vec<_>>()
        .await;
    guard(scope).await?;
    // A fast probe may finish while another service is still responding.
    // Do not return the old choices after an operator removes a grant.
    if initial != digest(json!(Profile::grants(scope)?)) {
        return Err(Failure::Conflict);
    }
    let mut providers = Vec::new();
    let mut supported = BTreeSet::from([DISCOVER.to_owned()]);
    let mut verified = false;
    let mut bound = false;
    let mut pending = false;
    let choices: Vec<Value> = checks.into_iter().collect::<Result<_>>()?;
    for provider in Provider::ALL {
        let entries: Vec<_> = choices
            .iter()
            .filter(|v| v["target"]["provider"] == json!(provider))
            .collect();
        for entry in &entries {
            verified |= entry["verified"] == true;
            bound |= entry.get("handle").is_some();
            pending |= entry["state"] == "verification_required";
            if let Some(actions) = entry["supported_actions"].as_array() {
                supported.extend(actions.iter().filter_map(Value::as_str).map(str::to_owned));
            }
        }
        let state = match entries.first() {
            None => json!(Failure::AdapterAbsent),
            Some(first) if entries.iter().all(|entry| entry["state"] == first["state"]) => {
                first["state"].clone()
            }
            _ => json!("mixed"),
        };
        providers.push(json!({
            "provider": provider, "display_name": provider.name(), "state": state,
            "adapter_present": !entries.is_empty(), "choices": entries,
        }));
    }
    let state = if verified {
        "available"
    } else if pending {
        "verification_required"
    } else if bound {
        "unavailable"
    } else {
        "setup_required"
    };
    Ok(json!({
        "state": state,
        "scope": "account_agent_workspace",
        "freshness": if pending { "unverified" } else { "fresh" },
        "read": verified,
        "write": supported.contains(SAVE) || supported.contains(DISCONNECT),
        "provider_write": false,
        "supported_actions": supported,
        "providers": providers,
    }))
}

pub(in crate::automation_mcp) async fn capabilities(
    scope: &Scope,
    allowed: bool,
    refresh: bool,
    unavailable: &mut Vec<Value>,
) -> Value {
    let (state, reason) = if allowed {
        match discover(scope, refresh).await {
            Ok(domain) => {
                // tools/list describes callable entry points for the whole
                // turn. Report the current prerequisites alongside those
                // names, as for workspace and command receipt tools.
                for name in NAMES {
                    if domain["supported_actions"]
                        .as_array()
                        .is_some_and(|actions| actions.iter().any(|action| action == name))
                    {
                        continue;
                    }
                    let reason = match name {
                        LIST => {
                            "Refresh or verify a GitHub or ShotGrid project before listing items."
                        }
                        GET => "Refresh or verify a Multica project before reading a known issue.",
                        VERIFY | DISCONNECT => "No saved binding is available.",
                        _ => "A provisioned target and valid authorization are required.",
                    };
                    unavailable.push(json!({"name":name, "domain":"collaboration", "state":"unavailable", "reason":reason}));
                }
                return domain;
            }
            Err(error) => (json!(error), error.report()["reason"].clone()),
        }
    } else {
        (
            json!("filtered"),
            Failure::Forbidden.report()["reason"].clone(),
        )
    };
    for name in NAMES {
        unavailable
            .push(json!({"name":name, "domain":"collaboration", "state":state, "reason":reason}));
    }
    json!({
        "state":state, "reason":reason, "scope":"account_agent_workspace",
        "freshness":"unavailable", "read":false, "write":false, "provider_write":false,
        "supported_actions":[], "providers":[],
    })
}
