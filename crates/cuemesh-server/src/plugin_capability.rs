//! Honest effective-capability states for declared plugin MCP bindings.
//!
//! A binding that is merely visible in a management list, or enabled by a
//! preference, is **not** callable. Each state below is derived from a
//! distinct live surface so a caller never mistakes a declaration, a
//! projected runtime config, or an adapter "not implemented" response for an
//! observed successful provider call. This model deliberately has no transport
//! of its own; it classifies the HTTP/MCP surfaces CueMesh already exposes.

use crate::{mcp_apps::Server, AppState};
use cuemesh_manifest::{AgentManifest, Capability, McpBinding, McpCatalogEntry};
use serde::{Deserialize, Serialize};

/// Effective capability of a declared plugin binding as observed on one host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum EffectiveCapability {
    /// Declared and enabled, but this host cannot form a connection (no valid
    /// endpoint or an unresolved credential). Visible is not callable.
    Declared,
    /// The host or transport refuses MCP (unsupported capability, or the
    /// catalog entry is not Streamable HTTP). Never callable here.
    Unsupported,
    /// Enabled and connectable; a connection can be attempted, but no provider
    /// call has been observed from this host with the current endpoint yet.
    Authorized,
    /// A real `tools/call` reached the provider and was observed on this host.
    Callable,
    /// Effective preference is off; a fresh call cannot reach the provider.
    Disabled,
}

/// Inputs computed from the live manifest, store and MCP surfaces. Each flag
/// comes from a different surface; none is inferred from another.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CapabilityGates {
    /// Agent does not declare MCP unsupported and the catalog entry uses
    /// Streamable HTTP.
    pub transport_supported: bool,
    /// Effective preference: stored override, else binding default, else on.
    pub enabled: bool,
    /// Endpoint is valid and any required credential resolves for this host.
    pub connectable: bool,
    /// A real `tools/call` was observed reaching the provider from this host
    /// with the current endpoint and credentials.
    pub observed_callable: bool,
}

/// Classify a declared binding into its effective capability state.
///
/// Precedence matters for revocation: a disabled binding is reported as
/// `Disabled` even when a call was observed earlier, so a stale observation can
/// never be read as live access. Similarly an unsupported host is never
/// `Callable` regardless of any other flag.
pub(crate) fn effective_capability(gates: CapabilityGates) -> EffectiveCapability {
    if !gates.transport_supported {
        EffectiveCapability::Unsupported
    } else if !gates.enabled {
        EffectiveCapability::Disabled
    } else if !gates.connectable {
        EffectiveCapability::Declared
    } else if gates.observed_callable {
        EffectiveCapability::Callable
    } else {
        EffectiveCapability::Authorized
    }
}

/// These are the session-bound MCP Apps gates. A CLI's native discovery
/// and the legacy management adapter are separate capabilities.
pub(super) fn transport_supported(agent: &AgentManifest, entry: &McpCatalogEntry) -> bool {
    agent.capabilities.mcp != Capability::Unsupported
        && agent.capabilities.tools != Capability::Unsupported
        && entry.transport.as_deref() == Some("streamable-http")
}

/// Derive the effective-enabled gate from the real store override, falling
/// back to the manifest binding default (then on) exactly as the projection
/// paths do.
pub(crate) fn effective_enabled(
    overrides: &std::collections::BTreeMap<String, bool>,
    binding_enabled: Option<bool>,
    plugin_id: &str,
) -> bool {
    overrides
        .get(plugin_id)
        .copied()
        .or(binding_enabled)
        .unwrap_or(true)
}

/// Use a single preference snapshot for the management flag and the
/// capability. A failed preference lookup must not silently restore defaults.
pub(super) async fn effective_capability_for(
    state: &AppState,
    agent: &AgentManifest,
    binding: &McpBinding,
    entry: &McpCatalogEntry,
    overrides: &std::collections::BTreeMap<String, bool>,
    access: &crate::resource_access::Decision,
) -> (bool, EffectiveCapability) {
    let enabled = effective_enabled(overrides, binding.enabled, &entry.id)
        && access.access_mode != crate::resource_access::Mode::Disabled;
    let supported = transport_supported(agent, entry);
    let current = if enabled && supported {
        Server::configured(state, &agent.id, entry)
    } else {
        None
    };
    // An individual run can be narrower than a different app on this
    // account. A diagnostic for that run cannot revoke the other app.
    let observed_callable = if state.deployment.is_some() && !enabled {
        false
    } else {
        state
            .mcp_apps
            .observed(&agent.id, &entry.id, current.as_ref())
            .await
    };
    let state = effective_capability(CapabilityGates {
        transport_supported: supported,
        enabled,
        connectable: current.is_some(),
        observed_callable,
    });
    (enabled, state)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gates(t: bool, e: bool, c: bool, o: bool) -> CapabilityGates {
        CapabilityGates {
            transport_supported: t,
            enabled: e,
            connectable: c,
            observed_callable: o,
        }
    }

    #[test]
    fn classifies_each_effective_state() {
        assert_eq!(
            effective_capability(gates(false, true, true, true)),
            EffectiveCapability::Unsupported
        );
        assert_eq!(
            effective_capability(gates(true, false, true, true)),
            EffectiveCapability::Disabled
        );
        assert_eq!(
            effective_capability(gates(true, true, true, true)),
            EffectiveCapability::Callable
        );
        assert_eq!(
            effective_capability(gates(true, true, true, false)),
            EffectiveCapability::Authorized
        );
        assert_eq!(
            effective_capability(gates(true, true, false, false)),
            EffectiveCapability::Declared
        );
    }

    #[test]
    fn revocation_dominates_a_stale_observation() {
        // A previously callable binding that is now disabled must never read
        // as callable: revocation is absolute, observation is historical.
        assert_eq!(
            effective_capability(gates(true, false, true, true)),
            EffectiveCapability::Disabled
        );
    }

    #[test]
    fn unsupported_dominates_every_other_gate() {
        assert_eq!(
            effective_capability(gates(false, false, false, false)),
            EffectiveCapability::Unsupported
        );
    }

    #[test]
    fn visible_without_connectable_surface_is_only_declared() {
        // Enabled + supported transport but no usable endpoint/credential is a
        // declaration the host cannot act on, never an authorization or call.
        assert_eq!(
            effective_capability(gates(true, true, false, false)),
            EffectiveCapability::Declared
        );
        assert_eq!(
            effective_capability(gates(true, true, false, true)),
            EffectiveCapability::Declared
        );
    }
}

#[cfg(test)]
mod conformance;
