//! Host-agnostic action catalog at the extension boundary.
//! A catalog declares a request for access, not a grant. The server owns
//! authentication, grants, connection binding and dispatch.

use crate::deployment::Operation;
use cuemesh_manifest::profile::validate_plugin_id;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use thiserror::Error;

pub const SURFACE_CONTRACT_V1: &str = "cuemesh.surface-actions.v1";
pub const MAX_SURFACE_ACTIONS: usize = 64;
pub const MAX_SURFACE_ACTION_ID_BYTES: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestedAccess {
    Read,
    Change,
}

impl RequestedAccess {
    /// The requested operation still passes through the normal server grant.
    pub fn operation(self) -> Operation {
        match self {
            Self::Read => Operation::Read,
            Self::Change => Operation::Change,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActionDescriptor {
    pub id: String,
    pub requested_access: RequestedAccess,
    pub requires_local_approval: bool,
    pub available: bool,
    pub input_schema: Value,
    pub output_schema: Value,
}

/// Deserialize an advertised catalog once at the transport boundary. A
/// successfully parsed catalog is structurally valid, but not authorized.
#[derive(Clone, Debug, PartialEq)]
pub struct SurfaceCatalog {
    provider: String,
    revision: u64,
    actions: Vec<ActionDescriptor>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CatalogEnvelope {
    #[serde(rename = "contract")]
    _contract: String,
    provider: String,
    revision: u64,
    actions: Vec<ActionDescriptor>,
}

#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("invalid surface catalog: {0}")]
    Invalid(#[from] serde_json::Error),
    #[error("incompatible surface contract: {0}")]
    Incompatible(String),
    #[error("invalid provider identifier or catalog revision")]
    InvalidProvider,
    #[error("action catalog exceeds {MAX_SURFACE_ACTIONS} entries")]
    TooManyActions,
    #[error("invalid, duplicate, or foreign action identifier: {0}")]
    InvalidAction(String),
    #[error("action schema must be a JSON object: {0}")]
    InvalidSchema(String),
}

impl SurfaceCatalog {
    pub fn parse(value: Value) -> Result<Self, CatalogError> {
        if let Some(contract) = value.get("contract").and_then(Value::as_str) {
            if contract != SURFACE_CONTRACT_V1 {
                return Err(CatalogError::Incompatible(contract.into()));
            }
        }
        let envelope: CatalogEnvelope = serde_json::from_value(value)?;
        if validate_plugin_id(&envelope.provider).is_err() || envelope.revision == 0 {
            return Err(CatalogError::InvalidProvider);
        }
        if envelope.actions.len() > MAX_SURFACE_ACTIONS {
            return Err(CatalogError::TooManyActions);
        }
        let mut ids = BTreeSet::new();
        let namespace = format!("{}/", envelope.provider);
        for action in &envelope.actions {
            if action.id.len() > MAX_SURFACE_ACTION_ID_BYTES
                || !action.id.strip_prefix(&namespace).is_some_and(|suffix| {
                    !suffix.contains('/') && validate_plugin_id(suffix).is_ok()
                })
                || !ids.insert(action.id.as_str())
            {
                return Err(CatalogError::InvalidAction(action.id.clone()));
            }
            if !action.input_schema.is_object() || !action.output_schema.is_object() {
                return Err(CatalogError::InvalidSchema(action.id.clone()));
            }
        }
        Ok(Self {
            provider: envelope.provider,
            revision: envelope.revision,
            actions: envelope.actions,
        })
    }

    pub fn provider(&self) -> &str {
        &self.provider
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn actions(&self) -> &[ActionDescriptor] {
        &self.actions
    }

    pub fn action(&self, id: &str) -> Option<&ActionDescriptor> {
        self.actions
            .iter()
            .find(|action| action.id == id && action.available)
    }

    pub fn into_wire(self) -> Value {
        serde_json::json!({
            "contract": SURFACE_CONTRACT_V1,
            "provider": self.provider,
            "revision": self.revision,
            "actions": self.actions,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn catalog(provider: &str, action: &str) -> Value {
        json!({
            "contract": SURFACE_CONTRACT_V1,
            "provider": provider,
            "revision": 1,
            "actions": [{
                "id": format!("{provider}/{action}"),
                "requestedAccess": "change",
                "requiresLocalApproval": true,
                "available": true,
                "inputSchema": {"type":"object", "properties":{"enabled":{"type":"boolean"}}},
                "outputSchema": {"type":"object", "properties":{"confirmed":{"type":"boolean"}}}
            }]
        })
    }

    #[test]
    fn two_providers_can_describe_new_operations_without_product_enums() {
        let desktop = catalog("studio.desktop", "set_panel");
        let tool = catalog("studio.tools", "set_marker");
        for value in [desktop, tool] {
            let parsed = SurfaceCatalog::parse(value.clone()).unwrap();
            let id = value["actions"][0]["id"].as_str().unwrap();
            let operation = parsed.action(id).unwrap();
            assert!(operation.requested_access.operation() == Operation::Change);
            assert!(operation.requires_local_approval);
            assert_eq!(parsed.revision(), 1);
            assert_eq!(parsed.into_wire(), value);
        }
    }

    #[test]
    fn documented_example_is_a_valid_contract_fixture() {
        let doc = include_str!("../../../docs/extension-surface-contract.md");
        let wire = doc
            .split_once("```json\n")
            .unwrap()
            .1
            .split_once("\n```")
            .unwrap()
            .0;
        let wire: Value = serde_json::from_str(wire).unwrap();
        let parsed = SurfaceCatalog::parse(wire.clone()).unwrap();
        assert!(parsed.action("studio.tools/set_marker").is_some());
        assert_eq!(parsed.into_wire(), wire);
    }

    #[test]
    fn unavailable_is_discoverable_but_not_callable() {
        let mut value = catalog("studio.tools", "inspect");
        value["actions"][0]["requestedAccess"] = json!("read");
        value["actions"][0]["available"] = json!(false);
        let parsed = SurfaceCatalog::parse(value).unwrap();
        assert_eq!(parsed.actions().len(), 1);
        assert!(parsed.actions()[0].requested_access.operation() == Operation::Read);
        assert!(parsed.action("studio.tools/inspect").is_none());
    }

    #[test]
    fn refuses_old_and_unknown_contracts_and_injected_grants() {
        let mut old = catalog("studio.tools", "inspect");
        old["contract"] = json!("cuemesh.surface-actions.v0");
        old.as_object_mut().unwrap().remove("actions");
        assert!(matches!(
            SurfaceCatalog::parse(old),
            Err(CatalogError::Incompatible(_))
        ));
        let mut unknown = catalog("studio.tools", "inspect");
        unknown["contract"] = json!("cuemesh.surface-actions.v2");
        assert!(matches!(
            SurfaceCatalog::parse(unknown),
            Err(CatalogError::Incompatible(_))
        ));
        let mut forged = catalog("studio.tools", "inspect");
        forged["actions"][0]["permissionGranted"] = json!(true);
        assert!(matches!(
            SurfaceCatalog::parse(forged),
            Err(CatalogError::Invalid(_))
        ));
    }

    #[test]
    fn rejects_duplicate_foreign_schema_and_invalid_revision() {
        let mut value = catalog("studio.tools", "inspect");
        let action = value["actions"][0].clone();
        value["actions"].as_array_mut().unwrap().push(action);
        assert!(matches!(
            SurfaceCatalog::parse(value),
            Err(CatalogError::InvalidAction(_))
        ));
        let mut value = catalog("studio.tools", "inspect");
        value["actions"][0]["id"] = json!("some.other/inspect");
        assert!(matches!(
            SurfaceCatalog::parse(value),
            Err(CatalogError::InvalidAction(_))
        ));
        let mut value = catalog("studio.tools", "inspect");
        value["actions"][0]["inputSchema"] = json!("not a schema");
        assert!(matches!(
            SurfaceCatalog::parse(value),
            Err(CatalogError::InvalidSchema(_))
        ));
        let mut value = catalog("studio.tools", "inspect");
        value["revision"] = json!(0);
        assert!(matches!(
            SurfaceCatalog::parse(value),
            Err(CatalogError::InvalidProvider)
        ));
    }
}
