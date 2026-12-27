//! Adapter for the existing personal-memory HTTP shapes. Only explicit input
//! is eligible. No workspace files, history, summaries or local recall results
//! are inputs to this module.
use super::UpdateMemoryRequest;
use crate::{context_recall, memory_provider::ScopedMemory, AppState, ServerError};
use axum::{
    http::{header, HeaderMap},
    response::{IntoResponse, Response},
    Json,
};
use cuemesh_core::platform::Principal;
use serde::Deserialize;
use serde_json::{json, Value};

// Preserve the local default label without treating an omitted field as an
// explicit Desktop request. As before, an explicitly null label is invalid.
pub(super) fn provided_source<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(de).map(Some)
}

fn plain_input(value: &str, max_bytes: usize) -> Result<&str, ServerError> {
    let text = value.trim();
    if text.is_empty()
        || value.len() > max_bytes
        || value.chars().any(char::is_control)
        || value.contains(['\u{2028}', '\u{2029}'])
        || text.starts_with(['[', '{', '#', '>', '<'])
        || text.starts_with("- ")
        || text.starts_with("* ")
        || text.contains("](")
        || text.contains("```")
        || text.contains("://")
        || context_recall::bounded(text, max_bytes).0 != text
    {
        return Err(ServerError::InvalidRequest(
            "expected one plain-text memory input".into(),
        ));
    }
    Ok(text)
}

fn reply(body: Value) -> Response {
    ([(header::CACHE_CONTROL, "private, no-store")], Json(body)).into_response()
}

/// None means a local-only operation or an unselected binding. Once selected,
/// all errors propagate, including failed writes and denied egress.
pub(super) async fn update(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    agent: &str,
    req: &UpdateMemoryRequest,
) -> Result<Option<Response>, ServerError> {
    if req.source.as_deref() != Some("desktop")
        || !matches!(req.action.as_str(), "remember" | "forget")
    {
        return Ok(None);
    }
    let local_metadata = req.topic.is_some()
        || req.until.is_some()
        || req.source_event_id.is_some()
        || req.supersedes.is_some();
    // The topic editor also issues "remember" with the Desktop label.
    // Its generated Markdown index link belongs beside the local topic.
    let index_link = req.content.trim_start().starts_with('[') && req.content.contains("](");
    if req.action == "remember" && (local_metadata || index_link) {
        return Ok(None);
    }
    let Some(provider) = ScopedMemory::desktop_agent(state, principal, headers, agent, true)?
    else {
        return Ok(None);
    };
    if !req.extra.is_empty() || local_metadata {
        return Err(ServerError::InvalidRequest(
            "unexpected desktop memory fields".into(),
        ));
    }
    let source = if req.action == "remember" {
        let text = plain_input(&req.content, 4096)?;
        // The source label describes provenance, not a unique event.
        let event = format!("desktop:{}", uuid::Uuid::new_v4().simple());
        provider.retain(&event, text).await?
    } else {
        // The public client has a content field but no record-ID parameter.
        // Require the exact write receipt. The ledger checks ownership first.
        provider.forget(&req.content).await?;
        req.content.clone()
    };
    Ok(Some(reply(json!({
        "ok": true, "action": req.action, "source": source, "storage": "memory.v1"
    }))))
}

pub(in crate::personal) async fn recall(
    provider: &ScopedMemory<'_>,
    query: &str,
) -> Result<Response, ServerError> {
    let q = plain_input(query, 256)?;
    let hits: Vec<_> = provider
        .search(q, 5)
        .await?
        .into_iter()
        .map(|hit| hit.text)
        .collect();
    Ok(reply(json!({"query":query,"hits":hits})))
}

#[cfg(test)]
mod tests;
