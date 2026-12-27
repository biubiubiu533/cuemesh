//! Client-agnostic bidirectional Surface Bridge between CueMesh and connected UI clients
//! (e.g. DCC Buddy Desktop, AuroraView DCC docks, Web UI, Mobile clients).
//!
//! - Clients mirror their live workspace state & curated hotspots/feed snapshot via
//!   `POST /api/v1/client/state` so any agent turn (chat, voice, or subagent) knows
//!   the exact runtime environment without brittle host scraping.
//! - Agents dispatch validated, allowlisted UI commands (`open_url`, `open_file`,
//!   `open_report`, `open_artifact`, `navigate_view`, `toggle_right_pane`,
//!   `toggle_sidebar`, `switch_workspace_mode`, `refresh_feed`) through
//!   `cuemesh_automation` MCP tools; CueMesh fans them out in real time over
//!   `GET /api/v1/client/actions/stream` (SSE with sequence replay).

use super::*;
use axum::extract::Query;
use axum::response::sse::{Event, KeepAlive, Sse};
use std::convert::Infallible;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_stream::Stream;

const MAX_TABS: usize = 20;
const MAX_DCCS: usize = 24;
const MAX_HOTSPOTS: usize = 60;
const MAX_SUBSCRIPTIONS: usize = 64;
const MAX_ACTION_HISTORY: usize = 128;
const MAX_REPORT_MARKDOWN_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceTabInfo {
    pub id: String,
    pub kind: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_path: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceDccInfo {
    pub id: String,
    pub dcc_app: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scene: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceHotspotItem {
    pub id: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic_tag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(default)]
    pub liked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read: Option<bool>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceSnapshot {
    pub client_id: String,
    pub app_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_view: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_agent_id: Option<String>,
    #[serde(default)]
    pub sidebar_collapsed: bool,
    #[serde(default)]
    pub right_pane_collapsed: bool,
    #[serde(default)]
    pub open_tabs: Vec<SurfaceTabInfo>,
    #[serde(default)]
    pub online_dccs: Vec<SurfaceDccInfo>,
    #[serde(default)]
    pub hotspots: Vec<SurfaceHotspotItem>,
    #[serde(default)]
    pub subscriptions: Vec<String>,
    #[serde(default)]
    pub supported_actions: Vec<String>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceActionEvent {
    pub seq: u64,
    pub id: String,
    pub action: String,
    pub params: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub created_at: String,
}

#[derive(Clone)]
pub struct SurfaceBridgeRegistry {
    snapshot: Arc<Mutex<Option<SurfaceSnapshot>>>,
    history: Arc<Mutex<(u64, Vec<SurfaceActionEvent>)>>,
    tx: broadcast::Sender<SurfaceActionEvent>,
    pub(crate) read_state_lock: Arc<Mutex<()>>,
}

impl Default for SurfaceBridgeRegistry {
    fn default() -> Self {
        let (tx, _) = broadcast::channel(128);
        Self {
            snapshot: Arc::new(Mutex::new(None)),
            history: Arc::new(Mutex::new((0, Vec::new()))),
            tx,
            read_state_lock: Arc::new(Mutex::new(())),
        }
    }
}

fn clamp_text(raw: &str, max_chars: usize) -> String {
    let cleaned = redact_secrets(raw.trim());
    cleaned.chars().take(max_chars).collect()
}

fn sanitize_optional(raw: Option<String>, max_chars: usize) -> Option<String> {
    raw.map(|s| clamp_text(&s, max_chars))
        .filter(|s| !s.is_empty())
}

fn sanitize_http_url(raw: &str) -> Result<String, ServerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 2048 || trimmed.chars().any(char::is_control) {
        return Err(ServerError::InvalidRequest(
            "url must be a valid http(s) URL up to 2048 bytes".into(),
        ));
    }
    let low = trimmed.to_ascii_lowercase();
    if !low.starts_with("http://") && !low.starts_with("https://") {
        return Err(ServerError::InvalidRequest(
            "url must start with http:// or https://".into(),
        ));
    }
    Ok(trimmed.to_owned())
}

impl SurfaceBridgeRegistry {
    pub async fn update_snapshot(&self, mut incoming: SurfaceSnapshot) -> SurfaceSnapshot {
        incoming.client_id = if incoming.client_id.trim().is_empty() {
            "desktop".into()
        } else {
            clamp_text(&incoming.client_id, 64)
        };
        incoming.app_name = if incoming.app_name.trim().is_empty() {
            "DCC Buddy Desktop".into()
        } else {
            clamp_text(&incoming.app_name, 96)
        };
        incoming.app_version = sanitize_optional(incoming.app_version, 32);
        incoming.workspace_mode = sanitize_optional(incoming.workspace_mode, 32);
        incoming.active_view = sanitize_optional(incoming.active_view, 32);
        incoming.active_session_id = sanitize_optional(incoming.active_session_id, 128);
        incoming.active_agent_id = sanitize_optional(incoming.active_agent_id, 128);
        incoming.open_tabs.truncate(MAX_TABS);
        for tab in &mut incoming.open_tabs {
            tab.id = clamp_text(&tab.id, 96);
            tab.kind = clamp_text(&tab.kind, 32);
            tab.title = clamp_text(&tab.title, 160);
            tab.url = sanitize_optional(tab.url.take(), 512);
            tab.file_path = sanitize_optional(tab.file_path.take(), 512);
        }
        incoming.online_dccs.truncate(MAX_DCCS);
        for dcc in &mut incoming.online_dccs {
            dcc.id = clamp_text(&dcc.id, 96);
            dcc.dcc_app = clamp_text(&dcc.dcc_app, 48);
            dcc.name = clamp_text(&dcc.name, 96);
            dcc.scene = sanitize_optional(dcc.scene.take(), 256);
        }
        incoming.hotspots.truncate(MAX_HOTSPOTS * 4);
        for item in &mut incoming.hotspots {
            item.id = clamp_text(&item.id, 128);
            item.title = clamp_text(&item.title, 240);
            item.summary = sanitize_optional(item.summary.take(), 480);
            item.topic_tag = sanitize_optional(item.topic_tag.take(), 64);
            item.source = sanitize_optional(item.source.take(), 64);
            item.link_url = item
                .link_url
                .take()
                .and_then(|u| sanitize_http_url(&u).ok());
            item.published_at = sanitize_optional(item.published_at.take(), 64);
        }
        sort_and_dedup_hotspots(&mut incoming.hotspots);
        incoming.hotspots.truncate(MAX_HOTSPOTS);
        let mut seen_subs = std::collections::HashSet::new();
        let mut clean_subs =
            Vec::with_capacity(incoming.subscriptions.len().min(MAX_SUBSCRIPTIONS));
        for sub in incoming.subscriptions.drain(..) {
            let trimmed = clamp_text(&sub, 64);
            if !trimmed.is_empty() && seen_subs.insert(trimmed.to_ascii_lowercase()) {
                clean_subs.push(trimmed);
                if clean_subs.len() >= MAX_SUBSCRIPTIONS {
                    break;
                }
            }
        }
        incoming.subscriptions = clean_subs;
        incoming.supported_actions.truncate(24);
        for act in &mut incoming.supported_actions {
            *act = clamp_text(act, 48);
        }
        incoming.updated_at = now();
        *self.snapshot.lock().await = Some(incoming.clone());
        incoming
    }

    pub async fn snapshot(&self) -> Option<SurfaceSnapshot> {
        self.snapshot.lock().await.clone()
    }

    pub async fn set_hotspot_liked(&self, id: &str, liked: bool) -> bool {
        let target = id.trim();
        if target.is_empty() {
            return false;
        }
        let mut guard = self.snapshot.lock().await;
        if let Some(snap) = guard.as_mut() {
            if let Some(item) = snap
                .hotspots
                .iter_mut()
                .find(|item| item.id.trim() == target)
            {
                item.liked = liked;
                snap.updated_at = now();
                return true;
            }
        }
        false
    }

    pub async fn set_hotspot_read_in_snapshot(&self, id: &str, read: bool) -> bool {
        let target = id.trim();
        if target.is_empty() {
            return false;
        }
        let mut guard = self.snapshot.lock().await;
        if let Some(snap) = guard.as_mut() {
            if let Some(item) = snap
                .hotspots
                .iter_mut()
                .find(|item| item.id.trim() == target)
            {
                item.read = Some(read);
                snap.updated_at = now();
                return true;
            }
        }
        false
    }

    pub async fn dispatch_with_state(
        &self,
        state: &AppState,
        action: &str,
        params: Value,
        agent_id: Option<String>,
        run_id: Option<String>,
        session_id: Option<String>,
    ) -> Result<(SurfaceActionEvent, usize), ServerError> {
        let validated_params = validate_surface_action(action, params)?;
        let mut guard = self.history.lock().await;
        if action == "set_hotspot_like" {
            if let (Some(id), Some(liked)) = (
                validated_params.get("id").and_then(Value::as_str),
                validated_params.get("liked").and_then(Value::as_bool),
            ) {
                let updated = self.set_hotspot_liked(id, liked).await;
                if !updated && id.starts_with("feed_") {
                    return Err(ServerError::InvalidRequest(format!(
                        "set_hotspot_like is not supported for native feed item '{id}'"
                    )));
                }
            }
        } else if action == "set_hotspot_read" {
            if let (Some(id), Some(read)) = (
                validated_params.get("id").and_then(Value::as_str),
                validated_params.get("read").and_then(Value::as_bool),
            ) {
                hotspot_read_state::set_read_state(state, id, read).await?;
                self.set_hotspot_read_in_snapshot(id, read).await;
            }
        }
        guard.0 += 1;
        let ev = SurfaceActionEvent {
            seq: guard.0,
            id: format!("act_{}", Uuid::new_v4().simple()),
            action: action.to_owned(),
            params: validated_params,
            agent_id,
            run_id,
            session_id,
            created_at: now(),
        };
        guard.1.push(ev.clone());
        if guard.1.len() > MAX_ACTION_HISTORY {
            let drain = guard.1.len() - MAX_ACTION_HISTORY;
            guard.1.drain(0..drain);
        }
        let delivered = self.tx.send(ev.clone()).unwrap_or(0);
        drop(guard);
        Ok((ev, delivered))
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }

    pub async fn dispatch(
        &self,
        action: &str,
        params: Value,
        agent_id: Option<String>,
        run_id: Option<String>,
        session_id: Option<String>,
    ) -> Result<(SurfaceActionEvent, usize), ServerError> {
        let validated_params = validate_surface_action(action, params)?;
        let mut guard = self.history.lock().await;
        if action == "set_hotspot_like" {
            if let (Some(id), Some(liked)) = (
                validated_params.get("id").and_then(Value::as_str),
                validated_params.get("liked").and_then(Value::as_bool),
            ) {
                let updated = self.set_hotspot_liked(id, liked).await;
                if !updated && id.starts_with("feed_") {
                    return Err(ServerError::InvalidRequest(format!(
                        "set_hotspot_like is not supported for native feed item '{id}'"
                    )));
                }
            }
        }
        guard.0 += 1;
        let ev = SurfaceActionEvent {
            seq: guard.0,
            id: format!("act_{}", Uuid::new_v4().simple()),
            action: action.to_owned(),
            params: validated_params,
            agent_id,
            run_id,
            session_id,
            created_at: now(),
        };
        guard.1.push(ev.clone());
        if guard.1.len() > MAX_ACTION_HISTORY {
            let drain = guard.1.len() - MAX_ACTION_HISTORY;
            guard.1.drain(0..drain);
        }
        let delivered = self.tx.send(ev.clone()).unwrap_or(0);
        drop(guard);
        Ok((ev, delivered))
    }
}

pub(crate) fn validate_surface_action(action: &str, params: Value) -> Result<Value, ServerError> {
    let obj = params.as_object().cloned().unwrap_or_default();
    match action {
        "open_url" => {
            let url = obj
                .get("url")
                .and_then(Value::as_str)
                .ok_or_else(|| ServerError::InvalidRequest("open_url requires `url`".into()))?;
            let clean_url = sanitize_http_url(url)?;
            let title = obj
                .get("title")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            Ok(json!({ "url": clean_url, "title": title }))
        }
        "open_file" => {
            let fp = obj
                .get("file_path")
                .or_else(|| obj.get("filePath"))
                .or_else(|| obj.get("path"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.len() <= 512 && !s.chars().any(char::is_control))
                .ok_or_else(|| {
                    ServerError::InvalidRequest("open_file requires a valid `file_path`".into())
                })?;
            let title = obj
                .get("title")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            Ok(json!({ "filePath": fp, "title": title }))
        }
        "open_report" => {
            let title = obj
                .get("title")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty())
                .unwrap_or_else(|| "Agent Report".into());
            let markdown = obj
                .get("markdown")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("open_report requires `markdown`".into())
                })?;
            if markdown.len() > MAX_REPORT_MARKDOWN_BYTES {
                return Err(ServerError::InvalidRequest(format!(
                    "open_report markdown must be at most {MAX_REPORT_MARKDOWN_BYTES} bytes"
                )));
            }
            Ok(json!({ "title": title, "markdown": markdown }))
        }
        "open_artifact" => {
            let artifact_id = obj
                .get("artifact_id")
                .or_else(|| obj.get("artifactId"))
                .and_then(Value::as_str)
                .map(|s| clamp_text(s, 128))
                .filter(|s| !s.is_empty());
            let title = obj
                .get("title")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            Ok(json!({ "artifactId": artifact_id, "title": title }))
        }
        "open_session_tab" => {
            let session_id = obj
                .get("session_id")
                .or_else(|| obj.get("sessionId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control))
                .ok_or_else(|| {
                    ServerError::InvalidRequest("open_session_tab requires `session_id`".into())
                })?;
            let label = obj
                .get("label")
                .or_else(|| obj.get("title"))
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            let agent_id = obj
                .get("agent_id")
                .or_else(|| obj.get("agentId"))
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            let model = obj
                .get("model")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 128))
                .filter(|t| !t.is_empty());
            let effort = obj
                .get("effort")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 32))
                .filter(|t| !t.is_empty());
            let role = obj
                .get("role")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 64))
                .filter(|t| !t.is_empty());
            let parent_session_id = obj
                .get("parent_session_id")
                .or_else(|| obj.get("parentSessionId"))
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 128))
                .filter(|t| !t.is_empty());
            let pane = obj
                .get("pane")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|p| matches!(*p, "right" | "main"))
                .unwrap_or("right");
            Ok(json!({
                "sessionId": session_id,
                "label": label,
                "agentId": agent_id,
                "model": model,
                "effort": effort,
                "role": role,
                "parentSessionId": parent_session_id,
                "pane": pane,
            }))
        }
        "navigate_view" => {
            let view = obj
                .get("view")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !matches!(
                view,
                "home"
                    | "feed"
                    | "memory"
                    | "automations"
                    | "files"
                    | "plugins"
                    | "runtimes"
                    | "trackers"
                    | "inbox"
                    | "settings"
            ) {
                return Err(ServerError::InvalidRequest(
                    "navigate_view requires `view` in: home, feed, memory, automations, files, plugins, runtimes, trackers, inbox, settings".into(),
                ));
            }
            Ok(json!({ "view": view }))
        }
        "toggle_right_pane" | "toggle_sidebar" => {
            let open = obj.get("open").and_then(Value::as_bool);
            Ok(json!({ "open": open }))
        }
        "switch_workspace_mode" => {
            let mode = obj
                .get("mode")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !matches!(mode, "muse" | "grok-bots" | "codex-dots") {
                return Err(ServerError::InvalidRequest(
                    "switch_workspace_mode requires `mode` in: muse, grok-bots, codex-dots".into(),
                ));
            }
            Ok(json!({ "mode": mode }))
        }
        "refresh_feed" => {
            let query = obj
                .get("query")
                .and_then(Value::as_str)
                .map(|q| clamp_text(q, 240))
                .filter(|q| !q.is_empty());
            Ok(json!({ "query": query }))
        }
        "set_hotspot_like" => {
            let id = validate_hotspot_id(&obj, "set_hotspot_like")?;
            let liked = obj.get("liked").and_then(Value::as_bool).ok_or_else(|| {
                ServerError::InvalidRequest(
                    "set_hotspot_like requires explicit boolean `liked`".into(),
                )
            })?;
            Ok(json!({ "id": id, "liked": liked }))
        }
        "set_hotspot_read" => {
            let id = validate_hotspot_id(&obj, "set_hotspot_read")?;
            let read = obj.get("read").and_then(Value::as_bool).ok_or_else(|| {
                ServerError::InvalidRequest(
                    "set_hotspot_read requires explicit boolean `read`".into(),
                )
            })?;
            Ok(json!({ "id": id, "read": read }))
        }
        "schedules_updated" => Ok(Value::Object(obj)),
        other => Err(ServerError::InvalidRequest(format!(
            "Unsupported desktop UI action '{other}'"
        ))),
    }
}

fn validate_hotspot_id(
    obj: &serde_json::Map<String, Value>,
    action: &str,
) -> Result<String, ServerError> {
    obj.get("id")
        .or_else(|| obj.get("item_id"))
        .or_else(|| obj.get("itemId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| {
            !s.is_empty()
                && s.chars().count() <= 128
                && !s.chars().any(char::is_control)
                && !contains_credential_assignment(s)
        })
        .map(str::to_owned)
        .ok_or_else(|| ServerError::InvalidRequest(format!("{action} requires a valid `id`")))
}

fn contains_credential_assignment(value: &str) -> bool {
    let lower = value.to_ascii_lowercase();
    ["token=", "api_key=", "apikey=", "secret=", "password="]
        .iter()
        .any(|needle| lower.contains(needle))
}

fn hotspot_dedup_key(item: &SurfaceHotspotItem) -> String {
    if let Some(url) = item
        .link_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return format!("url:{}", url.to_ascii_lowercase());
    }
    if !item.id.trim().is_empty() {
        return format!("id:{}", item.id.trim().to_ascii_lowercase());
    }
    format!(
        "title:{}|{}",
        item.source
            .as_deref()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase(),
        item.title.trim().to_ascii_lowercase()
    )
}

/// Deduplicate and deterministically sort desktop hotspots newest-first using
/// parsed UTC epoch milliseconds (supporting RFC 3339 offsets, fractional
/// seconds, RFC 2822 RSS `pubDate`, naive dates, and Unix timestamps).
/// Items with valid timestamps always precede undated items; equal keys keep
/// stable incoming order.
pub(crate) fn sort_and_dedup_hotspots(items: &mut Vec<SurfaceHotspotItem>) {
    let mut index_by_key: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    let mut deduped: Vec<SurfaceHotspotItem> = Vec::with_capacity(items.len());
    for item in items.drain(..) {
        let key = hotspot_dedup_key(&item);
        if let Some(&existing_idx) = index_by_key.get(&key) {
            let existing = &mut deduped[existing_idx];
            let existing_ts = existing
                .published_at
                .as_deref()
                .and_then(superagent::parse_timestamp_ms);
            let incoming_ts = item
                .published_at
                .as_deref()
                .and_then(superagent::parse_timestamp_ms);
            let liked = existing.liked || item.liked;
            if (incoming_ts.is_some(), incoming_ts) > (existing_ts.is_some(), existing_ts) {
                let read = item.read.or(existing.read);
                let mut newer = item;
                newer.liked = liked;
                newer.read = read;
                *existing = newer;
            } else {
                existing.liked = liked;
                if existing.read.is_none() {
                    existing.read = item.read;
                }
                if existing.summary.is_none() {
                    existing.summary = item.summary;
                }
                if existing.topic_tag.is_none() {
                    existing.topic_tag = item.topic_tag;
                }
            }
        } else {
            index_by_key.insert(key, deduped.len());
            deduped.push(item);
        }
    }
    deduped.sort_by(|a, b| {
        let ta = a
            .published_at
            .as_deref()
            .and_then(superagent::parse_timestamp_ms);
        let tb = b
            .published_at
            .as_deref()
            .and_then(superagent::parse_timestamp_ms);
        tb.is_some()
            .cmp(&ta.is_some())
            .then_with(|| tb.cmp(&ta))
            .then_with(|| {
                b.published_at
                    .as_deref()
                    .unwrap_or("")
                    .cmp(a.published_at.as_deref().unwrap_or(""))
            })
    });
    *items = deduped;
}

pub(crate) async fn query_hotspots_core(
    state: &AppState,
    query: Option<&str>,
    topic: Option<&str>,
    limit: usize,
    sort_mode: Option<&str>,
    unread_only: bool,
) -> Value {
    let cap = limit.clamp(1, MAX_HOTSPOTS);
    let q_low = query.unwrap_or("").trim().to_lowercase();
    let topic_low = topic.unwrap_or("").trim().to_lowercase();
    let sort = sort_mode.unwrap_or("latest");

    let snapshot = state.surface_bridge.snapshot().await;
    let read_states = hotspot_read_state::load_read_states(state);
    let mut ranked: Vec<(Option<i64>, bool, Option<bool>, String, Value)> = Vec::new();
    let mut seen_titles: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();
    let mut known_unread: usize = 0;
    let mut unknown_read_count: usize = 0;

    if let Some(snap) = snapshot.as_ref() {
        for item in &snap.hotspots {
            if !topic_low.is_empty() {
                let tag = item.topic_tag.as_deref().unwrap_or("").to_lowercase();
                if !tag.contains(&topic_low) {
                    continue;
                }
            }
            if !q_low.is_empty() {
                let hay = format!(
                    "{} {} {} {}",
                    item.title,
                    item.summary.as_deref().unwrap_or(""),
                    item.topic_tag.as_deref().unwrap_or(""),
                    item.source.as_deref().unwrap_or("")
                )
                .to_lowercase();
                if !hay.contains(&q_low) {
                    continue;
                }
            }
            let src_key = item
                .source
                .as_deref()
                .unwrap_or("desktop_feed")
                .trim()
                .to_ascii_lowercase();
            let title_key = item.title.trim().to_ascii_lowercase();
            seen_titles.insert((src_key, title_key));
            let effective_read = item
                .read
                .or_else(|| read_states.get(item.id.trim()).map(|e| e.read));
            match effective_read {
                Some(false) => known_unread += 1,
                Some(true) => {}
                None => unknown_read_count += 1,
            }
            if unread_only && effective_read != Some(false) {
                continue;
            }
            let ts_ms = item
                .published_at
                .as_deref()
                .and_then(superagent::parse_timestamp_ms);
            let raw_ts = item.published_at.clone().unwrap_or_default();
            ranked.push((
                ts_ms,
                item.liked,
                effective_read,
                raw_ts,
                json!({
                    "id": item.id,
                    "title": item.title,
                    "summary": item.summary,
                    "topicTag": item.topic_tag,
                    "source": item.source,
                    "linkUrl": item.link_url,
                    "publishedAt": item.published_at,
                    "publishedAtMs": ts_ms,
                    "liked": item.liked,
                    "read": effective_read,
                    "origin": "desktop_feed",
                }),
            ));
        }
    }

    // Supplement with CueMesh native feed entries (excluding internal
    // `cuemesh.run` completion noise and sorted deterministically by timestamp).
    let fetch_cap = cap.saturating_mul(3).clamp(cap, 100);
    if let Ok(feed_items) =
        superagent::list_sorted_feed(state, None, fetch_cap, false, "latest").await
    {
        for entry in feed_items {
            let inner = &entry.entry;
            if !topic_low.is_empty() {
                let tag_hay =
                    format!("{} {} {}", inner.kind, inner.source, inner.title).to_lowercase();
                if !tag_hay.contains(&topic_low) {
                    continue;
                }
            }
            if !q_low.is_empty()
                && !inner.title.to_lowercase().contains(&q_low)
                && !inner.body.to_lowercase().contains(&q_low)
                && !inner.kind.to_lowercase().contains(&q_low)
                && !inner.source.to_lowercase().contains(&q_low)
            {
                continue;
            }
            let src_key = inner.source.trim().to_ascii_lowercase();
            let title_key = inner.title.trim().to_ascii_lowercase();
            if !seen_titles.insert((src_key, title_key)) {
                continue;
            }
            let feed_id = format!("feed_{}", entry.seq);
            let effective_read = read_states.get(&feed_id).map(|e| e.read);
            match effective_read {
                Some(false) => known_unread += 1,
                Some(true) => {}
                None => unknown_read_count += 1,
            }
            if unread_only && effective_read != Some(false) {
                continue;
            }
            let ts_ms = if entry.observed_at_ms > 0 {
                Some(entry.observed_at_ms)
            } else {
                superagent::parse_timestamp_ms(&entry.created_at)
            };
            let highlighted = matches!(
                inner.style.as_deref(),
                Some("highlight" | "breaking" | "pinned" | "alert" | "featured")
            );
            ranked.push((
                ts_ms,
                highlighted,
                effective_read,
                entry.created_at.clone(),
                json!({
                    "id": feed_id,
                    "title": inner.title,
                    "summary": inner.body.chars().take(360).collect::<String>(),
                    "topicTag": inner.kind,
                    "source": inner.agent_id.as_deref().unwrap_or(&inner.source),
                    "linkUrl": Value::Null,
                    "publishedAt": entry.created_at,
                    "publishedAtMs": ts_ms,
                    "liked": highlighted,
                    "read": effective_read,
                    "origin": "cuemesh_feed",
                }),
            ));
        }
    }

    match sort {
        "liked_first" | "highlight_first" => ranked.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| b.0.is_some().cmp(&a.0.is_some()))
                .then_with(|| b.0.cmp(&a.0))
                .then_with(|| superagent::compare_created_at_desc(&a.3, &b.3))
        }),
        _ => ranked.sort_by(|a, b| {
            b.0.is_some()
                .cmp(&a.0.is_some())
                .then_with(|| b.0.cmp(&a.0))
                .then_with(|| superagent::compare_created_at_desc(&a.3, &b.3))
        }),
    }
    let total_count = ranked.len();
    ranked.truncate(cap);
    let items: Vec<Value> = ranked.into_iter().map(|(_, _, _, _, v)| v).collect();
    let read_state_known = unknown_read_count == 0;
    let unread_count = if read_state_known {
        Some(known_unread)
    } else {
        None
    };

    let subscriptions = snapshot
        .as_ref()
        .map(|s| s.subscriptions.clone())
        .unwrap_or_default();

    json!({
        "sort": sort,
        "unreadOnly": unread_only,
        "count": items.len(),
        "totalCount": total_count,
        "unreadCount": unread_count,
        "knownUnreadCount": known_unread,
        "unknownReadCount": unknown_read_count,
        "readStateKnown": read_state_known,
        "updatedAt": snapshot.as_ref().map(|s| s.updated_at.clone()),
        "clientConnected": state.surface_bridge.subscriber_count() > 0 || snapshot.is_some(),
        "subscriptions": subscriptions,
        "hotspots": items,
    })
}

pub(super) async fn get_client_state(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Json<Value> {
    let snap = state.surface_bridge.snapshot().await;
    Json(json!({
        "connected": state.surface_bridge.subscriber_count() > 0 || snap.is_some(),
        "subscribers": state.surface_bridge.subscriber_count(),
        "state": snap,
    }))
}

pub(super) async fn update_client_state(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(mut incoming): Json<SurfaceSnapshot>,
) -> Result<Json<Value>, ServerError> {
    let mut sanitized_ids = incoming.hotspots;
    for item in &mut sanitized_ids {
        item.id = clamp_text(&item.id, 128);
    }
    hotspot_read_state::sync_read_states_from_snapshot(&state, &mut sanitized_ids).await?;
    incoming.hotspots = sanitized_ids;
    let saved = state.surface_bridge.update_snapshot(incoming).await;
    Ok(Json(json!({
        "ok": true,
        "updatedAt": saved.updated_at,
        "hotspotCount": saved.hotspots.len(),
        "tabCount": saved.open_tabs.len(),
        "dccCount": saved.online_dccs.len(),
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PostClientActionRequest {
    pub action: String,
    #[serde(default)]
    pub params: Value,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
}

pub(super) async fn post_client_action(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(req): Json<PostClientActionRequest>,
) -> Result<Json<Value>, ServerError> {
    let (ev, delivered) = state
        .surface_bridge
        .dispatch_with_state(
            &state,
            req.action.trim(),
            req.params,
            req.agent_id,
            req.run_id,
            req.session_id,
        )
        .await?;
    Ok(Json(json!({
        "dispatched": true,
        "deliveredSubscribers": delivered,
        "event": ev,
    })))
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct ActionStreamQuery {
    #[serde(default)]
    pub after: Option<u64>,
}

pub(super) async fn stream_client_actions(
    accounts::ScopedState(state): accounts::ScopedState,
    Query(query): Query<ActionStreamQuery>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let after = query.after.unwrap_or(0);
    let mut rx = state.surface_bridge.tx.subscribe();
    let replay: Vec<SurfaceActionEvent> = if after > 0 {
        state
            .surface_bridge
            .history
            .lock()
            .await
            .1
            .iter()
            .filter(|ev| ev.seq > after)
            .cloned()
            .collect()
    } else {
        Vec::new()
    };

    let (tx, out_rx) = mpsc::channel::<Result<Event, Infallible>>(64);
    tokio::spawn(async move {
        let mut last_seq = after;
        for ev in replay {
            last_seq = ev.seq;
            let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".into());
            let sse = Event::default()
                .id(ev.seq.to_string())
                .event("client.action")
                .data(data);
            if tx.send(Ok(sse)).await.is_err() {
                return;
            }
        }
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    if ev.seq <= last_seq {
                        continue;
                    }
                    last_seq = ev.seq;
                    let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".into());
                    let sse = Event::default()
                        .id(ev.seq.to_string())
                        .event("client.action")
                        .data(data);
                    if tx.send(Ok(sse)).await.is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Sse::new(tokio_stream::wrappers::ReceiverStream::new(out_rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn surface_bridge_mirrors_hotspots_and_validates_ui_actions() {
        let bridge = SurfaceBridgeRegistry::default();
        let saved = bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "dcc-mcp-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                workspace_mode: Some("muse".into()),
                active_view: Some("home".into()),
                hotspots: vec![
                    SurfaceHotspotItem {
                        id: "h1".into(),
                        title: "Blender 5.0 Geometry Nodes Update".into(),
                        topic_tag: Some("Blender".into()),
                        source: Some("GitHub".into()),
                        link_url: Some("https://blender.org/news".into()),
                        ..Default::default()
                    },
                    SurfaceHotspotItem {
                        id: "h2".into(),
                        title: "Invalid JS URL filtered".into(),
                        link_url: Some("javascript:alert(1)".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })
            .await;
        assert_eq!(saved.hotspots.len(), 2);
        assert_eq!(
            saved.hotspots[0].link_url.as_deref(),
            Some("https://blender.org/news")
        );
        assert_eq!(saved.hotspots[1].link_url, None);

        // Allowlisted URL action succeeds and reaches live subscriber.
        let mut rx = bridge.tx.subscribe();
        let (ev, delivered) = bridge
            .dispatch(
                "open_url",
                json!({ "url": "https://blender.org/news", "title": "Blender News" }),
                Some("voxy-lead".into()),
                Some("run_1".into()),
                None,
            )
            .await
            .unwrap();
        assert_eq!(delivered, 1);
        assert_eq!(ev.action, "open_url");
        let received = rx.recv().await.unwrap();
        assert_eq!(received.params["url"], "https://blender.org/news");

        // Unsafe URL schemes and unknown views are rejected.
        assert!(bridge
            .dispatch(
                "open_url",
                json!({ "url": "javascript:alert(1)" }),
                None,
                None,
                None
            )
            .await
            .is_err());
        assert!(bridge
            .dispatch(
                "navigate_view",
                json!({ "view": "evil_panel" }),
                None,
                None,
                None
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn surface_bridge_sorts_dedups_and_truncates_hotspots_by_utc_timestamp() {
        let bridge = SurfaceBridgeRegistry::default();
        // Mix timezone offsets (+08:00 vs Z), fractional seconds, RFC 2822 RSS dates,
        // undated items, duplicates, and > MAX_HOTSPOTS (60) items where the truly
        // newest item arrives at the very tail of the array.
        let mut hotspots = Vec::new();
        for idx in 0..65 {
            hotspots.push(SurfaceHotspotItem {
                id: format!("old-{idx}"),
                title: format!("Older Feed Item {idx}"),
                published_at: Some(format!("2026-12-10T00:{:02}:00Z", idx % 60)),
                ..Default::default()
            });
        }
        // Undated item pushed early must sink behind all dated items.
        hotspots.insert(
            0,
            SurfaceHotspotItem {
                id: "undated".into(),
                title: "Undated Item".into(),
                published_at: Some("recently".into()),
                ..Default::default()
            },
        );
        // Add mixed-format newer items at the tail past MAX_HOTSPOTS.
        hotspots.push(SurfaceHotspotItem {
            id: "cn-tz".into(),
            title: "CST +08:00 (02:00 UTC)".into(),
            published_at: Some("2026-12-15T10:00:00+08:00".into()),
            ..Default::default()
        });
        hotspots.push(SurfaceHotspotItem {
            id: "utc-z".into(),
            title: "UTC Z (05:00:00 UTC)".into(),
            published_at: Some("2026-12-15T05:00:00Z".into()),
            ..Default::default()
        });
        hotspots.push(SurfaceHotspotItem {
            id: "utc-frac".into(),
            title: "UTC Frac (05:00:00.500 UTC)".into(),
            published_at: Some("2026-12-15T05:00:00.500Z".into()),
            link_url: Some("https://example.com/frac".into()),
            liked: false,
            ..Default::default()
        });
        // Duplicate URL with liked=true should merge without duplicating.
        hotspots.push(SurfaceHotspotItem {
            id: "utc-frac-dup".into(),
            title: "UTC Frac Duplicate".into(),
            published_at: Some("2026-12-15T05:00:00.500Z".into()),
            link_url: Some("https://example.com/frac".into()),
            liked: true,
            ..Default::default()
        });
        // RSS RFC 2822 newest item ("Fri, 18 Dec 2026 ...").
        hotspots.push(SurfaceHotspotItem {
            id: "rss-newest".into(),
            title: "RSS Friday Newest".into(),
            published_at: Some("Fri, 18 Dec 2026 09:00:00 GMT".into()),
            ..Default::default()
        });

        let saved = bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "dcc-mcp-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                hotspots,
                ..Default::default()
            })
            .await;

        assert_eq!(saved.hotspots.len(), MAX_HOTSPOTS);
        assert_eq!(saved.hotspots[0].id, "rss-newest");
        assert_eq!(saved.hotspots[1].id, "utc-frac");
        assert!(saved.hotspots[1].liked, "dedup must preserve liked=true");
        assert_eq!(saved.hotspots[2].id, "utc-z");
        assert_eq!(saved.hotspots[3].id, "cn-tz");
        assert!(
            !saved.hotspots.iter().any(|h| h.id == "undated"),
            "undated item must sink behind 60 dated items and be truncated last"
        );
    }

    #[tokio::test]
    async fn set_hotspot_like_and_subscriptions_are_explicit_and_idempotent() {
        let bridge = SurfaceBridgeRegistry::default();
        let saved = bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                subscriptions: vec![
                    "Blender".into(),
                    "blender".into(),
                    "  ".into(),
                    "MCP".into(),
                ],
                hotspots: vec![
                    SurfaceHotspotItem {
                        id: "item-1".into(),
                        title: "First".into(),
                        liked: false,
                        ..Default::default()
                    },
                    SurfaceHotspotItem {
                        id: "item-2".into(),
                        title: "Second".into(),
                        liked: false,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })
            .await;
        assert_eq!(saved.subscriptions, vec!["Blender", "MCP"]);

        assert!(validate_surface_action("set_hotspot_like", json!({ "id": "item-2" })).is_err());
        assert!(
            validate_surface_action("set_hotspot_like", json!({ "id": " ", "liked": true }))
                .is_err()
        );
        assert!(validate_surface_action(
            "set_hotspot_like",
            json!({ "id": "token=supersecret", "liked": true })
        )
        .is_err());
        let unicode_128 = "项".repeat(128);
        assert!(validate_surface_action(
            "set_hotspot_like",
            json!({ "id": unicode_128, "liked": true })
        )
        .is_ok());
        assert!(bridge
            .dispatch(
                "set_hotspot_like",
                json!({ "id": "feed_1", "liked": true }),
                None,
                None,
                None,
            )
            .await
            .is_err());
        let ok =
            validate_surface_action("set_hotspot_like", json!({ "id": "item-2", "liked": true }))
                .unwrap();
        assert_eq!(ok, json!({ "id": "item-2", "liked": true }));

        assert!(bridge.set_hotspot_liked("item-2", true).await);
        // Retry with liked=true must remain true (no toggle semantics).
        assert!(bridge.set_hotspot_liked("item-2", true).await);
        assert!(!bridge.set_hotspot_liked("missing-id", true).await);
        let snap = bridge.snapshot().await.unwrap();
        assert!(!snap.hotspots[0].liked);
        assert!(snap.hotspots[1].liked);

        assert!(bridge.set_hotspot_liked("item-2", false).await);
        let snap = bridge.snapshot().await.unwrap();
        assert!(!snap.hotspots[1].liked);

        // Dispatch path must update the snapshot cache synchronously before broadcasting.
        let mut rx = bridge.tx.subscribe();
        let snap_guard = bridge.snapshot.lock().await;
        let bridge_for_task = bridge.clone();
        let handle = tokio::spawn(async move {
            bridge_for_task
                .dispatch(
                    "set_hotspot_like",
                    json!({ "id": "item-1", "liked": true }),
                    None,
                    None,
                    None,
                )
                .await
        });
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        assert!(
            rx.try_recv().is_err(),
            "broadcast must wait for snapshot update"
        );
        drop(snap_guard);
        let (ev, delivered) = handle.await.unwrap().unwrap();
        assert_eq!(delivered, 1);
        assert_eq!(ev.action, "set_hotspot_like");
        let received = rx.recv().await.unwrap();
        assert_eq!(received.action, "set_hotspot_like");
        let snap = bridge.snapshot().await.unwrap();
        assert!(
            snap.hotspots[0].liked,
            "dispatch must update snapshot before broadcast"
        );
        assert!(!snap.hotspots[1].liked);
    }

    async fn make_hotspot_test_state(root: &std::path::Path) -> AppState {
        let db = root.join("cuemesh.db");
        let relational = cuemesh_persist::RelationalStore::open(&db).unwrap();
        relational.migrate().await.unwrap();
        let store: Arc<dyn crate::Store> = Arc::new(relational);
        let manifest_dir = root.join("manifests");
        std::fs::create_dir_all(&manifest_dir).unwrap();
        std::fs::write(
            manifest_dir.join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: test-hotspots
agents:
  - id: muse
    type: model-api
    name: Muse
    model: muse-wonder-1.0
    entrypoints:
      model:
        base_url: https://api.example.invalid/v1
        token_env: CUEMESH_TEST_MODEL_KEY
        protocol: responses
    capabilities:
      sessions: supported
"#,
        )
        .unwrap();
        let set = cuemesh_manifest::ManifestSet::load(&manifest_dir).unwrap();
        let directory = cuemesh_core::Directory::new(set);
        AppState::new(
            directory,
            store,
            "local",
            "127.0.0.1:0",
            Some("hotspot-token".into()),
        )
        .unwrap()
        .with_personal_directory(root.join("personal"))
        .with_accounts_directory(root.join("accounts"))
    }

    #[tokio::test]
    async fn hotspot_read_state_counts_filters_idempotency_legacy_and_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;

        // Validation guards: explicit boolean `read` and safe non-empty `id`.
        assert!(validate_surface_action("set_hotspot_read", json!({ "id": "h1" })).is_err());
        assert!(
            validate_surface_action("set_hotspot_read", json!({ "id": " ", "read": true }))
                .is_err()
        );
        assert!(validate_surface_action(
            "set_hotspot_read",
            json!({ "id": "token=secret", "read": true })
        )
        .is_err());
        assert_eq!(
            validate_surface_action("set_hotspot_read", json!({ "id": "h1", "read": true }))
                .unwrap(),
            json!({ "id": "h1", "read": true })
        );

        // Legacy client omits `read` on all 3 items -> explicit unknown, NOT 0 or 3 unread.
        state
            .surface_bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "legacy-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                hotspots: vec![
                    SurfaceHotspotItem {
                        id: "legacy-1".into(),
                        title: "Legacy One".into(),
                        topic_tag: Some("Blender".into()),
                        published_at: Some("2026-12-27T10:00:00Z".into()),
                        ..Default::default()
                    },
                    SurfaceHotspotItem {
                        id: "legacy-2".into(),
                        title: "Legacy Two".into(),
                        topic_tag: Some("Maya".into()),
                        published_at: Some("2026-12-27T09:00:00Z".into()),
                        ..Default::default()
                    },
                    SurfaceHotspotItem {
                        id: "legacy-3".into(),
                        title: "Legacy Three".into(),
                        topic_tag: Some("Blender".into()),
                        published_at: Some("2026-12-27T08:00:00Z".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })
            .await;

        let legacy = query_hotspots_core(&state, None, None, 1, None, false).await;
        assert_eq!(legacy["count"], 1);
        assert_eq!(legacy["totalCount"], 3);
        assert!(
            legacy["unreadCount"].is_null(),
            "legacy unknown must not report 0"
        );
        assert_eq!(legacy["knownUnreadCount"], 0);
        assert_eq!(legacy["unknownReadCount"], 3);
        assert_eq!(legacy["readStateKnown"], false);
        assert!(legacy["hotspots"][0]["read"].is_null());

        let legacy_unread_only = query_hotspots_core(&state, None, None, 10, None, true).await;
        assert_eq!(legacy_unread_only["count"], 0);
        assert_eq!(legacy_unread_only["totalCount"], 0);
        assert!(legacy_unread_only["unreadCount"].is_null());
        assert_eq!(legacy_unread_only["unknownReadCount"], 3);
        assert_eq!(legacy_unread_only["readStateKnown"], false);
        assert!(
            !hotspot_read_state::state_file_path(&state).exists(),
            "read-only queries must never write read-state storage"
        );

        // Modern client pushes 3 items (2 unread, 1 read); limit=1 must still report 2 unread.
        let mut modern_items = vec![
            SurfaceHotspotItem {
                id: "h1".into(),
                title: "Blender 5.1".into(),
                topic_tag: Some("Blender".into()),
                published_at: Some("2026-12-27T12:00:00Z".into()),
                liked: false,
                read: Some(false),
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "h2".into(),
                title: "Maya USD Update".into(),
                topic_tag: Some("Maya".into()),
                published_at: Some("2026-12-27T11:00:00Z".into()),
                liked: true,
                read: Some(false),
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "h3".into(),
                title: "Blender Addon Guide".into(),
                topic_tag: Some("Blender".into()),
                published_at: Some("2026-12-27T10:00:00Z".into()),
                liked: false,
                read: Some(true),
                ..Default::default()
            },
        ];
        hotspot_read_state::sync_read_states_from_snapshot(&state, &mut modern_items)
            .await
            .unwrap();
        state
            .surface_bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "dcc-mcp-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                hotspots: modern_items,
                ..Default::default()
            })
            .await;

        let page1 = query_hotspots_core(&state, None, None, 1, None, false).await;
        assert_eq!(page1["count"], 1);
        assert_eq!(page1["totalCount"], 3);
        assert_eq!(page1["unreadCount"], 2);
        assert_eq!(page1["unknownReadCount"], 0);
        assert_eq!(page1["readStateKnown"], true);
        assert_eq!(page1["hotspots"][0]["id"], "h1");
        assert_eq!(page1["hotspots"][0]["read"], false);
        assert_eq!(page1["hotspots"][0]["liked"], false);

        // Topic filter + unread_only: Blender has h1 (unread) and h3 (read) -> 1 unread.
        let blender = query_hotspots_core(&state, None, Some("Blender"), 1, None, false).await;
        assert_eq!(blender["count"], 1);
        assert_eq!(blender["totalCount"], 2);
        assert_eq!(blender["unreadCount"], 1);

        let unread_only = query_hotspots_core(&state, None, None, 10, None, true).await;
        assert_eq!(unread_only["count"], 2);
        assert_eq!(unread_only["totalCount"], 2);
        assert_eq!(unread_only["unreadCount"], 2);
        assert_eq!(unread_only["hotspots"][0]["id"], "h1");
        assert_eq!(unread_only["hotspots"][1]["id"], "h2");

        // Mark h1 read -> unreadCount becomes 1; repeat mark read stays 1; liked untouched.
        state
            .surface_bridge
            .dispatch_with_state(
                &state,
                "set_hotspot_read",
                json!({ "id": "h1", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let after_mark = query_hotspots_core(&state, None, None, 1, None, false).await;
        assert_eq!(after_mark["unreadCount"], 1);
        assert_eq!(after_mark["hotspots"][0]["read"], true);
        assert_eq!(after_mark["hotspots"][0]["liked"], false);

        // Repeat identical set_hotspot_read(true) must be idempotent.
        state
            .surface_bridge
            .dispatch_with_state(
                &state,
                "set_hotspot_read",
                json!({ "id": "h1", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            query_hotspots_core(&state, None, None, 1, None, false).await["unreadCount"],
            1
        );

        // Restore h1 unread -> unreadCount returns to 2.
        state
            .surface_bridge
            .dispatch_with_state(
                &state,
                "set_hotspot_read",
                json!({ "id": "h1", "read": false }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            query_hotspots_core(&state, None, None, 1, None, false).await["unreadCount"],
            2
        );

        // Mark both unread items read -> explicit 0 unread, readStateKnown == true.
        for id in ["h1", "h2"] {
            state
                .surface_bridge
                .dispatch_with_state(
                    &state,
                    "set_hotspot_read",
                    json!({ "id": id, "read": true }),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
        }
        let all_read = query_hotspots_core(&state, None, None, 1, None, false).await;
        assert_eq!(all_read["unreadCount"], 0);
        assert_eq!(all_read["unknownReadCount"], 0);
        assert_eq!(all_read["readStateKnown"], true);
        let all_read_unread_only = query_hotspots_core(&state, None, None, 10, None, true).await;
        assert_eq!(all_read_unread_only["count"], 0);
        assert_eq!(all_read_unread_only["totalCount"], 0);
        assert_eq!(all_read_unread_only["unreadCount"], 0);

        // set_hotspot_like does not alter `read`; set_hotspot_read supports `feed_*` items.
        state
            .surface_bridge
            .dispatch_with_state(
                &state,
                "set_hotspot_like",
                json!({ "id": "h1", "liked": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let after_like = query_hotspots_core(&state, None, None, 1, None, false).await;
        assert_eq!(after_like["hotspots"][0]["liked"], true);
        assert_eq!(after_like["hotspots"][0]["read"], true);
        assert!(state
            .surface_bridge
            .dispatch_with_state(
                &state,
                "set_hotspot_read",
                json!({ "id": "feed_42", "read": true }),
                None,
                None,
                None,
            )
            .await
            .is_ok());

        // Simulated server restart + refresh with `read: None` preserves persisted state.
        let restarted = make_hotspot_test_state(tmp.path()).await;
        let mut refreshed = vec![
            SurfaceHotspotItem {
                id: "h1".into(),
                title: "Blender 5.1".into(),
                published_at: Some("2026-12-27T12:00:00Z".into()),
                read: None,
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "h2".into(),
                title: "Maya USD Update".into(),
                published_at: Some("2026-12-27T11:00:00Z".into()),
                read: None,
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "h3".into(),
                title: "Blender Addon Guide".into(),
                published_at: Some("2026-12-27T10:00:00Z".into()),
                read: None,
                ..Default::default()
            },
        ];
        hotspot_read_state::sync_read_states_from_snapshot(&restarted, &mut refreshed)
            .await
            .unwrap();
        restarted
            .surface_bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "dcc-mcp-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                hotspots: refreshed,
                ..Default::default()
            })
            .await;
        let after_restart = query_hotspots_core(&restarted, None, None, 10, None, false).await;
        assert_eq!(after_restart["unreadCount"], 0);
        assert_eq!(after_restart["readStateKnown"], true);
        assert_eq!(after_restart["hotspots"][0]["read"], true);
        assert_eq!(after_restart["hotspots"][1]["read"], true);
        assert_eq!(after_restart["hotspots"][2]["read"], true);

        // Read-only query stays side-effect-free on the restarted instance.
        let _ = query_hotspots_core(&restarted, None, None, 1, None, false).await;
        assert_eq!(
            query_hotspots_core(&restarted, None, None, 1, None, false).await["unreadCount"],
            0
        );
    }
}
