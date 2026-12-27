//! Bounded, account-scoped persistent read/unread state for CueMesh and
//! DCC Buddy Desktop hotspots.
//!
//! Storage layout mirrors `user_schedules.rs`:
//! `<personal_root>/hotspot_read_state/<sanitized_account_id>.json`.
//!
//! Design invariants:
//! - Read queries (`load_read_states`) are strictly read-only: missing files
//!   return an empty map without creating directories or files.
//! - Missing state (`None`) is preserved as unknown so legacy clients that do
//!   not report `read` are never misreported as `0` unread or all-unread.
//! - Entries store explicit `read: bool` so both "marked read" and "explicitly
//!   restored to unread" survive refresh, repeated sync, and restart.
//! - Total entries per account are bounded to `MAX_TRACKED_HOTSPOTS` (oldest
//!   `updated_at` evicted first).

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::personal::workspace::personal_base_dir;
use super::surface_bridge::SurfaceHotspotItem;
use super::{now, AppState, ServerError};

pub(crate) const MAX_TRACKED_HOTSPOTS: usize = 512;
const SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HotspotReadEntry {
    pub read: bool,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct HotspotReadStateFile {
    version: u32,
    entries: BTreeMap<String, HotspotReadEntry>,
}

impl Default for HotspotReadStateFile {
    fn default() -> Self {
        Self {
            version: SCHEMA_VERSION,
            entries: BTreeMap::new(),
        }
    }
}

fn sanitize_id(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "default".to_string()
    } else {
        cleaned
    }
}

pub(crate) fn state_file_path(state: &AppState) -> PathBuf {
    let base = personal_base_dir(state);
    let root = base
        .parent()
        .map(|p| p.join("hotspot_read_state"))
        .unwrap_or_else(|| base.join("hotspot_read_state"));
    root.join(format!("{}.json", sanitize_id(&state.account_id)))
}

fn load_from_path(path: &Path) -> BTreeMap<String, HotspotReadEntry> {
    let raw = match fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == ErrorKind::NotFound => return BTreeMap::new(),
        Err(_) => return BTreeMap::new(),
    };
    serde_json::from_str::<HotspotReadStateFile>(&raw)
        .map(|file| file.entries)
        .unwrap_or_default()
}

fn save_to_path(
    path: &Path,
    entries: &BTreeMap<String, HotspotReadEntry>,
) -> Result<(), ServerError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| ServerError::Unavailable(format!("create hotspot_read_state dir: {e}")))?;
    }
    let tmp = path.with_extension("json.tmp");
    let payload = HotspotReadStateFile {
        version: SCHEMA_VERSION,
        entries: entries.clone(),
    };
    let data = serde_json::to_vec_pretty(&payload)?;
    fs::write(&tmp, data)
        .map_err(|e| ServerError::Unavailable(format!("write hotspot_read_state tmp: {e}")))?;
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(ServerError::Unavailable(format!(
            "rename hotspot_read_state file: {err}"
        )));
    }
    Ok(())
}

fn trim_to_cap(entries: &mut BTreeMap<String, HotspotReadEntry>, protected_id: Option<&str>) {
    if entries.len() <= MAX_TRACKED_HOTSPOTS {
        return;
    }
    let mut keys: Vec<(String, String)> = entries
        .iter()
        .filter(|(k, _)| protected_id != Some(k.as_str()))
        .map(|(k, v)| (v.updated_at.clone(), k.clone()))
        .collect();
    keys.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let overflow = entries.len().saturating_sub(MAX_TRACKED_HOTSPOTS);
    for (_, key) in keys.into_iter().take(overflow) {
        entries.remove(&key);
    }
}

/// Strictly read-only load of the current account's persisted hotspot read states.
pub(crate) fn load_read_states(state: &AppState) -> BTreeMap<String, HotspotReadEntry> {
    let path = state_file_path(state);
    load_from_path(&path)
}

/// Idempotently persist an explicit read/unread state for a single hotspot ID.
pub(crate) async fn set_read_state(
    state: &AppState,
    id: &str,
    read: bool,
) -> Result<(), ServerError> {
    let target = id.trim();
    if target.is_empty() {
        return Err(ServerError::InvalidRequest(
            "set_hotspot_read requires a valid `id`".into(),
        ));
    }
    let _guard = state.surface_bridge.read_state_lock.lock().await;
    let path = state_file_path(state);
    let mut entries = load_from_path(&path);
    if entries.get(target).is_some_and(|e| e.read == read) {
        return Ok(());
    }
    entries.insert(
        target.to_owned(),
        HotspotReadEntry {
            read,
            updated_at: now(),
        },
    );
    trim_to_cap(&mut entries, Some(target));
    save_to_path(&path, &entries)
}

/// Reconcile an incoming desktop snapshot with persisted account read states.
/// - Items with explicit `read: Some(v)` persist their value when it differs.
/// - Items with `read: None` inherit the persisted value if one exists, and
///   otherwise remain `None` (unknown).
pub(crate) async fn sync_read_states_from_snapshot(
    state: &AppState,
    hotspots: &mut [SurfaceHotspotItem],
) -> Result<(), ServerError> {
    let _guard = state.surface_bridge.read_state_lock.lock().await;
    let path = state_file_path(state);
    let mut entries = load_from_path(&path);
    let mut dirty = false;
    let ts = now();
    for item in hotspots.iter_mut() {
        let id = item.id.trim();
        if id.is_empty() {
            continue;
        }
        match item.read {
            Some(val) => {
                if !entries.get(id).is_some_and(|e| e.read == val) {
                    entries.insert(
                        id.to_owned(),
                        HotspotReadEntry {
                            read: val,
                            updated_at: ts.clone(),
                        },
                    );
                    dirty = true;
                }
            }
            None => {
                if let Some(saved) = entries.get(id) {
                    item.read = Some(saved.read);
                }
            }
        }
    }
    if dirty {
        trim_to_cap(&mut entries, None);
        save_to_path(&path, &entries)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_state_trim_evicts_oldest_and_keeps_protected_entry() {
        let mut entries = BTreeMap::new();
        for idx in 0..(MAX_TRACKED_HOTSPOTS + 5) {
            entries.insert(
                format!("item-{idx:04}"),
                HotspotReadEntry {
                    read: idx % 2 == 0,
                    updated_at: format!("2026-12-28T00:{:02}:{:02}Z", idx / 60, idx % 60),
                },
            );
        }
        let newest = format!("item-{:04}", MAX_TRACKED_HOTSPOTS + 4);
        entries.get_mut("item-0000").unwrap().updated_at = "2020-01-01T00:00:00Z".into();
        trim_to_cap(&mut entries, Some("item-0000"));
        assert_eq!(entries.len(), MAX_TRACKED_HOTSPOTS);
        assert!(entries.contains_key("item-0000"));
        assert!(entries.contains_key(&newest));
        assert!(!entries.contains_key("item-0001"));
    }

    #[test]
    fn load_from_missing_path_does_not_create_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("hotspot_read_state").join("acct.json");
        let entries = load_from_path(&path);
        assert!(entries.is_empty());
        assert!(!path.exists());
    }
}
