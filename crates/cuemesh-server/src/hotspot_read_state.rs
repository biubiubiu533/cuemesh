//! Account-private Desktop reading state. Calls are serialized with snapshot
//! updates by the surface registry. A successful read query never writes.
use super::surface_bridge::SurfaceHotspotItem;
use super::{now, ServerError, Store};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub(crate) const KEY: &str = "hotspot.read.desktop.v1";
const MAX_TRACKED_HOTSPOTS: usize = 512;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct HotspotReadEntry {
    read: bool,
    updated_at: String,
    pending: bool,
}

type Entries = BTreeMap<String, HotspotReadEntry>;

async fn load(store: &dyn Store) -> Result<(i64, Entries), ServerError> {
    let (revision, value) = store.settings(KEY).await?;
    Ok((revision, serde_json::from_value(value)?))
}

pub(crate) async fn mark(store: &dyn Store, id: &str, read: bool) -> Result<(), ServerError> {
    let (revision, mut entries) = load(store).await?;
    entries.insert(
        id.to_owned(),
        HotspotReadEntry {
            read,
            pending: true,
            updated_at: now(),
        },
    );
    trim_to_cap(&mut entries, Some(id));
    store
        .replace_settings(KEY, revision, serde_json::to_value(entries)?)
        .await?;
    Ok(())
}

pub(crate) async fn reconcile(
    store: &dyn Store,
    items: &mut [SurfaceHotspotItem],
) -> Result<(), ServerError> {
    if items.is_empty() {
        return Ok(());
    }
    let (revision, mut entries) = load(store).await?;
    let mut dirty = false;
    for item in items {
        if item.id.is_empty() {
            continue;
        }
        let previous = entries.get(&item.id);
        match (previous, item.read) {
            (Some(saved), None) => item.read = Some(saved.read),
            (Some(saved), Some(incoming)) if saved.pending && saved.read != incoming => {
                // A duplicate pre-action snapshot is not an acknowledgement.
                item.read = Some(saved.read);
            }
            (Some(saved), Some(incoming)) if !saved.pending && saved.read == incoming => {}
            (_, Some(read)) => {
                entries.insert(
                    item.id.clone(),
                    HotspotReadEntry {
                        read,
                        updated_at: now(),
                        pending: false,
                    },
                );
                dirty = true;
            }
            (None, None) => {}
        }
    }
    if dirty {
        trim_to_cap(&mut entries, None);
        store
            .replace_settings(KEY, revision, serde_json::to_value(entries)?)
            .await?;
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
                    pending: false,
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
}
