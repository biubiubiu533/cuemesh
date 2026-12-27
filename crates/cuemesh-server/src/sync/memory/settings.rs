use super::*;
use std::collections::HashSet;
use std::io::Read;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountConfig {
    local_account: String,
    hub_url: String,
    binding: Binding,
    #[serde(default)]
    team: Permission,
    token_env: String,
    #[serde(default = "enabled")]
    enabled: bool,
}

fn enabled() -> bool {
    true
}

pub(in crate::sync) fn load_peers(role: &Role, path: &Path) -> Result<Peers, String> {
    const MAX_BYTES: u64 = 256 * 1024;
    let invalid = || "invalid CUEMESH_SYNC_ACCOUNTS_FILE".to_owned();
    let file = std::fs::File::open(path).map_err(|_| invalid())?;
    if !file.metadata().map_err(|_| invalid())?.is_file() {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid())?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(invalid());
    }
    parse_peers(role, &bytes, |name| std::env::var(name).ok())
}

pub(in crate::sync) fn parse_peers(
    role: &Role,
    bytes: &[u8],
    token: impl Fn(&str) -> Option<String>,
) -> Result<Peers, String> {
    let invalid = || "invalid CUEMESH_SYNC_ACCOUNTS_FILE".to_owned();
    let configs: Vec<AccountConfig> = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    if matches!(role, Role::Hub { .. }) || configs.len() > 128 {
        return Err(invalid());
    }
    let mut peers = BTreeMap::new();
    let mut accounts = HashSet::new();
    let mut tokens = HashSet::new();
    for config in configs {
        let account = config.local_account;
        let default = account == accounts::DEFAULT_ACCOUNT_ID;
        if (!default && accounts::validate_account_id(&account).is_err())
            || !accounts.insert(account.clone())
            || (default && !matches!(role, Role::Off))
            || !config.binding.valid()
            || accounts::validate_account_id(&config.binding.account_id).is_err()
            || !config.token_env.starts_with("CUEMESH_SYNC_TOKEN_")
            || config.token_env.len() > 128
            || !config
                .token_env
                .bytes()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
        {
            return Err(invalid());
        }
        let hub = HubTarget::parse(&config.hub_url)?;
        if !config.enabled {
            continue;
        }
        // Only the sync environment namespace is excluded from every child
        // runtime. No bearer is accepted from disk, HTTP or account settings.
        let raw = token(&config.token_env).ok_or("missing memory node token")?;
        let token = NodeToken::parse(&raw)?;
        if !tokens.insert(raw) {
            return Err(invalid());
        }
        peers.insert(
            account.clone(),
            Arc::new(Peer {
                binding: NodeBinding {
                    local_account: account,
                    hub_origin: hub.origin().to_owned(),
                    remote: config.binding,
                },
                hub,
                token,
                team: config.team,
                wake: Notify::new(),
                transfer: Default::default(),
            }),
        );
    }
    Ok(Arc::new(peers))
}

pub(in crate::sync) async fn configure(root: &AppState) -> Result<(), PersistError> {
    for (account, peer) in root.sync.memories.iter() {
        let scoped = match root.for_account_id(account).await {
            Ok(state) => state,
            // A revoked account must not stop other accounts from starting.
            Err(ServerError::Unauthorized) => continue,
            Err(_) => return Err(PersistError::Conflict("memory_account_unavailable")),
        };
        match scoped.store.bind_memory_node(peer.binding.clone()).await {
            Ok(()) => {}
            Err(PersistError::Conflict("memory_binding_mismatch")) => {
                // Leave the original queue intact and keep other accounts
                // running. The worker checks the pin before any network I/O.
                scoped
                    .store
                    .set_sync_error("memory_binding_mismatch")
                    .await?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
