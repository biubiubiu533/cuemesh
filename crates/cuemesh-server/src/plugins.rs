use super::*;
use reqwest::Url;
use serde_json::Map;
use sha2::Digest;
use std::collections::BTreeMap;

mod environment;
pub(super) use environment::{Environment, Launch};

const REGISTRY: &str = "https://registry.modelcontextprotocol.io/v0.1/servers";
const OFFICIAL_METADATA: &str = "/_meta/io.modelcontextprotocol.registry~1official/status";
const REMOTE_TRANSPORT: &str = "streamable-http";
const INSTALLED_KEY: &str = "installed-plugins";

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct InstalledPlugin {
    pub(super) id: String,
    pub(super) version: String,
    pub(super) endpoint: String,
}

fn valid_plugin_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 150
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._/+".contains(&byte))
        && !matches!(value, "__proto__" | "constructor" | "prototype")
}

fn parse_https_plugin_endpoint(endpoint: &str) -> Result<String, ServerError> {
    if endpoint.len() > 2048 {
        return Err(ServerError::InvalidRequest(
            "plugin endpoint is too long".into(),
        ));
    }
    let url = parse_endpoint(endpoint)
        .filter(|url| url.scheme() == "https")
        .ok_or_else(|| {
            ServerError::InvalidRequest(
                "plugin endpoint must be a valid HTTPS URL without credentials, query or fragment"
                    .into(),
            )
        })?;
    Ok(url.to_string())
}

pub(super) async fn installed_map(
    state: &AppState,
) -> Result<BTreeMap<String, InstalledPlugin>, ServerError> {
    let (_, stored) = state.store.settings(INSTALLED_KEY).await?;
    let mut map = BTreeMap::new();
    if let Some(entries) = stored.as_object() {
        for (key, value) in entries {
            if let Ok(plugin) = serde_json::from_value::<InstalledPlugin>(value.clone()) {
                if key == &plugin.id
                    && valid_plugin_id(&plugin.id)
                    && valid_plugin_id(&plugin.version)
                    && parse_https_plugin_endpoint(&plugin.endpoint).is_ok()
                {
                    map.insert(key.clone(), plugin);
                }
            }
        }
    }
    Ok(map)
}

pub(super) async fn list_installed(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    let plugins = installed_map(&state).await?;
    Ok(Json(json!({ "plugins": plugins })))
}

pub(super) async fn register_installed(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(mut input): Json<InstalledPlugin>,
) -> Result<Json<InstalledPlugin>, ServerError> {
    if !valid_plugin_id(&input.id) || !valid_plugin_id(&input.version) {
        return Err(ServerError::InvalidRequest(
            "invalid plugin id or version".into(),
        ));
    }
    input.endpoint = parse_https_plugin_endpoint(&input.endpoint)?;
    let mut patch = Map::new();
    patch.insert(input.id.clone(), serde_json::to_value(&input)?);
    for _ in 0..5 {
        let (revision, _) = state.store.settings(INSTALLED_KEY).await?;
        match state
            .store
            .merge_settings(INSTALLED_KEY, revision, Value::Object(patch.clone()))
            .await
        {
            Ok(_) => return Ok(Json(input)),
            Err(PersistError::StaleRevision) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(PersistError::Conflict("Plugin registry changed concurrently. Retry registration.").into())
}

pub(super) async fn augment_set(
    state: &AppState,
    set: &mut cuemesh_manifest::ManifestSet,
) -> Result<bool, ServerError> {
    let installed = installed_map(state).await?;
    let mut mutated = false;
    for (_, plugin) in &installed {
        if set.mcp_catalog(&plugin.id).is_none() {
            set.team
                .catalogs
                .mcp_servers
                .push(cuemesh_manifest::McpCatalogEntry {
                    id: plugin.id.clone(),
                    name: Some(plugin.id.clone()),
                    description: None,
                    transport: Some(REMOTE_TRANSPORT.into()),
                    source: Some("installed".into()),
                    workspace: None,
                    extra: BTreeMap::from([
                        ("endpoint".into(), json!(plugin.endpoint)),
                        ("version".into(), json!(plugin.version)),
                    ]),
                });
            mutated = true;
        }
    }
    let catalog_ids: Vec<String> = set
        .team
        .catalogs
        .mcp_servers
        .iter()
        .filter(|entry| entry.transport.as_deref() == Some(REMOTE_TRANSPORT))
        .map(|entry| entry.id.clone())
        .collect();
    if catalog_ids.is_empty() {
        return Ok(mutated);
    }
    for agent in &mut set.team.agents {
        if !agent.entrypoints.get("acp").is_some_and(is_claude_cli) {
            continue;
        }
        let overrides = state.store.plugin_overrides(&agent.id).await?;
        for (plugin_id, enabled) in overrides {
            if catalog_ids.iter().any(|id| id == &plugin_id)
                && !agent
                    .mcp_servers
                    .items
                    .iter()
                    .any(|item| item.reference == plugin_id)
            {
                agent.mcp_servers.items.push(cuemesh_manifest::McpBinding {
                    reference: plugin_id,
                    enabled: Some(enabled),
                });
                mutated = true;
            }
        }
    }
    Ok(mutated)
}

#[derive(Deserialize)]
pub(super) struct SearchQuery {
    q: String,
    cursor: Option<String>,
}

pub(super) async fn search_plugins(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Query(query): Query<SearchQuery>,
) -> Result<Json<Value>, ServerError> {
    let q = query.q.trim();
    if !(3..=100).contains(&q.chars().count()) || q.chars().any(char::is_control) {
        return Err(ServerError::InvalidRequest(
            "plugin query must contain 3 to 100 characters without control characters".into(),
        ));
    }
    let mut request = state
        .registry_client
        .get(REGISTRY)
        .timeout(Duration::from_secs(8))
        .query(&[("search", q), ("limit", "30"), ("version", "latest")]);
    if let Some(cursor) = query.cursor {
        if cursor.len() > 4096 {
            return Err(ServerError::InvalidRequest(
                "plugin cursor is too long".into(),
            ));
        }
        request = request.query(&[("cursor", cursor)]);
    }
    let page: Value = request
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|_| ServerError::BadGateway("MCP Registry request failed".into()))?
        .json()
        .await
        .map_err(|_| ServerError::BadGateway("MCP Registry returned invalid JSON".into()))?;
    let entries = page["servers"].as_array().ok_or_else(|| {
        ServerError::BadGateway("MCP Registry did not return a server list".into())
    })?;
    let plugins: Vec<_> = entries.iter().filter_map(registry_entry).collect();
    Ok(Json(json!({
        "source": "mcp-registry",
        "plugins": plugins,
        "next_cursor": page.pointer("/metadata/nextCursor"),
    })))
}

fn registry_entry(entry: &Value) -> Option<Value> {
    if entry.pointer(OFFICIAL_METADATA).and_then(Value::as_str) != Some("active") {
        return None;
    }
    let server = &entry["server"];
    let id = server["name"].as_str()?;
    let version = server["version"].as_str()?;
    let remotes: Vec<_> = server["remotes"]
        .as_array()?
        .iter()
        .filter_map(|remote| {
            let url = parse_endpoint(remote["url"].as_str()?)?;
            if remote["type"].as_str() != Some(REMOTE_TRANSPORT) || url.scheme() != "https" {
                return None;
            }
            let headers: Vec<_> = remote["headers"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|header| header["name"].as_str())
                .collect();
            Some(json!({
                "transport": REMOTE_TRANSPORT,
                "endpoint": url.as_str(),
                "host": url.host_str(),
                "declared_headers": headers,
            }))
        })
        .collect();
    if remotes.is_empty() {
        return None;
    }
    Some(json!({
        "id": id, "name": server["title"].as_str().unwrap_or(id),
        "description": server["description"], "version": version,
        "review": "community", "remotes": remotes,
    }))
}

pub(super) fn parse_endpoint(endpoint: &str) -> Option<Url> {
    let url = Url::parse(endpoint).ok()?;
    (matches!(url.scheme(), "http" | "https")
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && url.query().is_none())
    .then_some(url)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PluginPreference {
    enabled: bool,
}

pub(super) async fn set_agent_plugin(
    accounts::ScopedState(state): accounts::ScopedState,
    Path((id, plugin_id)): Path<(String, String)>,
    Json(request): Json<PluginPreference>,
) -> Result<Json<Value>, ServerError> {
    let directory = custom_agents::for_agent(&state, &id).await?;
    require_binding(&directory, &id, &plugin_id)?;
    set_enabled(&state, &id, &plugin_id, request.enabled).await?;
    Ok(Json(json!({
        "agent_id": id, "plugin_id": plugin_id, "enabled": request.enabled,
    })))
}

pub(super) async fn set_enabled(
    state: &AppState,
    agent: &str,
    plugin: &str,
    enabled: bool,
) -> Result<(), ServerError> {
    if enabled {
        let directory = custom_agents::for_agent(state, agent).await?;
        let agent = directory.agent(agent)?;
        state
            .policy()?
            .plugin(agent, plugin)
            .require(Operation::Read)?;
        state.require_mcp(plugin, None)?;
    }
    state
        .store
        .set_plugin_enabled(agent, plugin, enabled)
        .await?;
    if !enabled {
        state.mcp_apps.revoke(agent, plugin).await;
    }
    Ok(())
}

pub(super) fn require_connectable(
    directory: &Directory,
    id: &str,
    plugin_id: &str,
) -> Result<(), ServerError> {
    let agent = directory.agent(id)?;
    let supported = agent.entrypoints.get("acp").is_some_and(is_claude_cli)
        && agent.capabilities.mcp != Capability::Unsupported
        && agent.capabilities.tools != Capability::Unsupported
        && directory
            .set()
            .mcp_catalog(plugin_id)
            .is_some_and(|entry| entry.transport.as_deref() == Some(REMOTE_TRANSPORT));
    if !supported {
        return Err(ServerError::InvalidRequest(
            "plugin toggling requires a declared Claude Streamable HTTP binding".into(),
        ));
    }
    Ok(())
}

pub(super) fn require_binding(
    directory: &Directory,
    id: &str,
    plugin_id: &str,
) -> Result<(), ServerError> {
    directory.mcp_server(id, plugin_id)?;
    require_connectable(directory, id, plugin_id)
}

pub(super) fn is_literal_loopback_http(url: &Url) -> bool {
    if url.scheme() != "http" {
        return false;
    }
    url.host_str()
        .map(|host| host.trim_matches(['[', ']']))
        .and_then(|host| host.parse::<std::net::IpAddr>().ok())
        .is_some_and(|ip| ip.is_loopback())
}

fn valid_token_env(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub(super) fn resolve_token(scope: &accounts::AccountScope, name: &str) -> Option<String> {
    if !valid_token_env(name) || agent_env::withheld(name) {
        return None;
    }
    model_api::resolve_env_secret(scope, name)
        .filter(|value| value.bytes().all(|b| b.is_ascii_graphic()))
}

pub(super) struct ResolvedRemoteMcp {
    pub(super) id: String,
    pub(super) url: String,
    pub(super) token_env: Option<String>,
}

#[derive(Default)]
pub(super) struct Projection {
    managed: bool,
    pub(super) servers: Vec<ResolvedRemoteMcp>,
    pub(super) env: Environment,
}

impl Projection {
    /// Grant the same live, account-scoped set at admission and at launch.
    pub(super) async fn for_agent(
        state: &AppState,
        directory: &Directory,
        agent: &AgentManifest,
        policy: &resource_access::Policy,
    ) -> Result<Self, ServerError> {
        let mut overrides = state.store.plugin_overrides(&agent.id).await?;
        for binding in &agent.mcp_servers.items {
            let id = &binding.reference;
            if state.plugin_access(policy, agent, id).access_mode == resource_access::Mode::Disabled
            {
                overrides.insert(id.clone(), false);
            }
        }
        Self::resolve(&state.scope, directory, agent, &overrides)
    }

    pub(super) fn resolve(
        scope: &accounts::AccountScope,
        directory: &Directory,
        agent: &AgentManifest,
        overrides: &BTreeMap<String, bool>,
    ) -> Result<Self, ServerError> {
        let mut env = Environment::masked(directory);
        let mut managed = false;
        let mut servers = Vec::new();
        for binding in &agent.mcp_servers.items {
            let Some(plugin) = directory.set().mcp_catalog(&binding.reference) else {
                continue;
            };
            if plugin.transport.as_deref() != Some(REMOTE_TRANSPORT) {
                continue;
            }
            managed = true;
            if !plugin_capability::effective_enabled(overrides, binding.enabled, &plugin.id)
                || !plugin_capability::transport_supported(agent, plugin)
            {
                continue;
            }
            let endpoint = plugin
                .extra
                .get("endpoint")
                .and_then(Value::as_str)
                .and_then(parse_endpoint)
                .ok_or_else(|| {
                    ServerError::InvalidRequest(format!(
                        "plugin {} needs an HTTP(S) endpoint",
                        plugin.id
                    ))
                })?;
            let token_env = if let Some(variable) = plugin.extra.get("token_env") {
                let variable = variable
                    .as_str()
                    .filter(|name| valid_token_env(name))
                    .ok_or_else(|| {
                        ServerError::InvalidRequest(format!(
                            "plugin {} has an invalid token_env",
                            plugin.id
                        ))
                    })?;
                // The ACP HTTP path forwards the literal token value into
                // `session/new` headers. Reject reserved CueMesh service
                // credentials here so agents cannot receive the instance-wide
                // owner token through a plugin binding, matching the withheld
                // boundary enforced by agent_env for spawned processes.
                if crate::agent_env::withheld(variable) {
                    return Err(ServerError::InvalidRequest(format!(
                        "plugin {} cannot forward CueMesh service credential {variable} to agents",
                        plugin.id
                    )));
                }
                let transport_safe =
                    endpoint.scheme() == "https" || is_literal_loopback_http(&endpoint);
                if !transport_safe {
                    return Err(ServerError::InvalidRequest(format!(
                        "plugin {} requires HTTPS or literal loopback HTTP",
                        plugin.id
                    )));
                }
                let Some(key) = env.grant(scope, variable) else {
                    // The account lacks a credential. Never downgrade this binding
                    // to unauthenticated HTTP or fall back to another user's key.
                    continue;
                };
                Some(key)
            } else {
                None
            };
            servers.push(ResolvedRemoteMcp {
                id: plugin.id.clone(),
                url: endpoint.as_str().to_string(),
                token_env,
            });
        }
        Ok(Self {
            managed,
            servers,
            env,
        })
    }

    pub(super) fn claude_config(&self) -> Option<String> {
        let mut config = Map::new();
        for entry in &self.servers {
            let mut server = json!({ "type": "http", "url": entry.url });
            if let Some(variable) = &entry.token_env {
                // Claude Code expands the reference from its environment. Its argument
                // list contains only the variable name.
                server["headers"] = json!({ "Authorization": format!("Bearer ${{{variable}}}") });
            }
            config.insert(entry.id.clone(), server);
        }
        self.managed
            .then(|| json!({ "mcpServers": config }).to_string())
    }

    /// Projects enabled `streamable-http` MCP bindings onto `codex app-server -c` config overrides
    /// so Codex sessions receive `sidebar-browser` and `dcc-mcp-gateway` without editing `~/.codex/config.toml`.
    pub(super) fn codex_config_args(&self) -> Result<Vec<String>, ServerError> {
        let mut used_keys = std::collections::BTreeMap::<String, usize>::new();
        let mut args = Vec::new();
        for entry in &self.servers {
            // An ID such as `...` sanitizes to an empty string. Fall back to a
            // deterministic, nonempty key derived from the full ID so an enabled
            // server is never silently dropped from the Codex configuration.
            let base_key = sanitize_codex_toml_key(&entry.id).unwrap_or_else(|| {
                format!(
                    "server_{}",
                    &hex::encode(Sha256::digest(entry.id.as_bytes()))[..16]
                )
            });
            // Distinct catalog IDs can sanitize to the same TOML key (e.g. `a.b`
            // and `ab`). Append a short digest of the full ID on collision so both
            // bindings remain distinct and stable across restarts; IDs with no
            // collision keep their original key (e.g. `sidebar-browser`).
            let count = used_keys.entry(base_key.clone()).or_insert(0);
            let key = if *count == 0 {
                base_key.clone()
            } else {
                let digest = hex::encode(Sha256::digest(entry.id.as_bytes()));
                format!("{base_key}_{}", &digest[..8])
            };
            *count += 1;
            let url_toml = serde_json::to_string(&entry.url)?;
            args.push("-c".to_string());
            args.push(format!("mcp_servers.{key}.url={url_toml}"));
            args.push("-c".to_string());
            args.push(format!("mcp_servers.{key}.enabled=true"));
            if let Some(variable) = &entry.token_env {
                let env_toml = serde_json::to_string(variable)?;
                args.push("-c".to_string());
                args.push(format!("mcp_servers.{key}.bearer_token_env_var={env_toml}"));
            }
        }
        Ok(args)
    }

    /// Projects enabled `streamable-http` MCP bindings onto ACP `session/new` `mcpServers` entries
    /// for STDIO ACP runtimes that declare `agentCapabilities.mcpCapabilities.http == true`.
    pub(super) fn acp_http_servers(&self) -> Result<Vec<Value>, ServerError> {
        let mut out = Vec::new();
        for entry in &self.servers {
            let mut obj = json!({
                "type": "http",
                "name": entry.id,
                "url": entry.url,
                // ACP v1 requires `headers` on HTTP server entries; an empty array
                // is valid for unauthenticated bindings and is replaced below when
                // a bearer token is available.
                "headers": [],
            });
            if let Some(variable) = &entry.token_env {
                let token = self.env.bearer(variable).ok_or(ServerError::Forbidden)?;
                obj["headers"] = json!([{
                    "name": "Authorization",
                    "value": format!("Bearer {token}")
                }]);
            }
            out.push(obj);
        }
        Ok(out)
    }
}

fn sanitize_codex_toml_key(id: &str) -> Option<String> {
    let clean: String = id
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '-' || *ch == '_')
        .collect();
    (!clean.is_empty()).then_some(clean)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn projection(
        directory: &Directory,
        agent: &AgentManifest,
        overrides: &BTreeMap<String, bool>,
    ) -> Result<Projection, ServerError> {
        let scope = accounts::AccountScope::new_root(
            Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap()),
            Uuid::new_v4(),
            accounts::DEFAULT_ACCOUNT_ID,
        );
        Projection::resolve(&scope, directory, agent, overrides)
    }

    #[test]
    fn registry_only_projects_active_streamable_https_servers() {
        let mut credential_url = Url::parse("https://example.com/mcp").unwrap();
        credential_url.set_username("fixture-user").unwrap();
        credential_url
            .set_password(Some("fixture-password"))
            .unwrap();
        let mut entry = json!({
            "_meta": {"io.modelcontextprotocol.registry/official": {"status": "active"}},
            "server": {
                "name": "example.com/test", "version": "1.0.0",
                "remotes": [
                    {"type": "sse", "url": "https://example.com/sse"},
                    {"type": "streamable-http", "url": credential_url.as_str()},
                    {"type": "streamable-http", "url": "https://example.com/mcp",
                        "headers": [{"name": "Authorization", "value": "placeholder"}]}
                ]
            }
        });
        let plugin = registry_entry(&entry).unwrap();
        assert_eq!(plugin["remotes"].as_array().unwrap().len(), 1);
        assert_eq!(plugin["remotes"][0]["host"], "example.com");
        assert_eq!(
            plugin["remotes"][0]["declared_headers"],
            json!(["Authorization"])
        );
        assert!(!plugin.to_string().contains("placeholder"));
        *entry.pointer_mut(OFFICIAL_METADATA).unwrap() = json!("deprecated");
        assert!(registry_entry(&entry).is_none());
    }

    #[test]
    fn claude_mount_uses_effective_agent_preference() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: documentation
      transport: streamable-http
      endpoint: https://example.com/mcp
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{ ref: documentation, enabled: false }]
  - id: unbound
    type: claude
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let overrides = BTreeMap::from([("documentation".into(), true)]);
        let selected = directory.agent("selected").unwrap();
        let defaults = BTreeMap::new();
        assert_eq!(
            projection(&directory, selected, &defaults)
                .map(|p| p.claude_config())
                .unwrap()
                .as_deref(),
            Some(r#"{"mcpServers":{}}"#)
        );
        let enabled: Value = serde_json::from_str(
            &projection(&directory, selected, &overrides)
                .map(|p| p.claude_config())
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            enabled["mcpServers"]["documentation"]["url"],
            "https://example.com/mcp"
        );
        assert!(
            projection(&directory, directory.agent("unbound").unwrap(), &overrides)
                .map(|p| p.claude_config())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn claude_mount_allows_token_env_on_literal_loopback_http_and_rejects_non_loopback_http() {
        let env_var = "CUEMESH_TEST_LOOPBACK_MCP_TOKEN";
        unsafe {
            std::env::set_var(env_var, "ephemeral-secret-token");
        }

        let build_dir = |endpoint: &str| {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("team.cuemesh.yaml"),
                format!(
                    r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: sidebar-browser
      transport: streamable-http
      endpoint: {endpoint}
      token_env: {env_var}
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{{ ref: sidebar-browser, enabled: true }}]
"#
                ),
            )
            .unwrap();
            let directory =
                Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
            (dir, directory)
        };

        let overrides = BTreeMap::new();
        for ok_endpoint in [
            "http://127.0.0.1:45123/mcp",
            "http://[::1]:45123/mcp",
            "https://example.com/mcp",
        ] {
            let (_dir, directory) = build_dir(ok_endpoint);
            let selected = directory.agent("selected").unwrap();
            let rendered: Value = serde_json::from_str(
                &projection(&directory, selected, &overrides)
                    .map(|p| p.claude_config())
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                rendered["mcpServers"]["sidebar-browser"]["url"],
                ok_endpoint
            );
            assert_eq!(
                rendered["mcpServers"]["sidebar-browser"]["headers"]["Authorization"],
                format!("Bearer ${{{env_var}}}")
            );
        }

        for rejected_endpoint in [
            "http://localhost:45123/mcp",
            "http://example.com/mcp",
            "http://192.168.1.10:45123/mcp",
        ] {
            let (_dir, directory) = build_dir(rejected_endpoint);
            let selected = directory.agent("selected").unwrap();
            assert!(
                projection(&directory, selected, &overrides)
                    .map(|p| p.claude_config())
                    .is_err(),
                "{rejected_endpoint} must be rejected for token_env bearer auth"
            );
        }

        let (_dir, directory) = build_dir("http://127.0.0.1:45123/mcp");
        let selected = directory.agent("selected").unwrap();
        let codex_args = projection(&directory, selected, &overrides)
            .and_then(|p| p.codex_config_args())
            .unwrap();
        assert!(codex_args.contains(
            &"mcp_servers.sidebar-browser.url=\"http://127.0.0.1:45123/mcp\"".to_string()
        ));
        assert!(codex_args.contains(&"mcp_servers.sidebar-browser.enabled=true".to_string()));
        assert!(codex_args.contains(&format!(
            "mcp_servers.sidebar-browser.bearer_token_env_var=\"{env_var}\""
        )));

        let acp_servers = projection(&directory, selected, &overrides)
            .and_then(|p| p.acp_http_servers())
            .unwrap();
        assert_eq!(acp_servers.len(), 1);
        assert_eq!(acp_servers[0]["name"], "sidebar-browser");
        assert_eq!(acp_servers[0]["url"], "http://127.0.0.1:45123/mcp");
        assert_eq!(
            acp_servers[0]["headers"][0]["value"],
            "Bearer ephemeral-secret-token"
        );

        unsafe {
            std::env::remove_var(env_var);
        }
    }

    #[test]
    fn acp_http_servers_include_empty_headers_without_bearer_token() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: open-server
      transport: streamable-http
      endpoint: https://example.com/mcp
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{ ref: open-server, enabled: true }]
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let selected = directory.agent("selected").unwrap();
        let servers = projection(&directory, selected, &BTreeMap::new())
            .and_then(|p| p.acp_http_servers())
            .unwrap();
        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0]["headers"], json!([]));
    }

    #[test]
    fn token_env_rejects_reserved_service_credentials() {
        let env_var = "CUEMESH_TOKEN";
        unsafe {
            std::env::set_var(env_var, "instance-wide-owner-token");
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            format!(
                r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: sidebar-browser
      transport: streamable-http
      endpoint: http://127.0.0.1:45123/mcp
      token_env: {env_var}
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{{ ref: sidebar-browser, enabled: true }}]
"#
            ),
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let selected = directory.agent("selected").unwrap();
        let overrides = BTreeMap::new();

        // Every projection that consumes the token must refuse the reserved
        // name before reading its value, so ACP cannot hand the owner token
        // to an agent through session/new headers.
        assert!(
            projection(&directory, selected, &overrides)
                .map(|p| p.claude_config())
                .is_err(),
            "reserved service credentials must be rejected as token_env"
        );
        assert!(projection(&directory, selected, &overrides)
            .and_then(|p| p.codex_config_args())
            .is_err());
        assert!(projection(&directory, selected, &overrides)
            .and_then(|p| p.acp_http_servers())
            .is_err());

        unsafe {
            std::env::remove_var(env_var);
        }
    }

    #[test]
    fn codex_config_args_keeps_empty_sanitized_ids_without_dropping_them() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: '...'
      transport: streamable-http
      endpoint: https://example.com/mcp
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{ ref: '...', enabled: true }]
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let selected = directory.agent("selected").unwrap();
        let args = projection(&directory, selected, &BTreeMap::new())
            .and_then(|p| p.codex_config_args())
            .unwrap();
        let urls: Vec<&String> = args.iter().filter(|a| a.contains(".url=")).collect();
        assert_eq!(
            urls.len(),
            1,
            "an enabled server with an empty sanitized key must not be dropped"
        );
        let key = urls[0].split(".url=").next().unwrap();
        assert!(
            key.starts_with("mcp_servers.server_") && key.len() > "mcp_servers.server_".len(),
            "the fallback key must be deterministic and nonempty: {key}"
        );
    }

    #[test]
    fn codex_config_args_keeps_colliding_ids_distinct() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: a.b
      transport: streamable-http
      endpoint: https://example.com/first
    - id: ab
      transport: streamable-http
      endpoint: https://example.com/second
agents:
  - id: selected
    type: claude
    mcpServers:
      items:
        - { ref: 'a.b', enabled: true }
        - { ref: ab, enabled: true }
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let selected = directory.agent("selected").unwrap();
        let args = projection(&directory, selected, &BTreeMap::new())
            .and_then(|p| p.codex_config_args())
            .unwrap();
        let urls: Vec<&String> = args.iter().filter(|a| a.contains(".url=")).collect();
        assert_eq!(
            urls.len(),
            2,
            "both colliding IDs must produce their own config key"
        );
        assert_ne!(
            urls[0].split(".url=").next(),
            urls[1].split(".url=").next(),
            "the two mcp_servers keys must differ"
        );
    }

    #[test]
    fn classify_plugin_diagnostic_covers_disabled_failed_and_ready() {
        use crate::plugin_capability::EffectiveCapability;

        let (readiness, reason, remediation) =
            classify_plugin_diagnostic(EffectiveCapability::Disabled, true, true, false);
        assert_eq!(readiness, "disabled");
        assert!(reason.unwrap().starts_with("disabled:"));
        assert!(remediation.is_some());

        let (readiness, reason, remediation) =
            classify_plugin_diagnostic(EffectiveCapability::Declared, true, false, false);
        assert_eq!(readiness, "failed");
        assert!(reason.unwrap().starts_with("missing_dependency:"));
        assert!(remediation.is_some());

        let (readiness, reason, remediation) =
            classify_plugin_diagnostic(EffectiveCapability::Callable, true, true, false);
        assert_eq!(readiness, "ready");
        assert!(reason.is_none());
        assert!(remediation.is_none());

        let (readiness, reason, remediation) =
            classify_plugin_diagnostic(EffectiveCapability::Authorized, true, true, true);
        assert_eq!(readiness, "offline_host");
        assert!(reason.unwrap().starts_with("offline_host:"));
        assert!(remediation.is_some());

        let (readiness, reason, remediation) =
            classify_plugin_diagnostic(EffectiveCapability::Unsupported, false, true, false);
        assert_eq!(readiness, "unavailable");
        assert!(reason.unwrap().starts_with("denied_access:"));
        assert!(remediation.is_some());
    }

    #[tokio::test]
    async fn query_plugin_availability_evaluates_catalog_and_installed_entries() {
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let manifests = dir.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "plugin-test"},
                "catalogs": {
                    "mcpServers": [
                        {
                            "id": "disabled-plugin",
                            "transport": "streamable-http",
                            "workspace": "proj-a",
                            "endpoint": "https://plugins.example.com/disabled"
                        },
                        {
                            "id": "broken-plugin",
                            "transport": "streamable-http",
                            "workspace": "proj-a"
                        },
                        {
                            "id": "ok-plugin",
                            "transport": "streamable-http",
                            "workspace": "proj-a",
                            "endpoint": "https://plugins.example.com/ok"
                        },
                        {
                            "id": "other-proj",
                            "transport": "streamable-http",
                            "workspace": "proj-b",
                            "endpoint": "https://plugins.example.com/other"
                        }
                    ]
                },
                "agents": [{
                    "id": "buddy",
                    "type": "generic",
                    "entrypoints": {"acp": {"command": ["echo"]}},
                    "mcpServers": {
                        "items": [
                            {"ref": "disabled-plugin", "enabled": false},
                            {"ref": "broken-plugin", "enabled": true},
                            {"ref": "ok-plugin", "enabled": true},
                            {"ref": "other-proj", "enabled": true}
                        ]
                    }
                }]
            }))
            .unwrap(),
        )
        .unwrap();

        let directory = Directory::new(ManifestSet::load(&manifests).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);

        // Seed installed plugins: one disabled catalog entry and one uncataloged valid entry.
        let (revision, _) = state.store.settings(INSTALLED_KEY).await.unwrap();
        state
            .store
            .merge_settings(
                INSTALLED_KEY,
                revision,
                json!({
                    "disabled-plugin": {
                        "id": "disabled-plugin",
                        "version": "1.0.0",
                        "endpoint": "https://plugins.example.com/disabled"
                    },
                    "uncataloged-plugin": {
                        "id": "uncataloged-plugin",
                        "version": "2.0.0",
                        "endpoint": "https://plugins.example.com/uncataloged"
                    }
                }),
            )
            .await
            .unwrap();

        let before_installed = installed_map(&state).await.unwrap();
        let before_overrides = state.store.plugin_overrides("buddy").await.unwrap();

        // Full inventory (no project/host filter, includeDisabled = true).
        let full = query_plugin_availability(&state, "buddy", None, None, true)
            .await
            .unwrap();
        assert_eq!(full["readOnly"], true);
        let plugins = full["plugins"].as_array().unwrap();
        let by_id = |id: &str| plugins.iter().find(|p| p["id"] == id).unwrap();

        assert_eq!(by_id("disabled-plugin")["readiness"], "disabled");
        assert_eq!(by_id("disabled-plugin")["installed"], true);
        assert_eq!(by_id("disabled-plugin")["bound"], true);
        assert_eq!(by_id("broken-plugin")["readiness"], "failed");
        assert!(by_id("broken-plugin")["reason"]
            .as_str()
            .unwrap()
            .starts_with("missing_dependency:"));
        assert_eq!(by_id("ok-plugin")["readiness"], "authorized");
        assert_eq!(by_id("ok-plugin")["bound"], true);
        assert_eq!(by_id("uncataloged-plugin")["readiness"], "disabled");
        assert_eq!(by_id("uncataloged-plugin")["bound"], false);
        assert_eq!(by_id("uncataloged-plugin")["enabled"], false);
        assert_eq!(by_id("uncataloged-plugin")["version"], "2.0.0");
        assert!(by_id("uncataloged-plugin")["reason"]
            .as_str()
            .unwrap()
            .contains("not bound"));

        // Offline host marks connectable bound entries offline_host and counts them separately from failed.
        let offline = query_plugin_availability(&state, "buddy", None, Some("maya"), true)
            .await
            .unwrap();
        assert_eq!(offline["hostOffline"], true);
        assert_eq!(offline["hostStatus"], "offline");
        assert_eq!(offline["hostSnapshotStale"], false);
        assert_eq!(offline["summary"]["offlineHost"], 2);
        assert_eq!(offline["summary"]["failed"], 1);
        assert_eq!(offline["summary"]["disabled"], 2);
        let offline_ok = offline["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["id"] == "ok-plugin")
            .unwrap();
        assert_eq!(offline_ok["readiness"], "offline_host");

        // Project filter + includeDisabled = false keeps only enabled proj-a entries.
        let filtered = query_plugin_availability(&state, "buddy", Some("proj-a"), None, false)
            .await
            .unwrap();
        let ids: Vec<&str> = filtered["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["broken-plugin", "ok-plugin"]);

        // Read-only query must not mutate installed registry or overrides.
        let after_installed = installed_map(&state).await.unwrap();
        let after_overrides = state.store.plugin_overrides("buddy").await.unwrap();
        assert_eq!(before_installed.len(), after_installed.len());
        assert_eq!(before_overrides, after_overrides);
    }

    #[tokio::test]
    async fn query_plugin_availability_resolves_custom_agent_inheritance() {
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let manifests = dir.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "custom-plugin-test"},
                "catalogs": {
                    "mcpServers": [
                        {
                            "id": "tpl-plugin",
                            "transport": "streamable-http",
                            "endpoint": "https://plugins.example.com/tpl"
                        }
                    ]
                },
                "agents": [{
                    "id": "buddy-tpl",
                    "type": "generic",
                    "capabilities": {"acp": "supported"},
                    "entrypoints": {"acp": {"command": ["echo"]}},
                    "mcpServers": {
                        "items": [
                            {"ref": "tpl-plugin"}
                        ]
                    }
                }]
            }))
            .unwrap(),
        )
        .unwrap();

        let directory = Directory::new(ManifestSet::load(&manifests).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        store
            .merge_settings(
                "custom-agents",
                0,
                json!({
                    "custom-my-buddy": {
                        "template_id": "buddy-tpl",
                        "name": "My Buddy"
                    }
                }),
            )
            .await
            .unwrap();
        let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);

        let res = query_plugin_availability(&state, "custom-my-buddy", None, None, true)
            .await
            .unwrap();
        let plugin = res["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["id"] == "tpl-plugin")
            .unwrap();
        assert_eq!(plugin["bound"], true);
        assert_eq!(plugin["enabled"], true);
        assert_eq!(plugin["readiness"], "authorized");
    }

    #[tokio::test]
    async fn query_plugin_availability_marks_disconnected_host_snapshot_unknown() {
        use crate::surface_bridge::{SurfaceDccInfo, SurfaceSnapshot};
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let manifests = dir.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "snapshot-test"},
                "catalogs": {
                    "mcpServers": [
                        {
                            "id": "ok-plugin",
                            "transport": "streamable-http",
                            "endpoint": "https://plugins.example.com/ok"
                        }
                    ]
                },
                "agents": [{
                    "id": "buddy",
                    "type": "generic",
                    "entrypoints": {"acp": {"command": ["echo"]}},
                    "mcpServers": {
                        "items": [
                            {"ref": "ok-plugin", "enabled": true}
                        ]
                    }
                }]
            }))
            .unwrap(),
        )
        .unwrap();

        let directory = Directory::new(ManifestSet::load(&manifests).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);

        state
            .surface_bridge
            .update_snapshot(SurfaceSnapshot {
                online_dccs: vec![SurfaceDccInfo {
                    id: "maya-1".into(),
                    dcc_app: "maya".into(),
                    name: "Maya".into(),
                    scene: None,
                    port: None,
                }],
                ..Default::default()
            })
            .await;

        // Connected Desktop subscriber + fresh snapshot reports host online.
        let sub = state.surface_bridge.subscribe();
        let online = query_plugin_availability(&state, "buddy", None, Some("maya"), true)
            .await
            .unwrap();
        assert_eq!(online["hostStatus"], "online");
        assert_eq!(online["hostOffline"], false);
        assert_eq!(online["hostSnapshotStale"], false);
        assert_eq!(online["plugins"][0]["readiness"], "authorized");

        // After Desktop disconnects, the cached snapshot must be treated as unknown/stale.
        drop(sub);
        let stale = query_plugin_availability(&state, "buddy", None, Some("maya"), true)
            .await
            .unwrap();
        assert_eq!(stale["hostStatus"], "unknown");
        assert_eq!(stale["hostSnapshotStale"], true);
        assert_eq!(stale["summary"]["unknownHost"], 1);
        assert_eq!(stale["plugins"][0]["readiness"], "unknown_host");
    }
}

const HOST_SNAPSHOT_MAX_AGE_SECS: i64 = 120;

fn host_snapshot_is_stale(updated_at: &str, subscribers: usize) -> bool {
    if subscribers == 0 {
        return true;
    }
    let Ok(ts) = chrono::DateTime::parse_from_rfc3339(updated_at) else {
        return true;
    };
    let age = chrono::Utc::now()
        .signed_duration_since(ts.with_timezone(&chrono::Utc))
        .num_seconds();
    age > HOST_SNAPSHOT_MAX_AGE_SECS
}

/// Sanitized readiness and diagnostic classification for a single plugin entry.
pub(super) fn classify_plugin_diagnostic(
    capability: crate::plugin_capability::EffectiveCapability,
    transport_supported: bool,
    connectable: bool,
    host_offline: bool,
) -> (&'static str, Option<&'static str>, Option<&'static str>) {
    use crate::plugin_capability::EffectiveCapability;
    match capability {
        EffectiveCapability::Unsupported => {
            if !transport_supported {
                (
                    "unavailable",
                    Some("denied_access: agent does not support MCP or plugin transport is unsupported"),
                    Some("Use an agent with MCP support and a streamable-http plugin binding."),
                )
            } else {
                (
                    "unavailable",
                    Some("unavailable: plugin is not supported in this runtime"),
                    Some("Check the plugin manifest transport and agent capabilities."),
                )
            }
        }
        EffectiveCapability::Disabled => (
            "disabled",
            Some("disabled: plugin is installed or declared but disabled for this agent"),
            Some("Enable the plugin for this agent in the Plugins view before using it."),
        ),
        EffectiveCapability::Declared => {
            if !connectable {
                (
                    "failed",
                    Some("missing_dependency: plugin endpoint or required credential is missing or invalid"),
                    Some("Configure a valid HTTPS endpoint and required credentials in plugin settings."),
                )
            } else {
                (
                    "failed",
                    Some("failed: plugin is declared but not connectable from this host"),
                    Some("Verify the plugin endpoint configuration and network reachability."),
                )
            }
        }
        EffectiveCapability::Authorized if host_offline => (
            "offline_host",
            Some("offline_host: requested host is currently offline"),
            Some("Start or reconnect the target host application and retry inspection."),
        ),
        EffectiveCapability::Authorized => ("authorized", None, None),
        EffectiveCapability::Callable if host_offline => (
            "offline_host",
            Some("offline_host: requested host is currently offline"),
            Some("Start or reconnect the target host application and retry inspection."),
        ),
        EffectiveCapability::Callable => ("ready", None, None),
    }
}

/// Read-only projection of effective plugin availability and diagnostics for an
/// agent, optional project, and optional host. Never installs or activates plugins.
pub(super) async fn query_plugin_availability(
    state: &AppState,
    agent_id: &str,
    project: Option<&str>,
    host: Option<&str>,
    include_disabled: bool,
) -> Result<Value, ServerError> {
    let installed = installed_map(state).await?;
    let directory = custom_agents::for_agent(state, agent_id).await?;
    let overrides = state.store.plugin_overrides(agent_id).await?;
    let agent = directory.agent(agent_id).ok();
    let snap = state.surface_bridge.snapshot().await;
    let subscribers = state.surface_bridge.subscriber_count();

    let project_filter = project.map(str::trim).filter(|s| !s.is_empty());
    let host_filter = host.map(str::trim).filter(|s| !s.is_empty());
    let (host_status, host_offline, host_snapshot_stale, host_snapshot_updated_at) =
        match host_filter {
            None => (None, false, false, None),
            Some(target) => match &snap {
                None => (Some("offline"), true, false, None),
                Some(s) if host_snapshot_is_stale(&s.updated_at, subscribers) => {
                    (Some("unknown"), false, true, Some(s.updated_at.clone()))
                }
                Some(s) => {
                    let online = s.online_dccs.iter().any(|d| {
                        d.dcc_app.eq_ignore_ascii_case(target)
                            || d.id.eq_ignore_ascii_case(target)
                            || d.name.eq_ignore_ascii_case(target)
                    });
                    if online {
                        (Some("online"), false, false, Some(s.updated_at.clone()))
                    } else {
                        (Some("offline"), true, false, Some(s.updated_at.clone()))
                    }
                }
            },
        };

    let policy = state.policy()?;
    let mut entries = Vec::new();
    let mut ready_count = 0usize;
    let mut authorized_count = 0usize;
    let mut disabled_count = 0usize;
    let mut failed_count = 0usize;
    let mut offline_host_count = 0usize;
    let mut unknown_host_count = 0usize;
    let mut unavailable_count = 0usize;

    for entry in &directory.set().team.catalogs.mcp_servers {
        let entry_project = entry.workspace.as_deref().or_else(|| {
            entry
                .extra
                .get("workspace")
                .or_else(|| entry.extra.get("project"))
                .and_then(Value::as_str)
        });
        if let Some(target_project) = project_filter {
            let matches = entry_project.is_some_and(|w| w.eq_ignore_ascii_case(target_project));
            if !matches {
                continue;
            }
        }
        let is_installed = installed.contains_key(&entry.id);
        let version = installed
            .get(&entry.id)
            .map(|p| p.version.clone())
            .or_else(|| {
                entry
                    .extra
                    .get("version")
                    .and_then(Value::as_str)
                    .map(String::from)
            });

        let binding =
            agent.and_then(|a| a.mcp_servers.items.iter().find(|b| b.reference == entry.id));
        let is_bound = binding.is_some();

        use crate::plugin_capability::{effective_capability_for, EffectiveCapability};
        let ceiling = agent.map_or_else(
            || policy.mcp(&entry.id),
            |agent| state.plugin_access(&policy, agent, &entry.id),
        );
        let (enabled, cap) = match (agent, binding) {
            (Some(agent), Some(binding)) => {
                effective_capability_for(state, agent, binding, entry, &overrides, &ceiling).await
            }
            _ => (false, EffectiveCapability::Disabled),
        };
        let access = ceiling.clone().binding(&entry.id, enabled);
        let transport_supported = cap != EffectiveCapability::Unsupported;
        let connectable = matches!(
            cap,
            EffectiveCapability::Authorized | EffectiveCapability::Callable
        );
        let (mut readiness, mut reason, mut remediation) =
            classify_plugin_diagnostic(cap, transport_supported, connectable, host_offline);

        if ceiling.access_mode == resource_access::Mode::Disabled {
            reason = Some("disabled: resource access policy blocks this binding");
            remediation = Some("Ask the operator to review the resource policy before retrying.");
        } else if cap == crate::plugin_capability::EffectiveCapability::Disabled && !is_bound {
            reason = Some("disabled: plugin is installed or declared but not bound to this agent");
            remediation =
                Some("Bind this plugin to the agent in its configuration before enabling it.");
        } else if host_snapshot_stale
            && matches!(
                cap,
                crate::plugin_capability::EffectiveCapability::Authorized
                    | crate::plugin_capability::EffectiveCapability::Callable
            )
        {
            readiness = "unknown_host";
            reason = Some("unknown_host: Desktop snapshot is stale or disconnected; target host status is unknown");
            remediation = Some("Reconnect DCC Buddy Desktop to refresh live host availability and retry inspection.");
        }

        if !include_disabled && !enabled {
            continue;
        }
        match readiness {
            "ready" => ready_count += 1,
            "authorized" => authorized_count += 1,
            "disabled" => disabled_count += 1,
            "offline_host" => offline_host_count += 1,
            "unknown_host" => unknown_host_count += 1,
            "failed" => failed_count += 1,
            _ => unavailable_count += 1,
        }

        entries.push(json!({
            "id": entry.id,
            "name": entry.name.as_deref().unwrap_or(&entry.id),
            "version": version,
            "source": entry.source.as_deref().unwrap_or(if is_installed { "installed" } else { "catalog" }),
            "transport": entry.transport,
            "agentId": agent_id,
            "project": entry_project,
            "host": host_filter,
            "installed": is_installed,
            "bound": is_bound,
            "access_mode": access.access_mode,
            "access_source": access.access_source,
            "enabled": enabled,
            "capability": cap,
            "readiness": readiness,
            "reason": reason,
            "remediation": remediation,
        }));
    }

    Ok(json!({
        "agentId": agent_id,
        "project": project_filter,
        "host": host_filter,
        "hostStatus": host_status,
        "hostOffline": host_offline,
        "hostSnapshotStale": host_snapshot_stale,
        "hostSnapshotUpdatedAt": host_snapshot_updated_at,
        "readOnly": true,
        "summary": {
            "total": entries.len(),
            "ready": ready_count,
            "authorized": authorized_count,
            "disabled": disabled_count,
            "failed": failed_count,
            "offlineHost": offline_host_count,
            "unknownHost": unknown_host_count,
            "unavailable": unavailable_count,
        },
        "plugins": entries,
    }))
}
