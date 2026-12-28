use super::*;
use cuemesh_manifest::{AgentManifest, McpCatalogEntry};
use reqwest::Url;
use std::time::Instant;

const MIME: &str = "text/html;profile=mcp-app";
const VERSION: &str = "2025-11-25";
const SUPPORTED_VERSIONS: &[&str] = &["2026-07-28", VERSION, "2025-06-18", "2025-03-26"];
const MAX_REPLY: usize = 2 * 1024 * 1024;
const APP_LIFETIME: Duration = Duration::from_secs(20 * 60);

pub(super) fn routes(state: AppState) -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/sessions/{id}/mcp-apps",
            get(list_servers).post(open),
        )
        .route(
            "/api/v1/sessions/{id}/mcp-apps/servers/{server}",
            get(list_tools),
        )
        .route(
            "/api/v1/sessions/{id}/mcp-apps/{app}/resource",
            get(read_resource),
        )
        .route(
            "/api/v1/sessions/{id}/mcp-apps/{app}/tools/call",
            post(call),
        )
        .route_layer(middleware::from_fn_with_state(state, request_policy))
}

async fn request_policy(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if state.token.is_none()
        && !web_chat::same_origin(request.headers())
        && (request.headers().contains_key(header::ORIGIN)
            || request
                .headers()
                .get("sec-fetch-site")
                .is_some_and(|site| site == "cross-site"))
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("static header"),
    );
    response
}

#[derive(Default)]
pub(super) struct Apps(Mutex<Registry>);

#[derive(Default)]
struct Registry {
    entries: HashMap<String, OpenApp>,
    // A provider response can arrive after disable and even after re-enable.
    // Fence only the revoked binding, not calls made by other agents.
    revisions: HashMap<(String, String), u64>,
}

impl Registry {
    fn revision(&self, server: &Server) -> u64 {
        self.revisions
            .get(&(server.agent.clone(), server.id.clone()))
            .copied()
            .unwrap_or_default()
    }
}

impl Apps {
    pub(super) async fn revision(&self, agent: &str, plugin: &str) -> u64 {
        self.0
            .lock()
            .await
            .revisions
            .get(&(agent.into(), plugin.into()))
            .copied()
            .unwrap_or_default()
    }

    pub(super) async fn revoke(&self, agent: &str, plugin: &str) {
        let mut registry = self.0.lock().await;
        *registry
            .revisions
            .entry((agent.into(), plugin.into()))
            .or_default() += 1;
        registry.entries.retain(|_, app| {
            let server = &app.connection.server;
            server.agent != agent || server.id != plugin
        });
    }

    /// Opening an app requires a successful tools/call. Reuse the same bounded,
    /// expiring records as evidence instead of keeping a permanent success bit.
    pub(super) async fn observed(&self, agent: &str, id: &str, current: Option<&Server>) -> bool {
        let mut found = false;
        self.0.lock().await.entries.retain(|_, app| {
            if app.created.elapsed() >= APP_LIFETIME {
                return false;
            }
            let server = &app.connection.server;
            if server.agent != agent || server.id != id {
                return true;
            }
            let matches = Some(server) == current;
            found |= matches;
            matches
        });
        found
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Server {
    agent: String,
    id: String,
    name: String,
    endpoint: Url,
    token: Option<String>,
}

impl Server {
    pub(super) fn configured(
        state: &AppState,
        agent: &str,
        entry: &McpCatalogEntry,
    ) -> Option<Self> {
        if entry.transport.as_deref() != Some("streamable-http") {
            return None;
        }
        let endpoint = Url::parse(entry.extra.get("endpoint")?.as_str()?).ok()?;
        let loopback = matches!(
            endpoint.host_str(),
            Some("localhost" | "127.0.0.1" | "[::1]")
        );
        if !(endpoint.scheme() == "https" || endpoint.scheme() == "http" && loopback)
            || !endpoint.has_host()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return None;
        }
        let token = match entry.extra.get("token_env") {
            None => None,
            Some(variable) => {
                let variable = variable.as_str()?;
                if endpoint.scheme() != "https" && !plugins::is_literal_loopback_http(&endpoint) {
                    return None;
                }
                Some(plugins::resolve_token(&state.scope, variable)?)
            }
        };
        Some(Self {
            agent: agent.to_owned(),
            id: entry.id.clone(),
            name: entry.name.clone().unwrap_or_else(|| entry.id.clone()),
            endpoint,
            token,
        })
    }
}

#[derive(Clone)]
struct Connection {
    client: reqwest::Client,
    server: Server,
    session: Option<String>,
    version: String,
}

fn upstream(detail: &str) -> ServerError {
    ServerError::BadGateway(format!("MCP Apps upstream: {detail}"))
}

fn rpc_result(message: Value, id: &str) -> Option<Result<Value, ServerError>> {
    if message["jsonrpc"] != "2.0" || message["id"].as_str() != Some(id) {
        return None;
    }
    Some(if message.get("error").is_some() {
        Err(upstream("RPC request failed"))
    } else {
        message
            .get("result")
            .cloned()
            .ok_or_else(|| upstream("RPC result missing"))
    })
}

#[derive(Default)]
struct SseEvents {
    line_start: usize,
    event_start: usize,
    scanned: usize,
}

impl SseEvents {
    fn result(&mut self, buffer: &[u8], id: &str) -> Option<Result<Value, ServerError>> {
        for end in self.scanned..buffer.len() {
            if buffer[end] != b'\n' {
                continue;
            }
            let line = &buffer[self.line_start..end];
            self.line_start = end + 1;
            if line.is_empty() || line == b"\r" {
                let start = self.event_start;
                self.event_start = end + 1;
                let Ok(event) = std::str::from_utf8(&buffer[start..end]) else {
                    continue;
                };
                let data = event
                    .lines()
                    .filter_map(|line| line.strip_prefix("data:"))
                    .map(|line| line.strip_prefix(' ').unwrap_or(line))
                    .collect::<Vec<_>>()
                    .join("\n");
                if let Some(result) = serde_json::from_str(&data)
                    .ok()
                    .and_then(|message| rpc_result(message, id))
                {
                    return Some(result);
                }
            }
        }
        self.scanned = buffer.len();
        None
    }
}

impl Connection {
    async fn open(server: Server) -> Result<Self, ServerError> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(12))
            .build()
            .map_err(|_| upstream("HTTP client unavailable"))?;
        let mut connection = Self {
            client,
            server,
            session: None,
            version: VERSION.into(),
        };
        let (result, session) = connection.rpc("initialize", json!({
            "protocolVersion": VERSION,
            "clientInfo": {"name": "CueMesh MCP Apps", "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"extensions": {"io.modelcontextprotocol/ui": {"mimeTypes": [MIME]}}}
        })).await?;
        connection.version = result["protocolVersion"]
            .as_str()
            .filter(|version| SUPPORTED_VERSIONS.contains(version))
            .ok_or_else(|| upstream("Unsupported MCP protocol version"))?
            .into();
        connection.session = session;
        connection
            .rpc("notifications/initialized", json!({}))
            .await?;
        Ok(connection)
    }

    async fn rpc(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(Value, Option<String>), ServerError> {
        let id = Uuid::new_v4().to_string();
        let notification = method == "notifications/initialized";
        let mut body = json!({"jsonrpc":"2.0", "method":method, "params":params});
        if !notification {
            body["id"] = json!(id);
        }
        let mut request = self
            .client
            .post(self.server.endpoint.clone())
            .header(header::ACCEPT, "application/json, text/event-stream");
        if method != "initialize" {
            request = request.header("MCP-Protocol-Version", &self.version);
        }
        if let Some(session) = &self.session {
            request = request.header("Mcp-Session-Id", session);
        }
        if let Some(token) = &self.server.token {
            request = request.bearer_auth(token);
        }
        let mut response = request
            .json(&body)
            .send()
            .await
            .map_err(|_| upstream("HTTP request failed"))?;
        if !response.status().is_success() {
            return Err(upstream("server rejected the request"));
        }
        let session = response
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        if notification {
            return Ok((Value::Null, session));
        }
        let stream = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"));
        let mut buffer = Vec::new();
        let mut events = SseEvents::default();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| upstream("response read failed"))?
        {
            if chunk.len() > MAX_REPLY - buffer.len() {
                return Err(upstream("response exceeds 2 MiB"));
            }
            buffer.extend_from_slice(&chunk);
            if stream {
                if let Some(result) = events.result(&buffer, &id) {
                    return Ok((result?, session));
                }
            }
        }
        let result = serde_json::from_slice(&buffer)
            .ok()
            .and_then(|message| rpc_result(message, &id))
            .ok_or_else(|| upstream("response did not match the request"))??;
        Ok((result, session))
    }

    async fn tools(&self) -> Result<Vec<Tool>, ServerError> {
        let mut tools = Vec::new();
        let mut cursor = None;
        for _ in 0..10 {
            let params = cursor
                .take()
                .map_or_else(|| json!({}), |cursor: String| json!({ "cursor": cursor }));
            let (result, _) = self.rpc("tools/list", params).await?;
            let items = result["tools"]
                .as_array()
                .ok_or_else(|| upstream("invalid tool list"))?;
            tools.extend(items.iter().filter_map(Tool::from_list));
            if tools.len() > 500 {
                return Err(upstream("tool catalog exceeds 500 entries"));
            }
            cursor = result["nextCursor"]
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            if cursor.is_none() {
                return Ok(tools);
            }
        }
        Err(upstream("tool listing exceeded the page limit"))
    }

    async fn resource(&self, uri: &str) -> Result<Value, ServerError> {
        use base64::Engine;
        let (result, _) = self.rpc("resources/read", json!({ "uri": uri })).await?;
        let content = result["contents"]
            .as_array()
            .and_then(|items| {
                items
                    .iter()
                    .find(|item| item["uri"] == uri && item["mimeType"] == MIME)
            })
            .ok_or_else(|| upstream("the tool did not return its MCP App HTML resource"))?;
        let text = match (content["text"].as_str(), content["blob"].as_str()) {
            (Some(value), None) => value.to_owned(),
            (None, Some(blob)) => base64::engine::general_purpose::STANDARD
                .decode(blob)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .ok_or_else(|| upstream("the HTML resource is not UTF-8"))?,
            _ => return Err(upstream("the HTML resource must have one body")),
        };
        if text.trim().is_empty() {
            return Err(upstream("the HTML resource is empty"));
        }
        Ok(json!({"contents":[{"uri":uri,"mimeType":MIME,"text":text}]}))
    }

    async fn call(&self, name: &str, arguments: Value) -> Result<Value, ServerError> {
        let (result, _) = self
            .rpc("tools/call", json!({"name":name,"arguments":arguments}))
            .await?;
        if !result["content"].is_array() || result.get("isError").is_some_and(|v| !v.is_boolean()) {
            return Err(upstream("invalid tool result"));
        }
        let mut response = json!({"content":result["content"]});
        for field in ["structuredContent", "isError", "_meta"] {
            if let Some(value) = result.get(field) {
                response[field] = value.clone();
            }
        }
        Ok(response)
    }
}

#[derive(Clone, Serialize)]
struct Tool {
    name: String,
    description: Option<String>,
    #[serde(rename = "inputSchema")]
    input_schema: Value,
    resource_uri: Option<String>,
    #[serde(skip)]
    from_model: bool,
    #[serde(skip)]
    from_app: bool,
}

impl Tool {
    fn from_list(value: &Value) -> Option<Self> {
        let name = value["name"]
            .as_str()
            .filter(|name| !name.is_empty() && name.len() <= 128)?;
        let visibility = value.pointer("/_meta/ui/visibility");
        let visible = |scope: &str| {
            visibility.is_none_or(|scopes| {
                scopes
                    .as_array()
                    .is_some_and(|scopes| scopes.iter().any(|item| item.as_str() == Some(scope)))
            })
        };
        let resource_uri = value
            .pointer("/_meta/ui/resourceUri")
            .and_then(Value::as_str)
            .filter(|uri| uri.len() <= 2048 && !uri.chars().any(char::is_control))
            .filter(|uri| {
                Url::parse(uri).is_ok_and(|url| {
                    url.scheme() == "ui"
                        && url.has_host()
                        && url.username().is_empty()
                        && url.password().is_none()
                })
            })
            .map(str::to_owned);
        Some(Self {
            name: name.into(),
            description: value["description"].as_str().map(str::to_owned),
            input_schema: value["inputSchema"].clone(),
            resource_uri,
            from_model: visible("model"),
            from_app: visible("app"),
        })
    }
}

#[derive(Clone)]
struct OpenApp {
    session_id: String,
    connection: Connection,
    resource: Arc<Value>,
    created: Instant,
}

fn no_app() -> ServerError {
    ServerError::NotFound("MCP App is unavailable in this session".into())
}

async fn available(state: &AppState, session_id: &str) -> Result<Vec<Server>, ServerError> {
    let session = ensure_session(state, session_id).await?;
    if session.closed_at.is_some() {
        return Err(no_app());
    }
    let directory = custom_agents::for_agent(state, &session.agent_id).await?;
    let agent: &AgentManifest = directory.agent(&session.agent_id)?;
    let overrides = state.store.plugin_overrides(&session.agent_id).await?;
    Ok(agent
        .mcp_servers
        .items
        .iter()
        .filter(|binding| {
            plugin_capability::effective_enabled(&overrides, binding.enabled, &binding.reference)
        })
        .filter_map(|binding| directory.set().mcp_catalog(&binding.reference))
        .filter(|entry| plugin_capability::transport_supported(agent, entry))
        .filter_map(|entry| Server::configured(state, &session.agent_id, entry))
        .collect())
}

async fn server(state: &AppState, session: &str, id: &str) -> Result<Server, ServerError> {
    state.require_mcp(id, None)?;
    let target = available(state, session)
        .await?
        .into_iter()
        .find(|server| server.id == id)
        .ok_or_else(|| {
            ServerError::NotFound("MCP server is not enabled for this session".into())
        })?;
    require_access(state, &target, None).await?;
    Ok(target)
}

async fn require_access(
    state: &AppState,
    server: &Server,
    tool: Option<&str>,
) -> Result<(), ServerError> {
    let directory = custom_agents::for_agent(state, &server.agent).await?;
    let policy = state.policy()?;
    let op = tool.map_or(Operation::Read, |name| policy.operation(&server.id, name));
    policy
        .plugin(directory.agent(&server.agent)?, &server.id)
        .require(op)?;
    state.require_mcp(&server.id, tool)
}
async fn app(state: &AppState, session: &str, id: &str) -> Result<OpenApp, ServerError> {
    let record = state
        .mcp_apps
        .0
        .lock()
        .await
        .entries
        .get(id)
        .filter(|record| record.session_id == session && record.created.elapsed() < APP_LIFETIME)
        .cloned()
        .ok_or_else(no_app)?;
    let current = server(state, session, &record.connection.server.id).await?;
    if current != record.connection.server {
        return Err(no_app());
    }
    Ok(record)
}

pub(super) async fn list_servers(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(session): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let policy = state.policy()?;
    let agent_id = ensure_session(&state, &session).await?.agent_id;
    let directory = custom_agents::for_agent(&state, &agent_id).await?;
    let agent = directory.agent(&agent_id)?;
    let servers = available(&state, &session)
        .await?
        .into_iter()
        .map(|server| {
            let mut item = json!({"id":server.id,"name":server.name});
            policy.plugin(agent, &server.id).annotate(&mut item);
            item
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({"servers":servers})))
}

pub(super) async fn list_tools(
    accounts::ScopedState(state): accounts::ScopedState,
    Path((session, id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let connection = Connection::open(server(&state, &session, &id).await?).await?;
    let apps = connection
        .tools()
        .await?
        .into_iter()
        .filter(|tool| tool.from_model && tool.resource_uri.is_some())
        .collect::<Vec<_>>();
    Ok(Json(json!({"apps":apps})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OpenRequest {
    server_id: String,
    tool: String,
    #[serde(default)]
    arguments: serde_json::Map<String, Value>,
}

pub(super) async fn open(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(session): Path<String>,
    Json(input): Json<OpenRequest>,
) -> Result<Json<Value>, ServerError> {
    state.require_mcp(&input.server_id, Some(&input.tool))?;
    let target = server(&state, &session, &input.server_id).await?;
    require_access(&state, &target, Some(&input.tool)).await?;
    let revision = state.mcp_apps.0.lock().await.revision(&target);
    let connection = Connection::open(target).await?;
    let tool = connection
        .tools()
        .await?
        .into_iter()
        .find(|tool| tool.name == input.tool && tool.from_model && tool.resource_uri.is_some())
        .ok_or_else(no_app)?;
    let resource = connection
        .resource(tool.resource_uri.as_deref().ok_or_else(no_app)?)
        .await?;
    // Discovery can outlive the grant. Do not dispatch a tool on a stale one.
    if server(&state, &session, &input.server_id).await? != connection.server
        || state.mcp_apps.0.lock().await.revision(&connection.server) != revision
    {
        return Err(no_app());
    }
    require_access(&state, &connection.server, Some(&tool.name)).await?;
    let result = connection
        .call(&tool.name, Value::Object(input.arguments))
        .await?;
    if result["isError"] == true {
        return Ok(Json(json!({"tool_result":result})));
    }
    let id = Uuid::new_v4().simple().to_string();
    let mut registry = state.mcp_apps.0.lock().await;
    if registry.revision(&connection.server) != revision {
        return Err(no_app());
    }
    let entries = &mut registry.entries;
    entries.retain(|_, entry| entry.created.elapsed() < APP_LIFETIME);
    if entries.len() >= 64 {
        if let Some(oldest) = entries
            .iter()
            .min_by_key(|(_, entry)| entry.created)
            .map(|(id, _)| id.clone())
        {
            entries.remove(&oldest);
        }
    }
    entries.insert(
        id.clone(),
        OpenApp {
            session_id: session,
            connection,
            resource: Arc::new(resource),
            created: Instant::now(),
        },
    );
    Ok(Json(json!({"app_id":id,"tool":tool,"tool_result":result})))
}

pub(super) async fn read_resource(
    accounts::ScopedState(state): accounts::ScopedState,
    Path((session, id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json((*app(&state, &session, &id).await?.resource).clone()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ToolRequest {
    name: String,
    #[serde(default)]
    arguments: serde_json::Map<String, Value>,
}

pub(super) async fn call(
    accounts::ScopedState(state): accounts::ScopedState,
    Path((session, id)): Path<(String, String)>,
    Json(input): Json<ToolRequest>,
) -> Result<Json<Value>, ServerError> {
    let record = app(&state, &session, &id).await?;
    require_access(&state, &record.connection.server, Some(&input.name)).await?;
    let eligible = record
        .connection
        .tools()
        .await?
        .into_iter()
        .any(|tool| tool.name == input.name && tool.from_app);
    if !eligible {
        return Err(AdapterError::AuthorizationRequired(
            "Tool is unavailable to this MCP App".into(),
        )
        .into());
    }
    require_access(&state, &record.connection.server, Some(&input.name)).await?;
    let result = app(&state, &session, &id)
        .await?
        .connection
        .call(&input.name, Value::Object(input.arguments))
        .await?;
    Ok(Json(result))
}

#[cfg(test)]
mod tests;
