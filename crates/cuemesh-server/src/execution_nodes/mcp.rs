//! A single authenticated MCP call is forwarded through the node channel.
//! The HTTP client lives on the execution node. No listening port, forwarding
//! socket, browser credential, or arbitrary destination is exposed to the host.
use super::{config::Node, Fault, Result, MAX_TEXT, VERSION};
use crate::tool_output_preview::sanitize_tool_text;
use reqwest::{header::HeaderValue, Client, Response};
use serde_json::{json, Value};
use std::time::Duration;

const VERSION_HEADER: &str = "MCP-Protocol-Version";
const SESSION_HEADER: &str = "Mcp-Session-Id";

/// A gateway wrapper named "call" may contain a UI tool, even in a mixed
/// batch. Grants are for a named leaf tool, never a generic dispatcher.
pub(super) fn validate_route(tool: &str, arguments: &Value) -> Result<()> {
    fn desktop(name: &str) -> bool {
        let canonical: String = name
            .to_ascii_lowercase()
            .chars()
            .filter(|c| c.is_ascii_alphanumeric())
            .collect();
        ["uicontrol", "computeruse", "cua", "desktopinput"]
            .iter()
            .any(|marker| canonical.contains(marker))
    }
    fn contains_ui(value: &Value) -> bool {
        match value {
            Value::Object(map) => map.iter().any(|(key, item)| {
                (matches!(key.as_str(), "tool" | "tool_slug" | "name" | "action")
                    && item.as_str().is_some_and(desktop))
                    || contains_ui(item)
            }),
            Value::Array(items) => items.iter().any(contains_ui),
            _ => false,
        }
    }
    if desktop(tool) || contains_ui(arguments) {
        return Err(Fault::DesktopUnavailable);
    }
    if matches!(tool, "call" | "call_tool" | "call_tools") {
        return Err(Fault::UnsupportedCapability);
    }
    Ok(())
}

pub(super) struct Forward<'a> {
    client: Client,
    endpoint: &'a str,
    token: String,
    instance: Option<&'a str>,
}

impl<'a> Forward<'a> {
    pub fn authorize(node: &'a Node, tool: &str) -> Result<Self> {
        validate_route(tool, &Value::Null)?;
        let grant = node
            .mcp
            .as_ref()
            .filter(|g| g.tools.iter().any(|t| t == tool))
            .ok_or(Fault::McpUnavailable)?;
        let token = std::env::var(&grant.token_env)
            .ok()
            .filter(|t| !t.trim().is_empty())
            .ok_or(Fault::McpUnavailable)?;
        Self::new(node, token)
    }

    pub(super) fn new(node: &'a Node, token: String) -> Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| Fault::McpUnavailable)?;
        Ok(Self {
            client,
            endpoint: node
                .binding
                .mcp_endpoint
                .as_deref()
                .ok_or(Fault::McpUnavailable)?,
            token,
            instance: node.binding.dcc_instance_id.as_deref(),
        })
    }

    fn check_instance(&self, result: &Value) -> Result<()> {
        if self.instance.is_some_and(|id| {
            result
                .pointer("/_meta/dcc/instance_id")
                .and_then(Value::as_str)
                != Some(id)
        }) {
            return Err(Fault::ExecutionNodeMismatch);
        }
        Ok(())
    }

    fn request(&self, body: Value) -> reqwest::RequestBuilder {
        self.client
            .post(self.endpoint)
            .bearer_auth(&self.token)
            .header("Accept", "application/json, text/event-stream")
            .json(&body)
    }

    pub async fn call(&self, name: &str, arguments: &Value) -> Result<Value> {
        validate_route(name, arguments)?;
        if self.instance.is_some_and(|id| {
            ["instance_id", "dcc_instance_id", "gateway_session"]
                .iter()
                .any(|key| arguments.get(*key).is_some_and(|v| v.as_str() != Some(id)))
        }) {
            return Err(Fault::ExecutionNodeMismatch);
        }
        let init = self
            .request(json!({
                "jsonrpc":"2.0","id":1,"method":"initialize","params":{
                    "protocolVersion":"2025-06-18","capabilities":{},
                    "clientInfo":{"name":"cuemesh-node","version":VERSION}
                }
            }))
            .send()
            .await
            .map_err(|_| Fault::McpUnavailable)?;
        let session = init.headers().get(SESSION_HEADER).cloned();
        let initialized = result(init, 1).await?;
        self.check_instance(&initialized)?;
        let version = initialized["protocolVersion"]
            .as_str()
            .filter(|v| matches!(*v, "2025-03-26" | "2025-06-18" | "2025-11-25"))
            .ok_or(Fault::McpUnavailable)?;
        let scoped = |request: reqwest::RequestBuilder| {
            let request = request.header(VERSION_HEADER, version);
            if let Some(id) = &session {
                request.header(SESSION_HEADER, id)
            } else {
                request
            }
        };
        let notification = scoped(self.request(json!({
            "jsonrpc":"2.0","method":"notifications/initialized"
        })))
        .send()
        .await
        .map_err(|_| Fault::McpUnavailable)?;
        if !notification.status().is_success() {
            return Err(Fault::McpUnavailable);
        }
        let mut params = json!({"name":name, "arguments":arguments});
        if let Some(id) = self.instance {
            params["_meta"] = json!({"dcc":{"instance_id":id}});
        }
        let sent = scoped(self.request(json!({
            "jsonrpc":"2.0","id":2,"method":"tools/call","params":params
        })))
        .send()
        .await;
        // Once tools/call leaves the process a missing result is ambiguous.
        // Leave the operation reserved in the journal instead of resending.
        let tool_result = match sent {
            Ok(response) => result(response, 2).await,
            Err(_) => Err(Fault::McpUnconfirmed),
        };
        if session.is_some() {
            let _ = scoped(self.client.delete(self.endpoint).bearer_auth(&self.token))
                .send()
                .await;
        }
        let mut output = tool_result.map_err(|_| Fault::McpUnconfirmed)?;
        self.check_instance(&output)
            .map_err(|_| Fault::McpUnconfirmed)?;
        redact(&mut output, &self.token, session.as_ref());
        Ok(output)
    }
}

fn redact(value: &mut Value, token: &str, session: Option<&HeaderValue>) {
    let clean = |raw: &str| {
        let mut text = sanitize_tool_text(raw).replace(token, "[redacted]");
        if let Some(id) = session
            .and_then(|h| h.to_str().ok())
            .filter(|id| !id.is_empty())
        {
            text = text.replace(id, "[redacted]");
        }
        text
    };
    match value {
        Value::String(s) => *s = clean(s),
        Value::Array(items) => {
            for item in items {
                redact(item, token, session);
            }
        }
        Value::Object(items) => {
            for (key, mut item) in std::mem::take(items) {
                if crate::stream_privacy::KEYS.contains(&key.to_ascii_lowercase().as_str()) {
                    item = json!("[redacted]");
                } else {
                    redact(&mut item, token, session);
                }
                items.insert(clean(&key), item);
            }
        }
        _ => {}
    }
}

async fn result(mut response: Response, id: u64) -> Result<Value> {
    if !response.status().is_success() {
        return Err(Fault::McpUnavailable);
    }
    let sse = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s.starts_with("text/event-stream"));
    let mut bytes = Vec::new();
    let mut budget = MAX_TEXT;
    while let Some(next) = response.chunk().await.map_err(|_| Fault::McpUnavailable)? {
        budget = budget
            .checked_sub(next.len())
            .ok_or(Fault::McpUnavailable)?;
        bytes.extend_from_slice(&next);
        if sse {
            // Some servers hold an SSE stream open after the matching response.
            while let Some(end) = bytes.iter().enumerate().find_map(|(i, c)| {
                (*c == b'\n' && (bytes[..i].ends_with(b"\n") || bytes[..i].ends_with(b"\n\r")))
                    .then_some(i)
            }) {
                let frame: Vec<_> = bytes.drain(..=end).collect();
                let data = std::str::from_utf8(&frame)
                    .map_err(|_| Fault::McpUnavailable)?
                    .lines()
                    .filter_map(|line| line.strip_prefix("data:"))
                    .collect::<Vec<_>>()
                    .join("\n");
                if let Ok(value) = parse(&data, id) {
                    return Ok(value);
                }
            }
        }
    }
    parse(
        std::str::from_utf8(&bytes).map_err(|_| Fault::McpUnavailable)?,
        id,
    )
}

fn parse(text: &str, id: u64) -> Result<Value> {
    let mut value: Value = serde_json::from_str(text).map_err(|_| Fault::McpUnavailable)?;
    if value["jsonrpc"] != "2.0"
        || value["id"] != id
        || value.get("error").is_some()
        || !value["result"].is_object()
    {
        return Err(Fault::McpUnavailable);
    }
    Ok(value["result"].take())
}
