//! One-shot execution cannot delegate, acknowledge tool requests or discard
//! unsolicited operation notifications during a JSON-RPC handshake.
use super::{rejected, AcpProcess, ServerError};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::time::{timeout, Duration};

const MAX_FRAME: u64 = 2 * 1024 * 1024;

pub(super) async fn read_frame(process: &mut AcpProcess) -> Result<Value, ServerError> {
    let mut line = Vec::new();
    (&mut process.stdout)
        .take(MAX_FRAME + 1)
        .read_until(b'\n', &mut line)
        .await
        .map_err(|_| rejected())?;
    if line.len() as u64 > MAX_FRAME || line.last() != Some(&b'\n') {
        return Err(rejected());
    }
    let frame: Value = serde_json::from_slice(&line).map_err(|_| rejected())?;
    if !frame.is_object() || frame.get("error").is_some_and(|e| !e.is_null()) {
        return Err(rejected());
    }
    Ok(frame)
}

pub(super) async fn send(process: &mut AcpProcess, value: Value) -> Result<(), ServerError> {
    let mut line = serde_json::to_vec(&value)?;
    line.push(b'\n');
    process
        .stdin
        .write_all(&line)
        .await
        .map_err(|_| rejected())?;
    process.stdin.flush().await.map_err(|_| rejected())
}

pub(super) fn no_tools(row: &Value) -> bool {
    [
        "tools",
        "dynamicTools",
        "mcpServers",
        "mcp_servers",
        "plugins",
        "hooks",
        "skills",
        "agents",
        "slash_commands",
        "permission_denials",
        "tool_calls",
        "toolCalls",
        "mcp_tools",
        "mcpTools",
        "dynamic_tools",
    ]
    .iter()
    .all(|field| {
        row.get(field).is_none_or(|value| {
            value.as_array().is_some_and(Vec::is_empty)
                || value.as_object().is_some_and(|map| map.is_empty())
        })
    })
}

fn plain_block(block: &Value) -> bool {
    matches!(
        block["type"].as_str(),
        Some("text" | "thinking" | "redacted_thinking")
    )
}

pub(super) fn claude_frame(frame: &Value) -> bool {
    if !no_tools(frame) || !frame["parent_tool_use_id"].is_null() {
        return false;
    }
    match frame["type"].as_str() {
        Some("assistant" | "user") => {
            no_tools(&frame["message"])
                && frame["message"]["content"]
                    .as_array()
                    .is_some_and(|blocks| blocks.iter().all(plain_block))
        }
        Some("stream_event") => {
            let event = &frame["event"];
            if !no_tools(event) || !no_tools(&event["message"]) {
                return false;
            }
            match event["type"].as_str() {
                Some("content_block_start") => plain_block(&event["content_block"]),
                Some("content_block_delta") => matches!(
                    event["delta"]["type"].as_str(),
                    Some("text_delta" | "thinking_delta" | "signature_delta")
                ),
                Some("message_start") => event["message"]["content"]
                    .as_array()
                    .is_some_and(|blocks| blocks.iter().all(plain_block)),
                Some("message_delta") => event["delta"]["stop_reason"] != "tool_use",
                Some("message_stop" | "content_block_stop") => true,
                _ => false,
            }
        }
        Some("result" | "rate_limit_event") => true,
        _ => false,
    }
}

pub(super) fn codex_item(item: &Value) -> bool {
    no_tools(item)
        && match item["type"].as_str() {
            Some("userMessage") => item.get("content").is_none_or(|content| {
                content
                    .as_array()
                    .is_some_and(|items| items.iter().all(|v| v["type"] == "text"))
            }),
            Some("agentMessage" | "reasoning") => true,
            _ => false,
        }
}

pub(super) fn codex_metadata(row: &Value) -> bool {
    no_tools(row)
        && no_tools(&row["thread"])
        && no_tools(&row["turn"])
        && row.get("item").is_none_or(codex_item)
        && row.get("sandbox").is_none_or(|sandbox| {
            ["networkAccess", "network_access"]
                .iter()
                .all(|name| sandbox.get(name).is_none_or(|value| value == false))
        })
        && row
            .pointer("/thread/turns")
            .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
        && row.pointer("/turn/items").is_none_or(|v| {
            v.as_array()
                .is_some_and(|items| items.iter().all(codex_item))
        })
}

pub(super) fn passive(method: &str) -> bool {
    matches!(
        method,
        "thread/status/changed"
            | "thread/tokenUsage/updated"
            | "account/rateLimits/updated"
            | "thread/name/updated"
            | "account/updated"
            | "warning"
            | "configWarning"
    )
}

pub(super) async fn exchange(
    process: &mut AcpProcess,
    rpc: u32,
    method: &str,
    params: Value,
) -> Result<Value, ServerError> {
    send(process, json!({"id":rpc,"method":method,"params":params})).await?;
    timeout(Duration::from_secs(30), async {
        loop {
            let frame = read_frame(process).await?;
            if frame.get("id").is_some() {
                let result = &frame["result"];
                if frame["id"] != rpc
                    || frame.get("method").is_some()
                    || !result.is_object()
                    || !codex_metadata(result)
                {
                    return Err(rejected());
                }
                return Ok(result.clone());
            }
            let name = frame["method"].as_str().ok_or_else(rejected)?;
            if !codex_metadata(&frame["params"])
                || !(passive(name)
                    || (method == "thread/start" && name == "thread/started")
                    || (method == "turn/start" && name == "turn/started"))
            {
                return Err(rejected());
            }
        }
    })
    .await
    .map_err(|_| rejected())?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_tool_authority_in_handshake_turns_or_stream_events() {
        assert!(codex_metadata(
            &json!({"turn":{"items":[{"type":"agentMessage","text":"ok"}]}})
        ));
        for payload in [
            json!({"thread":{"dynamicTools":[{"name":"extra"}]}}),
            json!({"turn":{"toolCalls":[{}]}}),
            json!({"turn":{"items":[{"type":"commandExecution"}]}}),
            json!({"item":{"type":"webSearch"}}),
            json!({"sandbox":{"type":"readOnly","networkAccess":true}}),
            json!({"sandbox":{"type":"readOnly","network_access":"true"}}),
        ] {
            assert!(!codex_metadata(&payload));
        }
        assert!(claude_frame(
            &json!({"type":"stream_event","event":{"type":"content_block_delta",
            "delta":{"type":"text_delta","text":"ok"}}})
        ));
        for frame in [
            json!({"type":"control_request"}),
            json!({"type":"system","subtype":"hook_started"}),
            json!({"type":"stream_event","event":{"type":"content_block_start","content_block":{"type":"server_tool_use"}}}),
            json!({"type":"stream_event","event":{"type":"message_start","message":{"content":[],"tools":[{}]}}}),
            json!({"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"input_json_delta"}}}),
            json!({"type":"result","permission_denials":[{}]}),
        ] {
            assert!(!claude_frame(&frame));
        }
    }
}
