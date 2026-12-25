//! MCP server configuration parsing, format conversion (Codex / Claude),
//! and transport-level injection middleware (`McpInjectingAgent`).

use std::collections::HashSet;
use std::path::Path;

use futures::StreamExt;
use serde_json::{Map, Value, json};

use crate::acp::{
    self, Agent, Channel, Client, ConnectTo, RawJsonRpcMessage, RawJsonRpcParams, TransportFrame,
};
use crate::error::{CoreError, Result};
use crate::schema::{
    EnvVariable, HttpHeader, McpServer, McpServerHttp, McpServerStdio, OtherMcpServer,
};

/// Extract the logical `name` of an ACP v2 [`McpServer`].
#[must_use]
pub fn mcp_server_name(server: &McpServer) -> Option<&str> {
    match server {
        McpServer::Stdio(s) => Some(&s.name),
        McpServer::Http(h) => Some(&h.name),
        McpServer::Other(o) => o
            .fields
            .get("name")
            .and_then(Value::as_str)
            .or(Some(o.type_.as_str())),
        _ => None,
    }
}

/// Build an `McpServer::Other` carrying an unsupported/legacy transport (e.g. SSE).
fn other_server(kind: &str, name: &str, mut fields: Map<String, Value>) -> McpServer {
    fields.insert("type".to_owned(), Value::String(kind.to_owned()));
    fields.insert("name".to_owned(), Value::String(name.to_owned()));
    serde_json::from_value(Value::Object(fields))
        .unwrap_or_else(|_| McpServer::Other(OtherMcpServer::new(kind, Default::default())))
}

/// Parse MCP server definitions from either a JSON file path or an inline JSON string.
///
/// Accepts both:
/// 1. ACP array format: `[{"name": "fs", "command": "...", "args": [], "env": []}]`
/// 2. Standard IDE/Claude object format: `{"mcpServers": {"fs": {"command": "...", "args": [...]}}}`
pub fn parse_mcp_servers(input_or_path: &str) -> Result<Vec<McpServer>> {
    let raw = if Path::new(input_or_path).is_file() {
        std::fs::read_to_string(input_or_path)?
    } else {
        input_or_path.to_owned()
    };

    let mut value: Value = serde_json::from_str(&raw)?;
    if let Some(entries) = value.as_array_mut() {
        // Legacy CLI arrays omitted the stdio discriminator. Normalize only
        // local configuration; the external ACP wire is strictly v2.
        for entry in entries {
            if entry.get("command").is_some() && entry.get("type").is_none() {
                entry["type"] = json!("stdio");
            }
        }
        return Ok(serde_json::from_value(value)?);
    }

    let obj = value.as_object().ok_or_else(|| {
        CoreError::Protocol(
            "MCP config must be a JSON array or {\"mcpServers\": {...}} object".into(),
        )
    })?;

    let map = obj
        .get("mcpServers")
        .or_else(|| obj.get("mcp_servers"))
        .and_then(Value::as_object)
        .unwrap_or(obj);

    let mut servers = Vec::with_capacity(map.len());
    for (name, spec) in map {
        let spec_obj = spec.as_object().ok_or_else(|| {
            CoreError::Protocol(format!("MCP server `{name}` entry must be a JSON object"))
        })?;
        let transport = spec_obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("stdio");

        match transport {
            "http" | "streamable-http" => {
                let url = spec_obj.get("url").and_then(Value::as_str).ok_or_else(|| {
                    CoreError::Protocol(format!("MCP HTTP server `{name}` missing `url`"))
                })?;
                let headers = parse_headers(spec_obj.get("headers"));
                servers.push(McpServer::Http(
                    McpServerHttp::new(name.clone(), url.to_owned()).headers(headers),
                ));
            }
            "sse" => {
                let url = spec_obj.get("url").and_then(Value::as_str).ok_or_else(|| {
                    CoreError::Protocol(format!("MCP SSE server `{name}` missing `url`"))
                })?;
                let mut fields = Map::new();
                fields.insert("url".to_owned(), Value::String(url.to_owned()));
                if let Some(headers) = spec_obj.get("headers") {
                    fields.insert("headers".to_owned(), headers.clone());
                }
                servers.push(other_server("sse", name, fields));
            }
            _ => {
                let command = spec_obj
                    .get("command")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        CoreError::Protocol(format!("MCP stdio server `{name}` missing `command`"))
                    })?;
                let args = spec_obj
                    .get("args")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                            .collect()
                    })
                    .unwrap_or_default();
                let env = parse_env_vars(spec_obj.get("env"));
                servers.push(McpServer::Stdio(
                    McpServerStdio::new(name.clone(), command)
                        .args(args)
                        .env(env),
                ));
            }
        }
    }

    Ok(servers)
}

fn parse_headers(value: Option<&Value>) -> Vec<HttpHeader> {
    let Some(val) = value else {
        return Vec::new();
    };
    if let Some(obj) = val.as_object() {
        return obj
            .iter()
            .filter_map(|(k, v)| v.as_str().map(|s| HttpHeader::new(k.clone(), s.to_owned())))
            .collect();
    }
    if let Some(arr) = val.as_array() {
        return arr
            .iter()
            .filter_map(|item| serde_json::from_value::<HttpHeader>(item.clone()).ok())
            .collect();
    }
    Vec::new()
}

fn parse_env_vars(value: Option<&Value>) -> Vec<EnvVariable> {
    let Some(val) = value else {
        return Vec::new();
    };
    if let Some(obj) = val.as_object() {
        return obj
            .iter()
            .filter_map(|(k, v)| {
                v.as_str()
                    .map(|s| EnvVariable::new(k.clone(), s.to_owned()))
            })
            .collect();
    }
    if let Some(arr) = val.as_array() {
        return arr
            .iter()
            .filter_map(|item| serde_json::from_value::<EnvVariable>(item.clone()).ok())
            .collect();
    }
    Vec::new()
}

/// Convert ACP [`McpServer`] list (optionally merged with an existing Claude MCP JSON config)
/// into Claude Code CLI's `--mcp-config` JSON format (`{"mcpServers": {...}}`).
#[must_use]
pub fn mcp_servers_to_claude_json(
    servers: &[McpServer],
    base_json: Option<&str>,
) -> Option<String> {
    let mut map: Map<String, Value> = base_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|val| {
            val.get("mcpServers")
                .and_then(Value::as_object)
                .cloned()
                .or_else(|| val.as_object().cloned())
        })
        .unwrap_or_default();

    for server in servers {
        match server {
            McpServer::Stdio(s) => {
                let env: Map<String, Value> = s
                    .env
                    .iter()
                    .map(|e| (e.name.clone(), Value::String(e.value.clone())))
                    .collect();
                let mut entry = json!({
                    "type": "stdio",
                    "command": s.command.0.to_string_lossy(),
                    "args": s.args,
                });
                if !env.is_empty() {
                    entry["env"] = Value::Object(env);
                }
                map.insert(s.name.clone(), entry);
            }
            McpServer::Http(h) => {
                let headers: Map<String, Value> = h
                    .headers
                    .iter()
                    .map(|hdr| (hdr.name.clone(), Value::String(hdr.value.clone())))
                    .collect();
                let mut entry = json!({
                    "type": "http",
                    "url": h.url,
                });
                if !headers.is_empty() {
                    entry["headers"] = Value::Object(headers);
                }
                map.insert(h.name.clone(), entry);
            }
            McpServer::Other(o) => {
                // Preserve legacy/unknown transports (e.g. SSE) verbatim for the CLI.
                let mut entry = Value::Object(
                    o.fields
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect::<Map<_, _>>(),
                );
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert("type".to_owned(), Value::String(o.type_.clone()));
                    obj.remove("name");
                }
                if let Some(name) = o.fields.get("name").and_then(Value::as_str) {
                    map.insert(name.to_owned(), entry);
                }
            }
            _ => {}
        }
    }

    if map.is_empty() {
        return None;
    }

    serde_json::to_string(&json!({ "mcpServers": map })).ok()
}

/// Convert ACP [`McpServer`] list into Codex `app-server` `config.mcp_servers` table.
#[must_use]
pub fn mcp_servers_to_codex_config(servers: &[McpServer]) -> Option<Value> {
    if servers.is_empty() {
        return None;
    }

    let mut map = Map::new();
    for server in servers {
        match server {
            McpServer::Stdio(s) => {
                let env: Map<String, Value> = s
                    .env
                    .iter()
                    .map(|e| (e.name.clone(), Value::String(e.value.clone())))
                    .collect();
                let mut entry = json!({
                    "command": s.command.0.to_string_lossy(),
                    "args": s.args,
                });
                if !env.is_empty() {
                    entry["env"] = Value::Object(env);
                }
                map.insert(s.name.clone(), entry);
            }
            McpServer::Http(h) => {
                let headers: Map<String, Value> = h
                    .headers
                    .iter()
                    .map(|hdr| (hdr.name.clone(), Value::String(hdr.value.clone())))
                    .collect();
                let mut entry = json!({
                    "url": h.url,
                });
                if !headers.is_empty() {
                    entry["http_headers"] = Value::Object(headers);
                }
                map.insert(h.name.clone(), entry);
            }
            McpServer::Other(o) => {
                // Legacy SSE / unknown transports: map URL + headers to Codex shape.
                let name = o.fields.get("name").and_then(Value::as_str);
                let url = o.fields.get("url").and_then(Value::as_str);
                if let (Some(name), Some(url)) = (name, url) {
                    let mut entry = json!({ "url": url });
                    if let Some(headers) = o.fields.get("headers") {
                        entry["http_headers"] = headers.clone();
                    }
                    map.insert(name.to_owned(), entry);
                }
            }
            _ => {}
        }
    }

    (!map.is_empty()).then_some(Value::Object(map))
}

/// Middleware wrapper implementing [`ConnectTo<Client>`] that injects a fixed set
/// of [`McpServer`] definitions into every `session/new`, `session/load`, and
/// `session/resume` request sent by the client.
///
/// Client-supplied MCP servers with the same `name` take precedence over injected ones.
#[derive(Clone)]
pub struct McpInjectingAgent<A> {
    inner: A,
    servers: Vec<McpServer>,
}

impl<A> McpInjectingAgent<A> {
    #[must_use]
    pub fn new(inner: A, servers: Vec<McpServer>) -> Self {
        Self { inner, servers }
    }

    #[must_use]
    pub fn servers(&self) -> &[McpServer] {
        &self.servers
    }
}

fn inject_mcp_servers_into_frame(frame: &mut TransportFrame, injected: &[McpServer]) {
    if injected.is_empty() {
        return;
    }
    let TransportFrame::Single(RawJsonRpcMessage::Request(req)) = frame else {
        return;
    };
    if !matches!(
        req.method.as_ref(),
        "session/new" | "session/load" | "session/resume"
    ) {
        return;
    }

    let Some(RawJsonRpcParams::Object(params)) = req.params.as_mut() else {
        return;
    };

    let existing = params
        .entry("mcpServers".to_owned())
        .or_insert_with(|| Value::Array(Vec::new()));
    let Some(arr) = existing.as_array_mut() else {
        return;
    };

    let mut seen_names: HashSet<String> = arr
        .iter()
        .filter_map(|v| v.get("name").and_then(Value::as_str).map(ToOwned::to_owned))
        .collect();

    for server in injected {
        if let Some(name) = mcp_server_name(server)
            && !seen_names.insert(name.to_owned())
        {
            continue;
        }
        if let Ok(val) = serde_json::to_value(server) {
            arr.push(val);
        }
    }
}

impl<A: ConnectTo<Client>> ConnectTo<Client> for McpInjectingAgent<A> {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        let (client_end, client_pump) = Channel::duplex();
        let (agent_end, agent_pump) = Channel::duplex();

        let (mut from_client_rx, to_client_tx) = client_pump.into_parts();
        let (mut from_agent_rx, to_agent_tx) = agent_pump.into_parts();

        let injected = self.servers;
        let c2a_task = async move {
            while let Some(mut frame) = from_client_rx.next().await {
                inject_mcp_servers_into_frame(&mut frame, &injected);
                if to_agent_tx.unbounded_send(frame).is_err() {
                    break;
                }
            }
            drop(to_agent_tx);
        };

        let a2c_task = async move {
            while let Some(frame) = from_agent_rx.next().await {
                if to_client_tx.unbounded_send(frame).is_err() {
                    break;
                }
            }
            drop(to_client_tx);
        };

        let (client_res, agent_res, (), ()) = tokio::join!(
            client.connect_to(client_end),
            self.inner.connect_to(agent_end),
            c2a_task,
            a2c_task
        );
        client_res?;
        agent_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_stdio_array_is_normalized_to_v2() {
        let servers =
            parse_mcp_servers(r#"[{"name":"fs","command":"/bin/echo","args":[],"env":[]}]"#)
                .unwrap();
        assert!(matches!(&servers[..], [McpServer::Stdio(s)] if s.name == "fs"));
    }

    #[test]
    fn parses_ide_style_and_converts_for_claude_and_codex() {
        let raw = r#"{
            "mcpServers": {
                "fs": {
                    "command": "npx",
                    "args": ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"],
                    "env": { "LOG_LEVEL": "debug" }
                },
                "docs": {
                    "type": "http",
                    "url": "https://mcp.example.com/mcp",
                    "headers": { "Authorization": "Bearer secret" }
                }
            }
        }"#;

        let servers = parse_mcp_servers(raw).expect("parse mcpServers");
        assert_eq!(servers.len(), 2);

        let claude_json = mcp_servers_to_claude_json(&servers, None).expect("claude json");
        let parsed_claude: Value = serde_json::from_str(&claude_json).unwrap();
        assert_eq!(parsed_claude["mcpServers"]["fs"]["command"], "npx");
        assert_eq!(
            parsed_claude["mcpServers"]["docs"]["url"],
            "https://mcp.example.com/mcp"
        );

        let codex_cfg = mcp_servers_to_codex_config(&servers).expect("codex cfg");
        assert_eq!(codex_cfg["fs"]["command"], "npx");
        assert_eq!(codex_cfg["docs"]["url"], "https://mcp.example.com/mcp");
        assert_eq!(
            codex_cfg["docs"]["http_headers"]["Authorization"],
            "Bearer secret"
        );
    }
}
