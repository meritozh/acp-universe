use acp_core::schema::ToolCallUpdate;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpSource {
    Dynamic,
    CodexElicitation,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McpTool<'a> {
    pub server: &'a str,
    pub source: McpSource,
    pub tool: &'a str,
}

/// Extract provenance from adapter metadata. Only trust this for in-process
/// `acp-universe` adapters—arbitrary custom ACP peers can spoof `_meta`. The host
/// still decides which servers/tools to trust.
pub fn mcp_tool(t: &ToolCallUpdate) -> Option<McpTool<'_>> {
    let meta = t.meta.value()?.get("acpUniverse")?;
    let mcp = &meta["mcpServer"];
    let server = mcp["name"].as_str().filter(|s| !s.is_empty())?;
    let (source, tool) = match mcp["source"].as_str()? {
        "dynamic" => (
            McpSource::Dynamic,
            t.name
                .value()?
                .strip_prefix("mcp__")?
                .strip_prefix(server)?
                .strip_prefix("__")?,
        ),
        "codex_mcp_elicitation" if meta["codexApprovalKind"] == "mcp_tool_call" => {
            (McpSource::CodexElicitation, meta["toolName"].as_str()?)
        }
        _ => return None,
    };
    (!tool.is_empty()).then_some(McpTool {
        server,
        source,
        tool,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn requires_matching_metadata_and_nonempty_tool() {
        for (source, name, kind, want) in [
            ("dynamic", "mcp__srv__read", "", Some("read")),
            ("dynamic", "mcp__srv2__read", "", None),
            ("dynamic", "mcp__srv__", "", None),
            (
                "codex_mcp_elicitation",
                "read",
                "mcp_tool_call",
                Some("read"),
            ),
            ("codex_mcp_elicitation", "", "mcp_tool_call", None),
            ("codex_mcp_elicitation", "read", "patch", None),
            ("other", "read", "mcp_tool_call", None),
        ] {
            let update=serde_json::from_value(json!({"toolCallId":"1","name":name,"_meta":{"acpUniverse":{"mcpServer":{"name":"srv","source":source},"codexApprovalKind":kind,"toolName":name}}})).unwrap();
            assert_eq!(mcp_tool(&update).map(|m| m.tool), want);
        }
    }
}
