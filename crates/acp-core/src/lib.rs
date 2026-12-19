//! Core ACP abstractions, process helpers, permission policies, JSONL traffic
//! recording/replay, MCP server injection, and ACP v1/v2 server glue shared
//! across all harness crates in `acp-universe`.

pub use agent_client_protocol as acp;
pub use agent_client_protocol::v1::schema;
pub use agent_client_protocol::v2 as acp_v2;
pub use agent_client_protocol::v2::schema as schema_v2;

pub mod content;
pub mod error;
pub mod harness;
pub mod mcp;
pub mod permission;
pub mod process;
pub mod proxy;
pub mod recorder;
pub mod server;
pub mod v2_support;

pub use content::flatten_content_blocks;
pub use error::{CoreError, Result};
pub use harness::{HarnessConfig, HarnessHealth, HarnessKind, PermissionMode};
pub use mcp::{
    McpInjectingAgent, mcp_server_name, mcp_servers_to_claude_json, mcp_servers_to_codex_config,
    parse_mcp_servers,
};
pub use permission::{
    AutoApprovePolicy, AutoRejectPolicy, PermissionDecision, PermissionPolicy, RuleBasedPolicy,
    interpret_permission_response, select_by_kind, standard_permission_options,
};
pub use process::{JsonLinesProcess, probe_harness, probe_version, resolve_binary};
pub use proxy::{LineObserver, NativeAcpBridge};
pub use recorder::{
    JsonlFileSink, MemoryTrafficSink, RecordingAgent, ReplayAgent, TrafficDirection, TrafficRecord,
    TrafficSink, load_jsonl_records,
};
pub use server::{AgentBackend, BackendAgent, SessionContext, serve_stdio};
pub use v2_support::{
    BackendAgentV2, BackgroundWorkTracker, DualProtocolAgent, ForegroundState, SessionWorkSnapshot,
    permission_req_v1_to_v2, permission_req_v2_to_v1, permission_resp_v1_to_v2,
    permission_resp_v2_to_v1,
};
