//! Core ACP v2 abstractions, process helpers, permission policies, JSONL traffic
//! recording/replay, MCP server injection, and the native v2 server glue shared
//! across all harness crates in `acp-universe`.
//!
//! The canonical protocol schema is ACP v2 (`agent_client_protocol::v2::schema`),
//! re-exported here as [`schema`]. ACP v1 is only used internally by the native
//! v1 harness adapters for upstream CLIs that have not shipped v2 yet.

pub use agent_client_protocol as acp;
pub use agent_client_protocol::v2 as acp_v2;
pub use agent_client_protocol::v2::schema;

pub mod content;
pub mod error;
pub mod harness;
pub mod mcp;
mod native_v1;
pub mod permission;
pub mod process;
pub mod proxy;
pub mod recorder;
pub mod server;
pub mod session_model;
pub mod tracker;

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
    tool_subject_update,
};
pub use process::{JsonLinesProcess, SpawnOptions, probe_harness, probe_version, resolve_binary};
pub use proxy::{LineObserver, NativeAcpBridge};
pub use recorder::{
    JsonlFileSink, MemoryTrafficSink, RecordingAgent, ReplayAgent, TrafficDirection, TrafficRecord,
    TrafficSink, load_jsonl_records,
};
pub use server::{AgentBackend, BackendAgent, SessionContext, serve_stdio};
pub use tracker::{BackgroundWorkTracker, ForegroundState, SessionWorkSnapshot};
