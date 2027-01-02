//! Unified multi-harness ACP v2 router, client SDK, middleware
//! (JSONL recording/replay & MCP server injection), and server runner for
//! Codex, Claude Code, Antigravity, and Grok.

pub mod client;
pub mod registry;

pub use acp_antigravity::{AntigravityBridge, AntigravityConfig};
pub use acp_claude::{ClaudeAgent, ClaudeBackend, ClaudeConfig};
pub use acp_codex::{CodexAgent, CodexBackend, CodexConfig};
pub use acp_core;
pub use acp_core::{NativeAcpBridge, SpawnOptions};
pub use acp_grok::{GrokBridge, GrokConfig, GrokExtensionEvent};
pub use client::{
    ClientEvent, ClientOptions, ElicitationHandler, OneShotResult, UniverseClient, one_shot_prompt,
};
pub use registry::{HarnessRegistry, MiddlewareOptions, UniverseAgent};
