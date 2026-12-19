//! Unified multi-harness ACP router, client SDK (v1 & v2), middleware
//! (JSONL recording/replay & MCP server injection), and server runner for
//! Codex, Claude Code, Antigravity, and Grok.

pub mod client;
pub mod client_v2;
pub mod registry;

pub use acp_antigravity::{AntigravityBridge, AntigravityConfig};
pub use acp_claude::{ClaudeAgent, ClaudeBackend, ClaudeConfig};
pub use acp_codex::{CodexAgent, CodexBackend, CodexConfig};
pub use acp_core;
pub use acp_grok::{GrokBridge, GrokConfig, GrokExtensionEvent};
pub use client::{ClientEvent, ClientOptions, OneShotResult, UniverseClient, one_shot_prompt};
pub use client_v2::{ClientEventV2, OneShotResultV2, UniverseClientV2, one_shot_prompt_v2};
pub use registry::{HarnessRegistry, MiddlewareOptions, UniverseAgent};
