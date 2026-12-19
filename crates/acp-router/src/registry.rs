//! Multi-harness registry, middleware composition (JSONL traffic recording,
//! MCP server injection), and unified `ConnectTo<Client>` dispatch across
//! Codex, Claude Code, Antigravity, and Grok.

use std::path::PathBuf;
use std::sync::Arc;

use acp_antigravity::AntigravityBridge;
use acp_claude::ClaudeAgent;
use acp_codex::CodexAgent;
use acp_core::acp::{self, Client, ConnectTo, DynConnectTo};
use acp_core::schema::McpServer;
use acp_core::{
    HarnessConfig, HarnessHealth, HarnessKind, JsonlFileSink, McpInjectingAgent, RecordingAgent,
    Result as CoreResult, TrafficSink, probe_harness, serve_stdio,
};
use acp_grok::GrokBridge;

/// Enum dispatch over all four supported harness ACP components.
///
/// Implements [`ConnectTo<Client>`], allowing callers to either serve it over
/// `Stdio` or connect to it directly in-process via [`crate::UniverseClient`]
/// or [`crate::UniverseClientV2`].
#[derive(Clone)]
pub enum UniverseAgent {
    Codex(CodexAgent),
    Claude(ClaudeAgent),
    Antigravity(AntigravityBridge),
    Grok(GrokBridge),
}

impl UniverseAgent {
    /// Construct the appropriate harness agent/bridge from `(kind, config)`.
    #[must_use]
    pub fn from_config(kind: HarnessKind, config: HarnessConfig) -> Self {
        match kind {
            HarnessKind::Codex => Self::Codex(CodexAgent::from_harness_config(config)),
            HarnessKind::Claude => Self::Claude(ClaudeAgent::from_harness_config(config)),
            HarnessKind::Antigravity => {
                Self::Antigravity(AntigravityBridge::from_harness_config(config))
            }
            HarnessKind::Grok => Self::Grok(GrokBridge::from_harness_config(config)),
        }
    }

    #[must_use]
    pub const fn kind(&self) -> HarnessKind {
        match self {
            Self::Codex(_) => HarnessKind::Codex,
            Self::Claude(_) => HarnessKind::Claude,
            Self::Antigravity(_) => HarnessKind::Antigravity,
            Self::Grok(_) => HarnessKind::Grok,
        }
    }
}

impl ConnectTo<Client> for UniverseAgent {
    async fn connect_to(self, client: impl ConnectTo<acp::Agent>) -> acp::Result<()> {
        match self {
            Self::Codex(agent) => agent.connect_to(client).await,
            Self::Claude(agent) => agent.connect_to(client).await,
            Self::Antigravity(bridge) => bridge.connect_to(client).await,
            Self::Grok(bridge) => bridge.connect_to(client).await,
        }
    }
}

/// Composable transport middleware applied around any harness agent.
#[derive(Default, Clone)]
pub struct MiddlewareOptions {
    /// Optional JSONL file path for recording all bidirectional ACP traffic.
    pub record_jsonl: Option<PathBuf>,
    /// Optional custom in-memory or programmatic [`TrafficSink`].
    pub traffic_sink: Option<Arc<dyn TrafficSink>>,
    /// MCP servers injected into every `session/new`, `session/load`, and `session/resume`.
    pub inject_mcp_servers: Vec<McpServer>,
}

impl MiddlewareOptions {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_record_jsonl(mut self, path: impl Into<PathBuf>) -> Self {
        self.record_jsonl = Some(path.into());
        self
    }

    #[must_use]
    pub fn with_traffic_sink(mut self, sink: Arc<dyn TrafficSink>) -> Self {
        self.traffic_sink = Some(sink);
        self
    }

    #[must_use]
    pub fn with_mcp_servers(mut self, servers: Vec<McpServer>) -> Self {
        self.inject_mcp_servers = servers;
        self
    }

    /// Wrap any `ConnectTo<Client>` component with configured MCP injection and recording layers.
    pub fn wrap<A: ConnectTo<Client>>(self, agent: A) -> CoreResult<DynConnectTo<Client>> {
        let wrapped = if !self.inject_mcp_servers.is_empty() {
            DynConnectTo::new(McpInjectingAgent::new(agent, self.inject_mcp_servers))
        } else {
            DynConnectTo::new(agent)
        };

        let sink: Option<Arc<dyn TrafficSink>> = if let Some(custom) = self.traffic_sink {
            Some(custom)
        } else if let Some(path) = self.record_jsonl {
            Some(Arc::new(JsonlFileSink::create(path)?))
        } else {
            None
        };

        if let Some(sink) = sink {
            Ok(DynConnectTo::new(RecordingAgent::new(wrapped, sink)))
        } else {
            Ok(wrapped)
        }
    }
}

/// Entrypoint for discovering local harnesses, building adapters with middleware,
/// and serving ACP over stdio.
pub struct HarnessRegistry;

impl HarnessRegistry {
    /// Build a [`UniverseAgent`] for the given harness kind and config.
    #[must_use]
    pub fn build(kind: HarnessKind, config: HarnessConfig) -> UniverseAgent {
        UniverseAgent::from_config(kind, config)
    }

    /// Build a harness wrapped with configured middleware (MCP injection + JSONL recording).
    pub fn build_with_middleware(
        kind: HarnessKind,
        config: HarnessConfig,
        middleware: MiddlewareOptions,
    ) -> CoreResult<DynConnectTo<Client>> {
        middleware.wrap(Self::build(kind, config))
    }

    /// Probe availability and version of a single harness.
    pub async fn probe(kind: HarnessKind, config: &HarnessConfig) -> HarnessHealth {
        probe_harness(kind, config).await
    }

    /// Probe all four harnesses concurrently.
    pub async fn probe_all(config: &HarnessConfig) -> Vec<HarnessHealth> {
        let (codex, claude, agy, grok) = tokio::join!(
            probe_harness(HarnessKind::Codex, config),
            probe_harness(HarnessKind::Claude, config),
            probe_harness(HarnessKind::Antigravity, config),
            probe_harness(HarnessKind::Grok, config),
        );
        vec![codex, claude, agy, grok]
    }

    /// Serve the specified harness as an ACP JSON-RPC stdio server.
    pub async fn serve_stdio(kind: HarnessKind, config: HarnessConfig) -> acp::Result<()> {
        let agent = Self::build(kind, config);
        serve_stdio(agent).await
    }

    /// Serve the specified harness with middleware (MCP injection / JSONL recording) over stdio.
    pub async fn serve_stdio_with_middleware(
        kind: HarnessKind,
        config: HarnessConfig,
        middleware: MiddlewareOptions,
    ) -> acp::Result<()> {
        let agent = Self::build_with_middleware(kind, config, middleware)?;
        serve_stdio(agent).await
    }
}
