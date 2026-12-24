use std::sync::Arc;

use tracing::trace;

use crate::acp::{self, AcpAgent, AcpAgentConfig, Client, ConnectTo, LineDirection};
use crate::harness::{HarnessConfig, HarnessKind};

/// Callback invoked for every raw JSON-RPC line passing through a native ACP bridge.
pub type LineObserver = Arc<dyn Fn(&str, LineDirection) + Send + Sync + 'static>;

/// Reusable ACP bridge component for harnesses that natively speak ACP over stdio
/// (`agy acp`, `grok agent stdio`).
///
/// Implements [`ConnectTo<Client>`], so it can be:
/// - Connected directly to `Stdio::new()` to expose an ACP stdio server.
/// - Connected directly to `Client.v1()` in-process for the Rust Client SDK.
/// - Composed inside a proxy/conductor chain.
#[derive(Clone)]
pub struct NativeAcpBridge {
    kind: HarnessKind,
    agent_config: AcpAgentConfig,
    observer: Option<LineObserver>,
}

impl NativeAcpBridge {
    #[must_use]
    pub fn new(kind: HarnessKind, agent_config: AcpAgentConfig) -> Self {
        Self {
            kind,
            agent_config,
            observer: None,
        }
    }

    /// Attach a raw wire-line observer (for audit logging, tracing, or recording).
    #[must_use]
    pub fn with_observer(mut self, observer: LineObserver) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Inspect the underlying subprocess launch configuration.
    #[must_use]
    pub fn agent_config(&self) -> &AcpAgentConfig {
        &self.agent_config
    }

    /// Clone the optional raw line observer.
    #[must_use]
    pub fn observer(&self) -> Option<LineObserver> {
        self.observer.clone()
    }

    /// Which harness this bridge wraps.
    #[must_use]
    pub const fn kind(&self) -> HarnessKind {
        self.kind
    }

    /// Helper to apply common `HarnessConfig` env vars & extra args to an `AcpAgentConfig`.
    #[must_use]
    pub fn apply_common_config(mut base: AcpAgentConfig, config: &HarnessConfig) -> AcpAgentConfig {
        if !config.extra_args.is_empty() {
            base = base.args(config.extra_args.iter().cloned());
        }
        if !config.env.is_empty() {
            base = base.envs(config.env.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
        base
    }
}

impl ConnectTo<Client> for NativeAcpBridge {
    async fn connect_to(self, client: impl ConnectTo<acp::Agent>) -> acp::Result<()> {
        let kind = self.kind;
        let observer = self.observer.clone();
        let agent = AcpAgent::new(self.agent_config).with_debug(move |line, dir| {
            trace!(target: "acp_core::native_bridge", harness = %kind, ?dir, %line);
            if let Some(obs) = &observer {
                obs(line, dir);
            }
        });
        ConnectTo::<Client>::connect_to(agent, client).await
    }
}
