use std::sync::Arc;

use crate::BackendAgent;
use crate::acp::{self, AcpAgentConfig, Client, ConnectTo, LineDirection};
use crate::harness::{HarnessConfig, HarnessKind};
use crate::native_v1::V1RemoteBackend;

/// Callback invoked for every raw JSON-RPC line passing through a native ACP bridge.
pub type LineObserver = Arc<dyn Fn(&str, LineDirection) + Send + Sync + 'static>;

/// Reusable ACP bridge component for harnesses that natively speak ACP over stdio
/// (`agy acp`, `grok agent stdio`).
///
/// Exposes ACP v2 over stdio or in-process. The bridge handles the native v1
/// connection internally. An explicit line observer sees the upstream traffic.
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
        let backend = V1RemoteBackend::new(self.kind, self.agent_config, self.observer);
        BackendAgent::new(backend).connect_to(client).await
    }
}
