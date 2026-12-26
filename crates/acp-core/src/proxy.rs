use std::path::PathBuf;
use std::sync::Arc;

use crate::acp::{self, AcpAgentConfig, Client, ConnectTo, LineDirection};
use crate::harness::{HarnessConfig, HarnessKind};
use crate::native_v1::V1RemoteBackend;
use crate::{BackendAgent, SpawnOptions};

/// Callback invoked for every raw JSON-RPC line passing through a native ACP bridge.
pub type LineObserver = Arc<dyn Fn(&str, LineDirection) + Send + Sync + 'static>;

/// Reusable ACP bridge component for harnesses that natively speak ACP over stdio
/// (`agy acp`, `grok agent stdio`).
///
/// Exposes ACP v2 over stdio or in-process. The bridge handles the native v1
/// connection internally. An explicit line observer sees the upstream traffic.
#[derive(Clone)]
pub struct NativeAcpBridge {
    kind: Option<HarnessKind>,
    pub(crate) name: String,
    command_wrapper: Vec<String>,
    cwd: Option<PathBuf>,
    clear_env: bool,
    agent_config: AcpAgentConfig,
    pub(crate) observer: Option<LineObserver>,
}

impl NativeAcpBridge {
    #[must_use]
    pub fn new(kind: HarnessKind, agent_config: AcpAgentConfig) -> Self {
        Self {
            kind: Some(kind),
            ..Self::custom(kind.display_name(), agent_config)
        }
    }

    /// Wrap any ACP v1 stdio agent without enabling a built-in harness namespace.
    #[must_use]
    pub fn custom(name: impl Into<String>, agent_config: AcpAgentConfig) -> Self {
        Self {
            kind: None,
            name: name.into(),
            command_wrapper: Vec::new(),
            cwd: None,
            clear_env: false,
            agent_config,
            observer: None,
        }
    }

    #[must_use]
    pub fn with_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    #[must_use]
    pub fn with_command_wrapper(
        mut self,
        argv: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.command_wrapper = argv.into_iter().map(Into::into).collect();
        self
    }

    #[must_use]
    pub fn with_clear_env(mut self, clear: bool) -> Self {
        self.clear_env = clear;
        self
    }

    /// Set the execution environment, retaining any agent-specific variables.
    #[must_use]
    pub fn with_launch_options(mut self, options: SpawnOptions<'_>) -> Self {
        self.cwd = options.cwd.map(PathBuf::from);
        self.command_wrapper = options.command_wrapper.to_vec();
        self.clear_env = options.clear_env;
        self.agent_config = self.agent_config.envs(options.env);
        self
    }

    #[must_use]
    pub fn launch_options(&self) -> SpawnOptions<'_> {
        SpawnOptions {
            cwd: self.cwd.as_deref(),
            command_wrapper: &self.command_wrapper,
            clear_env: self.clear_env,
            env: self.agent_config.environment(),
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

    /// Built-in harness identity, absent for a custom agent.
    #[must_use]
    pub const fn kind(&self) -> Option<HarnessKind> {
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
        let backend = V1RemoteBackend::new(self);
        BackendAgent::new(backend).connect_to(client).await
    }
}
