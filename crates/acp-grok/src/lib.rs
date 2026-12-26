//! Native ACP bridge for xAI Grok Build (`grok agent stdio`).
//!
//! xAI's `grok` CLI natively implements an ACP stdio server via `grok agent stdio`
//! alongside `_x.ai/*` protocol extensions. This crate wraps it into a strongly-typed
//! [`ConnectTo<Client>`] component with normalized launch options, health probing,
//! and extension detection helpers.

use std::path::PathBuf;

use acp_core::acp::{self, AcpAgentConfig, Client, ConnectTo};
use acp_core::{
    HarnessConfig, HarnessHealth, HarnessKind, LineObserver, NativeAcpBridge, PermissionMode,
    probe_harness,
};
use serde::{Deserialize, Serialize};

/// Grok Build-specific configuration layered on top of [`HarnessConfig`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrokConfig {
    /// Shared harness settings (binary override, model, effort, permission_mode, env, extra_args).
    pub base: HarnessConfig,
    /// Pass `--no-leader` to keep each ACP connection isolated (default `true`).
    pub no_leader: bool,
    /// Optional custom `--leader-socket <path>` (only used when `no_leader == false`).
    pub leader_socket: Option<PathBuf>,
    /// Optional `--agent-profile <path>`.
    pub agent_profile: Option<PathBuf>,
    /// Optional `--plugin-dir <dir>` entries.
    pub plugin_dirs: Vec<PathBuf>,
    /// Optional `--xai-api-base-url <url>` override.
    pub xai_api_base_url: Option<String>,
    /// Enable `--debug` logging.
    pub debug: bool,
    /// Optional `--debug-file <path>`.
    pub debug_file: Option<PathBuf>,
}

impl Default for GrokConfig {
    fn default() -> Self {
        Self {
            base: HarnessConfig::default(),
            no_leader: true,
            leader_socket: None,
            agent_profile: None,
            plugin_dirs: Vec::new(),
            xai_api_base_url: None,
            debug: false,
            debug_file: None,
        }
    }
}

impl From<HarnessConfig> for GrokConfig {
    fn from(base: HarnessConfig) -> Self {
        Self {
            base,
            ..Self::default()
        }
    }
}

impl GrokConfig {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_no_leader(mut self, no_leader: bool) -> Self {
        self.no_leader = no_leader;
        self
    }

    #[must_use]
    pub fn with_agent_profile(mut self, path: impl Into<PathBuf>) -> Self {
        self.agent_profile = Some(path.into());
        self
    }

    #[must_use]
    pub fn with_debug(mut self, debug: bool) -> Self {
        self.debug = debug;
        self
    }

    /// Build the concrete `AcpAgentConfig` for `grok agent [OPTIONS] stdio [OPTIONS]`.
    #[must_use]
    pub fn to_acp_agent_config(&self) -> AcpAgentConfig {
        let binary = self.base.effective_binary(HarnessKind::Grok);
        let mut cfg = AcpAgentConfig::new(binary).arg("agent");

        // Agent-level options (placed before `stdio` subcommand)
        if let Some(model) = &self.base.model {
            cfg = cfg.arg("--model").arg(model.clone());
        }
        if let Some(effort) = &self.base.effort {
            cfg = cfg.arg("--reasoning-effort").arg(effort.clone());
        }
        if matches!(self.base.permission_mode, PermissionMode::AutoApprove) {
            cfg = cfg.arg("--always-approve");
        }
        if self.no_leader {
            cfg = cfg.arg("--no-leader");
        }
        if let Some(profile) = &self.agent_profile {
            cfg = cfg
                .arg("--agent-profile")
                .arg(profile.to_string_lossy().into_owned());
        }
        for dir in &self.plugin_dirs {
            cfg = cfg
                .arg("--plugin-dir")
                .arg(dir.to_string_lossy().into_owned());
        }
        if let Some(url) = &self.xai_api_base_url {
            cfg = cfg.arg("--xai-api-base-url").arg(url.clone());
        }

        // Stdio subcommand + stdio-scoped options
        cfg = cfg.arg("stdio");
        if !self.no_leader
            && let Some(sock) = &self.leader_socket
        {
            cfg = cfg
                .arg("--leader-socket")
                .arg(sock.to_string_lossy().into_owned());
        }
        if self.debug {
            cfg = cfg.arg("--debug");
        }
        if let Some(file) = &self.debug_file {
            cfg = cfg
                .arg("--debug-file")
                .arg(file.to_string_lossy().into_owned());
        }

        NativeAcpBridge::apply_common_config(cfg, &self.base)
    }
}

/// Helper for recognizing xAI Grok Build's `_x.ai/*` ACP protocol extensions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrokExtensionEvent {
    pub method: String,
    pub payload: serde_json::Value,
}

impl GrokExtensionEvent {
    /// Returns `true` if a JSON-RPC extension method belongs to the `_x.ai/` namespace.
    #[must_use]
    pub fn is_xai_method(method: &str) -> bool {
        method.starts_with("_x.ai/")
    }

    #[must_use]
    pub fn parse(method: &str, payload: serde_json::Value) -> Option<Self> {
        Self::is_xai_method(method).then(|| Self {
            method: method.to_owned(),
            payload,
        })
    }
}

/// ACP bridge for xAI Grok Build (`grok agent stdio`).
#[derive(Clone)]
pub struct GrokBridge {
    config: GrokConfig,
    bridge: NativeAcpBridge,
}

impl GrokBridge {
    #[must_use]
    pub fn new(config: GrokConfig) -> Self {
        let agent_cfg = config.to_acp_agent_config();
        let bridge = NativeAcpBridge::new(HarnessKind::Grok, agent_cfg)
            .with_launch_options((&config.base).into());
        Self { config, bridge }
    }

    #[must_use]
    pub fn from_harness_config(config: HarnessConfig) -> Self {
        Self::new(GrokConfig::from(config))
    }

    /// Attach a raw JSON-RPC line observer for tracing/recording.
    #[must_use]
    pub fn with_observer(mut self, observer: LineObserver) -> Self {
        self.bridge = self.bridge.with_observer(observer);
        self
    }

    #[must_use]
    pub fn config(&self) -> &GrokConfig {
        &self.config
    }

    #[must_use]
    pub fn agent_config(&self) -> &AcpAgentConfig {
        self.bridge.agent_config()
    }

    /// Probe whether `grok` is installed locally and report its version.
    pub async fn health(&self) -> HarnessHealth {
        probe_harness(HarnessKind::Grok, &self.config.base).await
    }
}

impl Default for GrokBridge {
    fn default() -> Self {
        Self::new(GrokConfig::default())
    }
}

impl ConnectTo<Client> for GrokBridge {
    async fn connect_to(self, client: impl ConnectTo<acp::Agent>) -> acp::Result<()> {
        if self.config.base.effort.as_deref() == Some("persistent") {
            return Err(acp::Error::invalid_params().data("persistent is Codex only"));
        }
        self.bridge.connect_to(client).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwards_native_launch_options() {
        let bridge = GrokBridge::from_harness_config(
            HarnessConfig::new()
                .with_cwd("/work")
                .with_command_wrapper(["wrap", "one argument"])
                .with_clear_env(true)
                .with_env("KEY", "value"),
        );
        let options = bridge.bridge.launch_options();
        assert_eq!(options.cwd, Some(std::path::Path::new("/work")));
        assert_eq!(options.command_wrapper, ["wrap", "one argument"]);
        assert!(options.clear_env);
        assert_eq!(options.env["KEY"], "value");
    }

    #[test]
    fn builds_default_grok_stdio_args() {
        let bridge = GrokBridge::default();
        let cfg = bridge.agent_config();
        assert_eq!(cfg.command().to_string_lossy(), "grok");
        assert_eq!(cfg.arguments(), &["agent", "--no-leader", "stdio"]);
    }

    #[test]
    fn maps_model_effort_and_always_approve() {
        let config = GrokConfig::from(
            HarnessConfig::new()
                .with_model("grok-code")
                .with_effort("high")
                .with_permission_mode(PermissionMode::AutoApprove),
        );
        let cfg = config.to_acp_agent_config();
        assert_eq!(
            cfg.arguments(),
            &[
                "agent",
                "--model",
                "grok-code",
                "--reasoning-effort",
                "high",
                "--always-approve",
                "--no-leader",
                "stdio",
            ]
        );
    }

    #[test]
    fn recognizes_xai_extension_namespace() {
        assert!(GrokExtensionEvent::is_xai_method("_x.ai/search/update"));
        assert!(!GrokExtensionEvent::is_xai_method("session/update"));
    }
}
