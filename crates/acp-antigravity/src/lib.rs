//! Native ACP bridge for Google Antigravity (`agy acp`).
//!
//! Google Antigravity's `agy` CLI natively implements an ACP stdio server
//! (`agy acp --process-per-session`). This crate wraps it into a strongly-typed
//! [`ConnectTo<Client>`] component with normalized configuration, health probing,
//! and optional wire-level observation.

use std::path::PathBuf;

use acp_core::acp::{self, AcpAgentConfig, Client, ConnectTo};
use acp_core::{
    HarnessConfig, HarnessHealth, HarnessKind, LineObserver, NativeAcpBridge, PermissionMode,
    probe_harness,
};
use serde::{Deserialize, Serialize};

/// Antigravity-specific configuration layered on top of [`HarnessConfig`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AntigravityConfig {
    /// Shared harness settings (binary override, cwd, permissions, add_dirs, env, extra_args).
    pub base: HarnessConfig,
    /// Pass `--process-per-session` (enabled by default, matching the official ACP registry).
    pub process_per_session: bool,
    /// Optional `--agent <name>` flag for selecting a specific Antigravity agent profile.
    pub agent: Option<String>,
    /// Optional `--app-data-dir <path>` override.
    pub app_data_dir: Option<PathBuf>,
    /// Optional `--log-file <path>` override.
    pub log_file: Option<PathBuf>,
    /// Pass `--disable-telemetry`.
    pub disable_telemetry: bool,
    /// Pass `--include-default-customizations=false` when set to `false`.
    pub include_default_customizations: bool,
}

impl Default for AntigravityConfig {
    fn default() -> Self {
        Self {
            base: HarnessConfig::default(),
            process_per_session: true,
            agent: None,
            app_data_dir: None,
            log_file: None,
            disable_telemetry: false,
            include_default_customizations: true,
        }
    }
}

impl From<HarnessConfig> for AntigravityConfig {
    fn from(base: HarnessConfig) -> Self {
        Self {
            base,
            ..Self::default()
        }
    }
}

impl AntigravityConfig {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_process_per_session(mut self, enabled: bool) -> Self {
        self.process_per_session = enabled;
        self
    }

    #[must_use]
    pub fn with_agent(mut self, agent: impl Into<String>) -> Self {
        self.agent = Some(agent.into());
        self
    }

    #[must_use]
    pub fn with_app_data_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.app_data_dir = Some(dir.into());
        self
    }

    #[must_use]
    pub fn with_disable_telemetry(mut self, disabled: bool) -> Self {
        self.disable_telemetry = disabled;
        self
    }

    /// Build the concrete `AcpAgentConfig` used to spawn `agy acp`.
    #[must_use]
    pub fn to_acp_agent_config(&self) -> AcpAgentConfig {
        let binary = self.base.effective_binary(HarnessKind::Antigravity);
        let mut cfg = AcpAgentConfig::new(binary).arg("acp");

        if self.process_per_session {
            cfg = cfg.arg("--process-per-session");
        }
        if matches!(self.base.permission_mode, PermissionMode::AutoApprove) {
            cfg = cfg.arg("--dangerously-skip-permissions");
        }
        if self.base.sandbox {
            cfg = cfg.arg("--sandbox");
        }
        for dir in &self.base.add_dirs {
            cfg = cfg.arg("--add-dir").arg(dir.to_string_lossy().into_owned());
        }
        if let Some(agent) = &self.agent {
            cfg = cfg.arg("--agent").arg(agent.clone());
        }
        if let Some(dir) = &self.app_data_dir {
            cfg = cfg
                .arg("--app-data-dir")
                .arg(dir.to_string_lossy().into_owned());
        }
        if let Some(log) = &self.log_file {
            cfg = cfg
                .arg("--log-file")
                .arg(log.to_string_lossy().into_owned());
        }
        if self.disable_telemetry {
            cfg = cfg.arg("--disable-telemetry");
        }
        if !self.include_default_customizations {
            cfg = cfg.arg("--include-default-customizations=false");
        }

        NativeAcpBridge::apply_common_config(cfg, &self.base)
    }
}

/// ACP bridge for Google Antigravity (`agy acp`).
#[derive(Clone)]
pub struct AntigravityBridge {
    config: AntigravityConfig,
    bridge: NativeAcpBridge,
}

impl AntigravityBridge {
    #[must_use]
    pub fn new(config: AntigravityConfig) -> Self {
        let agent_cfg = config.to_acp_agent_config();
        let bridge = NativeAcpBridge::new(HarnessKind::Antigravity, agent_cfg)
            .with_launch_options((&config.base).into());
        Self { config, bridge }
    }

    #[must_use]
    pub fn from_harness_config(config: HarnessConfig) -> Self {
        Self::new(AntigravityConfig::from(config))
    }

    /// Attach a raw JSON-RPC line observer for tracing/recording.
    #[must_use]
    pub fn with_observer(mut self, observer: LineObserver) -> Self {
        self.bridge = self.bridge.with_observer(observer);
        self
    }

    #[must_use]
    pub fn config(&self) -> &AntigravityConfig {
        &self.config
    }

    #[must_use]
    pub fn agent_config(&self) -> &AcpAgentConfig {
        self.bridge.agent_config()
    }

    /// Probe whether `agy` is installed locally and report its version.
    pub async fn health(&self) -> HarnessHealth {
        probe_harness(HarnessKind::Antigravity, &self.config.base).await
    }
}

impl Default for AntigravityBridge {
    fn default() -> Self {
        Self::new(AntigravityConfig::default())
    }
}

impl ConnectTo<Client> for AntigravityBridge {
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
        let bridge = AntigravityBridge::from_harness_config(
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
    fn builds_default_agy_acp_args() {
        let bridge = AntigravityBridge::default();
        let cfg = bridge.agent_config();
        assert_eq!(cfg.command().to_string_lossy(), "agy");
        assert_eq!(cfg.arguments(), &["acp", "--process-per-session"]);
    }

    #[test]
    fn maps_auto_approve_and_sandbox() {
        let mut config = AntigravityConfig::from(
            HarnessConfig::new()
                .with_permission_mode(PermissionMode::AutoApprove)
                .with_sandbox(true),
        );
        config.disable_telemetry = true;
        let cfg = config.to_acp_agent_config();
        assert_eq!(
            cfg.arguments(),
            &[
                "acp",
                "--process-per-session",
                "--dangerously-skip-permissions",
                "--sandbox",
                "--disable-telemetry",
            ]
        );
    }
}
