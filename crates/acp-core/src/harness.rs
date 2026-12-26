use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Supported coding-agent harnesses in `acp-universe`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HarnessKind {
    Codex,
    Claude,
    Antigravity,
    Grok,
}

impl HarnessKind {
    /// All supported harness kinds in canonical order.
    pub const ALL: [HarnessKind; 4] = [
        HarnessKind::Codex,
        HarnessKind::Claude,
        HarnessKind::Antigravity,
        HarnessKind::Grok,
    ];

    /// Canonical CLI identifier (`codex`, `claude`, `antigravity`, `grok`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Antigravity => "antigravity",
            Self::Grok => "grok",
        }
    }

    /// Human-readable display name.
    #[must_use]
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Codex => "OpenAI Codex",
            Self::Claude => "Anthropic Claude Code",
            Self::Antigravity => "Google Antigravity",
            Self::Grok => "xAI Grok Build",
        }
    }

    /// Default executable name searched on `$PATH`.
    #[must_use]
    pub const fn default_binary(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Antigravity => "agy",
            Self::Grok => "grok",
        }
    }

    /// Whether the upstream CLI natively implements an ACP stdio server.
    #[must_use]
    pub const fn is_native_acp(self) -> bool {
        match self {
            Self::Antigravity | Self::Grok => true,
            Self::Codex | Self::Claude => false,
        }
    }

    /// Short description of the transport/protocol strategy used by this workspace.
    #[must_use]
    pub const fn transport_mode(self) -> &'static str {
        match self {
            Self::Codex => "Rust ACP translator over `codex app-server` (JSON-RPC 2.0)",
            Self::Claude => {
                "Rust ACP translator over `claude -p --input-format stream-json --output-format stream-json`"
            }
            Self::Antigravity => "Native ACP bridge/proxy over `agy acp --process-per-session`",
            Self::Grok => "Native ACP bridge/proxy over `grok agent stdio`",
        }
    }
}

impl fmt::Display for HarnessKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for HarnessKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "codex" | "openai-codex" | "codex-acp" => Ok(Self::Codex),
            "claude" | "claude-code" | "claudecode" | "claude-acp" => Ok(Self::Claude),
            "antigravity" | "agy" | "antigravity-acp" => Ok(Self::Antigravity),
            "grok" | "grok-build" | "grok-acp" => Ok(Self::Grok),
            other => Err(format!(
                "unknown harness `{other}`; expected one of: codex, claude, antigravity, grok"
            )),
        }
    }
}

/// Normalized permission/approval posture across all four harnesses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PermissionMode {
    /// Prompt the ACP client whenever a tool/command needs approval.
    #[default]
    Ask,
    /// Auto-accept file edits, prompt on risky shell/network actions.
    AcceptEdits,
    /// Auto-approve all tool calls without prompting (use with caution).
    AutoApprove,
    /// Planning/read-only mode where mutating actions are disallowed.
    Plan,
}

impl FromStr for PermissionMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ask" | "default" | "manual" => Ok(Self::Ask),
            "accept-edits" | "acceptedits" => Ok(Self::AcceptEdits),
            "auto" | "auto-approve" | "yolo" | "bypass" => Ok(Self::AutoApprove),
            "plan" | "read-only" | "readonly" => Ok(Self::Plan),
            other => Err(format!(
                "unknown permission mode `{other}`; expected: ask, accept-edits, auto-approve, plan"
            )),
        }
    }
}

/// Common launch/runtime configuration shared across all harnesses.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HarnessConfig {
    /// Optional explicit path to the underlying CLI binary.
    pub binary_path: Option<PathBuf>,
    /// Working directory for sessions (defaults to current directory when unset).
    pub cwd: Option<PathBuf>,
    /// Optional model identifier override.
    pub model: Option<String>,
    /// Optional reasoning effort (`low`, `medium`, `high`, `xhigh`, `max`).
    pub effort: Option<String>,
    /// Normalized permission mode.
    pub permission_mode: PermissionMode,
    /// Additional workspace directories to grant access to.
    pub add_dirs: Vec<PathBuf>,
    /// Additional raw CLI arguments forwarded to the underlying executable.
    pub extra_args: Vec<String>,
    /// Prefix argv before the executable and its arguments, without a shell.
    #[serde(default)]
    pub command_wrapper: Vec<String>,
    /// Remove inherited environment variables before applying `env`.
    #[serde(default)]
    pub clear_env: bool,
    /// Extra environment variables for the child process.
    pub env: BTreeMap<String, String>,
    /// Enable sandbox where supported by the underlying CLI.
    pub sandbox: bool,
}

impl HarnessConfig {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_binary(mut self, path: impl Into<PathBuf>) -> Self {
        self.binary_path = Some(path.into());
        self
    }

    #[must_use]
    pub fn with_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    #[must_use]
    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    #[must_use]
    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = Some(effort.into());
        self
    }

    #[must_use]
    pub fn with_permission_mode(mut self, mode: PermissionMode) -> Self {
        self.permission_mode = mode;
        self
    }

    #[must_use]
    pub fn with_sandbox(mut self, enabled: bool) -> Self {
        self.sandbox = enabled;
        self
    }

    #[must_use]
    pub fn with_arg(mut self, arg: impl Into<String>) -> Self {
        self.extra_args.push(arg.into());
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

    #[must_use]
    pub fn with_env(mut self, key: impl Into<String>, val: impl Into<String>) -> Self {
        self.env.insert(key.into(), val.into());
        self
    }

    /// Resolve effective binary path or default command name for a harness.
    #[must_use]
    pub fn effective_binary(&self, kind: HarnessKind) -> PathBuf {
        self.binary_path
            .clone()
            .unwrap_or_else(|| PathBuf::from(kind.default_binary()))
    }
}

/// Local availability and version probe result for a harness.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HarnessHealth {
    pub kind: HarnessKind,
    pub display_name: String,
    pub native_acp: bool,
    pub transport_mode: String,
    pub binary_path: Option<PathBuf>,
    pub version: Option<String>,
    pub available: bool,
    pub note: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_harness_aliases() {
        assert_eq!("codex".parse::<HarnessKind>().unwrap(), HarnessKind::Codex);
        assert_eq!(
            "claude-code".parse::<HarnessKind>().unwrap(),
            HarnessKind::Claude
        );
        assert_eq!(
            "agy".parse::<HarnessKind>().unwrap(),
            HarnessKind::Antigravity
        );
        assert_eq!(
            "grok-build".parse::<HarnessKind>().unwrap(),
            HarnessKind::Grok
        );
        assert!("unknown".parse::<HarnessKind>().is_err());
    }
}
