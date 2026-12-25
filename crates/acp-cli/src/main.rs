use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use acp_core::acp::{Client, DynConnectTo};
use acp_core::schema as v2;
use acp_core::{
    AutoApprovePolicy, AutoRejectPolicy, HarnessConfig, HarnessKind, PermissionMode,
    PermissionPolicy, ReplayAgent, RuleBasedPolicy, parse_mcp_servers, serve_stdio,
};
use acp_router::{
    ClaudeAgent, ClaudeConfig, ClientEvent, ClientOptions, CodexAgent, CodexConfig,
    HarnessRegistry, MiddlewareOptions, UniverseClient,
};
use anyhow::{Context, Result, bail};
use clap::{Args, Parser};

#[derive(Parser)]
#[command(
    name = "acp-universe",
    version,
    about = "Unified Rust ACP v2 Server & Client for Codex, Claude Code, Antigravity, and Grok"
)]
struct Cli {
    /// Increase diagnostic verbosity (logs are always emitted to stderr so stdout stays clean for ACP JSON-RPC)
    #[arg(short, long, global = true)]
    verbose: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(clap::Subcommand)]
enum Commands {
    /// Inspect local availability, paths, and versions of all four harnesses
    Doctor {
        /// Print machine-readable JSON output
        #[arg(long)]
        json: bool,
    },

    /// Expose a harness as a standard ACP v2 JSON-RPC server over stdio
    Serve {
        #[command(flatten)]
        target: HarnessArgs,
    },

    /// Serve a previously recorded JSONL ACP trace as an offline deterministic stdio server
    Replay {
        /// Path to the JSONL traffic recording created via `--record`
        trace: PathBuf,

        /// Optional per-message pacing delay in milliseconds
        #[arg(long, default_value_t = 0)]
        delay_ms: u64,
    },

    /// Perform an ACP v2 `initialize` handshake against a harness and print negotiated capabilities
    Handshake {
        #[command(flatten)]
        target: HarnessArgs,

        /// Print full InitializeResponse as JSON
        #[arg(long)]
        json: bool,
    },

    /// Run a one-shot streaming prompt via the Rust ACP v2 Client SDK
    Run {
        #[command(flatten)]
        target: HarnessArgs,

        /// Print internal reasoning/thinking chunks to stderr
        #[arg(long)]
        show_thoughts: bool,

        /// Print tool call lifecycle, subagents, and background work events to stderr
        #[arg(long)]
        show_tools: bool,

        /// Codex-only: attach a GPT-6.3 Astra Persistent Goal objective via `_codex/goal/set`
        #[arg(long)]
        goal: Option<String>,

        /// Codex-only: optional token budget for `--goal`
        #[arg(long)]
        token_budget: Option<i64>,

        /// Prompt text to send to the agent
        prompt: String,
    },
}

#[derive(Args, Debug, Clone)]
struct HarnessArgs {
    /// Target harness (`codex`, `claude`, `antigravity`, `grok`)
    #[arg(short = 'H', long, value_name = "HARNESS")]
    harness: HarnessKind,

    /// Optional explicit path to the underlying harness CLI binary
    #[arg(long)]
    binary: Option<PathBuf>,

    /// Working directory for sessions (defaults to current directory)
    #[arg(long)]
    cwd: Option<PathBuf>,

    /// Optional model identifier override
    #[arg(short, long)]
    model: Option<String>,

    /// Optional reasoning effort (`low`, `medium`, `high`, `xhigh`, `max`, or Codex `persistent`)
    #[arg(long)]
    effort: Option<String>,

    /// Claude Code only: enable Dynamic Workflows (`ultracode`) independently of effort level
    #[arg(long)]
    ultracode: bool,

    /// Codex only: connect to the persistent background `codex app-server daemon` via `proxy`
    #[arg(long)]
    codex_daemon: bool,

    /// Codex only: custom Unix socket path for `--codex-daemon`
    #[arg(long)]
    codex_sock: Option<PathBuf>,

    /// Normalized permission mode (`ask`, `accept-edits`, `auto-approve`, `plan`)
    #[arg(long, default_value = "ask")]
    permission_mode: PermissionMode,

    /// Enable sandbox where supported
    #[arg(long)]
    sandbox: bool,

    /// Additional workspace directories to grant access to (repeatable)
    #[arg(long = "add-dir")]
    add_dirs: Vec<PathBuf>,

    /// Extra raw CLI arguments passed through to the underlying harness (repeatable)
    #[arg(long = "extra-arg")]
    extra_args: Vec<String>,

    /// Record all bidirectional ACP JSON-RPC traffic to a JSONL file
    #[arg(long, value_name = "FILE")]
    record: Option<PathBuf>,

    /// Inject MCP servers from inline JSON or a `.json` file path (repeatable; supports ACP array or `{"mcpServers":{...}}`)
    #[arg(long = "mcp-config", value_name = "JSON_OR_PATH")]
    mcp_configs: Vec<String>,
}

impl HarnessArgs {
    fn validate_harness_flags(&self) -> Result<()> {
        if self.effort.as_deref() == Some("persistent") && self.harness != HarnessKind::Codex {
            bail!("`--effort persistent` is only supported with `--harness codex`");
        }
        if self.ultracode && self.harness != HarnessKind::Claude {
            bail!("`--ultracode` is only supported with `--harness claude`");
        }
        if (self.codex_daemon || self.codex_sock.is_some()) && self.harness != HarnessKind::Codex {
            bail!("`--codex-daemon` / `--codex-sock` are only supported with `--harness codex`");
        }
        Ok(())
    }

    fn build_agent(&self) -> Result<DynConnectTo<Client>> {
        self.validate_harness_flags()?;
        let base = self.to_config();
        let mw = self.to_middleware()?;

        match self.harness {
            HarnessKind::Claude => {
                let mut cfg = ClaudeConfig::from(base);
                cfg.ultracode = self.ultracode;
                Ok(mw.wrap(ClaudeAgent::new(cfg))?)
            }
            HarnessKind::Codex => {
                let mut cfg = CodexConfig::from(base);
                cfg.use_daemon = self.codex_daemon;
                cfg.daemon_socket = self.codex_sock.clone();
                Ok(mw.wrap(CodexAgent::new(cfg))?)
            }
            other => Ok(HarnessRegistry::build_with_middleware(other, base, mw)?),
        }
    }

    fn to_config(&self) -> HarnessConfig {
        let mut cfg = HarnessConfig::new()
            .with_permission_mode(self.permission_mode)
            .with_sandbox(self.sandbox);
        if let Some(bin) = &self.binary {
            cfg = cfg.with_binary(bin.clone());
        }
        if let Some(cwd) = &self.cwd {
            cfg = cfg.with_cwd(cwd.clone());
        }
        if let Some(model) = &self.model {
            cfg = cfg.with_model(model.clone());
        }
        if let Some(effort) = &self.effort {
            cfg = cfg.with_effort(effort.clone());
        }
        cfg.add_dirs = self.add_dirs.clone();
        cfg.extra_args = self.extra_args.clone();
        cfg
    }

    fn to_middleware(&self) -> Result<MiddlewareOptions> {
        let mut mw = MiddlewareOptions::new();
        if let Some(path) = &self.record {
            mw = mw.with_record_jsonl(path.clone());
        }
        let mut servers: Vec<v2::McpServer> = Vec::new();
        for raw in &self.mcp_configs {
            let parsed = parse_mcp_servers(raw).context("failed parsing --mcp-config")?;
            servers.extend(parsed);
        }
        if !servers.is_empty() {
            mw = mw.with_mcp_servers(servers);
        }
        Ok(mw)
    }

    fn client_permission_policy(&self) -> Arc<dyn PermissionPolicy> {
        match self.permission_mode {
            PermissionMode::AutoApprove => Arc::new(AutoApprovePolicy),
            PermissionMode::AcceptEdits => Arc::new(RuleBasedPolicy::accept_edits_preset()),
            PermissionMode::Ask | PermissionMode::Plan => Arc::new(AutoRejectPolicy),
        }
    }
}

fn init_tracing(verbose: bool) {
    let default_filter = if verbose { "debug" } else { "warn" };
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .with_target(false)
        .init();
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(cli.verbose);

    match cli.command {
        Commands::Doctor { json } => run_doctor(json).await,
        Commands::Serve { target } => {
            let agent = target.build_agent()?;
            serve_stdio(agent)
                .await
                .with_context(|| format!("ACP stdio server failed for {}", target.harness))
        }
        Commands::Replay { trace, delay_ms } => {
            let agent = ReplayAgent::from_jsonl_file(&trace)
                .with_context(|| format!("failed loading JSONL trace {}", trace.display()))?
                .with_delay(Duration::from_millis(delay_ms));
            serve_stdio(agent).await.context("ACP replay server failed")
        }
        Commands::Handshake { target, json } => run_handshake(target, json).await,
        Commands::Run {
            target,
            show_thoughts,
            show_tools,
            goal,
            token_budget,
            prompt,
        } => {
            run_prompt(
                target,
                show_thoughts,
                show_tools,
                goal,
                token_budget,
                prompt,
            )
            .await
        }
    }
}

async fn run_doctor(as_json: bool) -> Result<()> {
    let report = HarnessRegistry::probe_all(&HarnessConfig::default()).await;
    if as_json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    println!(
        "{:<13} {:<6} {:<10} {:<26} BINARY",
        "HARNESS", "READY", "MODE", "VERSION"
    );
    println!("{}", "-".repeat(92));
    for h in report {
        let ready = if h.available { "yes" } else { "no" };
        let mode = if h.native_acp { "native" } else { "rust-acp" };
        let ver = h.version.unwrap_or_else(|| "-".to_owned());
        let bin = h
            .binary_path
            .map(|p| p.display().to_string())
            .or(h.note)
            .unwrap_or_else(|| "-".to_owned());
        println!(
            "{:<13} {:<6} {:<10} {:<26} {}",
            h.kind.as_str(),
            ready,
            mode,
            ver,
            bin
        );
    }
    Ok(())
}

async fn run_handshake(target: HarnessArgs, as_json: bool) -> Result<()> {
    let agent = target.build_agent()?;
    let options = ClientOptions::new().with_permission_policy(target.client_permission_policy());

    let (client, _events) = UniverseClient::connect(agent, options)
        .await
        .with_context(|| format!("ACP v2 handshake failed for {}", target.harness))?;
    let init = client.initialize_response().clone();
    let _ = client.close().await;

    if as_json {
        println!("{}", serde_json::to_string_pretty(&init)?);
    } else {
        println!("Harness:          {}", target.harness.display_name());
        println!("Protocol Version: {:?}", init.protocol_version);
        println!("Agent Info:       {:?}", init.info);
        println!("Capabilities:     {:?}", init.capabilities);
    }
    Ok(())
}

async fn run_prompt(
    target: HarnessArgs,
    show_thoughts: bool,
    show_tools: bool,
    goal: Option<String>,
    token_budget: Option<i64>,
    prompt: String,
) -> Result<()> {
    if (goal.is_some() || token_budget.is_some()) && target.harness != HarnessKind::Codex {
        bail!("`--goal` / `--token-budget` are only supported with `--harness codex`");
    }
    let cwd = target
        .cwd
        .clone()
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
    let agent = target.build_agent()?;
    let options = ClientOptions::new().with_permission_policy(target.client_permission_policy());

    let (client, mut events) = UniverseClient::connect(agent, options)
        .await
        .with_context(|| format!("failed to connect to {}", target.harness))?;
    let session_id = client
        .new_session(cwd, Vec::new())
        .await
        .context("failed to create ACP v2 session")?;
    if let Some(objective) = goal.as_deref() {
        if target.effort.is_none() {
            let _ = client
                .set_thought_level(session_id.clone(), "persistent")
                .await;
        }
        client
            .set_codex_goal(&session_id, objective, token_budget)
            .await
            .context("failed setting Codex Persistent Goal via _codex/goal/set")?;
    }
    let _accepted = client
        .send_prompt_text(session_id.clone(), prompt)
        .await
        .context("ACP v2 session/prompt failed")?;

    let mut stdout = io::stdout();
    let mut observed_active = false;
    let mut terminal = None;
    let mut remaining_bg = 0usize;

    while let Some(ev) = events.recv().await {
        match ev {
            ClientEvent::StateChanged {
                session_id: sid,
                snapshot,
            } if sid == session_id => {
                if show_tools {
                    eprintln!(
                        "[state] {:?} background_tasks={}",
                        snapshot.foreground,
                        snapshot.active_background_count()
                    );
                }
                if snapshot.is_idle() && observed_active {
                    remaining_bg = snapshot.active_background_count();
                    terminal = Some(snapshot.stop_reason);
                    break;
                }
                if !snapshot.is_idle() {
                    observed_active = true;
                }
            }
            ClientEvent::SessionUpdate {
                session_id: sid,
                update,
            } if sid == session_id && observed_active => match *update {
                v2::SessionUpdate::AgentMessageChunk(chunk) => {
                    if let v2::ContentBlock::Text(t) = chunk.content {
                        let _ = write!(stdout, "{}", t.text);
                        let _ = stdout.flush();
                    }
                }
                v2::SessionUpdate::AgentThoughtChunk(chunk) if show_thoughts => {
                    if let v2::ContentBlock::Text(t) = chunk.content {
                        eprint!("[thought] {}", t.text);
                    }
                }
                v2::SessionUpdate::ToolCallUpdate(upd) if show_tools => {
                    eprintln!(
                        "[tool] {} status={:?}",
                        upd.tool_call_id,
                        upd.status.value()
                    );
                }
                v2::SessionUpdate::SubagentUpdate(sub) if show_tools => {
                    eprintln!("[subagent] {} title={:?}", sub.session_id, sub.title);
                }
                _ => {}
            },
            _ => {}
        }
    }

    let _ = client.close_session(session_id).await;
    let _ = client.close().await;
    let stop_reason = terminal.context("connection lost before terminal idle")?;
    println!();
    eprintln!(
        "stop_reason: {:?}, active_background_tasks: {}",
        stop_reason, remaining_bg
    );
    if matches!(stop_reason, Some(v2::StopReason::Error(_))) {
        bail!("ACP prompt execution failed");
    }

    Ok(())
}
