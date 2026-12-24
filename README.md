# acp-universe

Pure-Rust multi-crate Workspace implementing the **Agent Client Protocol (ACP v2)** as the single canonical wire protocol — both an **ACP v2 Server (stdio)** and a **Rust Client SDK** — for four coding-agent harnesses, with built-in **JSONL traffic recording/replay**, **MCP server injection/passthrough**, and **ACP v2 independent background-work tracking**.

All external surfaces (the stdio server and the router SDK) speak ACP v2 only. Version differences are contained inside the harness adapters:

- **Codex / Claude Code** are translated natively to v2 from their private stream protocols.
- **Google Antigravity / xAI Grok Build** ship native ACP servers that currently negotiate **v1 only** (verified against `grok 2.0.25`). `acp-core::native_v1::V1RemoteBackend` drives the v1 subprocess and translates both directions to v2, so callers still see a uniform v2 API.

| Crate | Harness | Strategy |
| :--- | :--- | :--- |
| [`crates/acp-core`](crates/acp-core) | Shared Core | Re-exports `agent-client-protocol` (`5.9`, v2), `HarnessConfig`, `PermissionPolicy`, `JsonLinesProcess`, `NativeAcpBridge`, `RecordingAgent` / `ReplayAgent`, `McpInjectingAgent`, the native-v2 `AgentBackend` / `BackendAgent` / `SessionContext`, `BackgroundWorkTracker`, and the internal v1→v2 `native_v1` adapter |
| [`crates/acp-codex`](crates/acp-codex) | **OpenAI Codex** | Native ACP v2 translator over `codex app-server` (JSON-RPC 2.0 + `config.mcp_servers`) — zero Node.js dependency |
| [`crates/acp-claude`](crates/acp-claude) | **Anthropic Claude Code** | Native ACP v2 translator over `claude -p --input-format stream-json --output-format stream-json` (+ `--mcp-config`) — zero Node.js dependency |
| [`crates/acp-antigravity`](crates/acp-antigravity) | **Google Antigravity** | v2 front over `agy acp --process-per-session` via the internal v1 adapter |
| [`crates/acp-grok`](crates/acp-grok) | **xAI Grok Build** | v2 front over `grok agent stdio` (`_x.ai/*` extension helpers) via the internal v1 adapter |
| [`crates/acp-router`](crates/acp-router) | Multi-Harness Facade | `UniverseAgent`, `HarnessRegistry`, `MiddlewareOptions`, and the v2 `UniverseClient` / `ClientEvent` / `one_shot_prompt` |
| [`crates/acp-cli`](crates/acp-cli) | CLI Binary (`acp-universe`) | `doctor`, `serve`, `replay`, `handshake`, `run` |

## Quick Start

### 1. Check local harness binaries
```bash
cargo run -p acp-cli -- doctor
```

### 2. Run as a standard ACP v2 stdio server (with optional JSONL recording & MCP injection)
```bash
cargo run -p acp-cli -- serve --harness codex
cargo run -p acp-cli -- serve --harness claude --record trace.jsonl
cargo run -p acp-cli -- serve --harness antigravity --mcp-config ./mcp.json
cargo run -p acp-cli -- serve --harness grok
```

### 3. Replay a recorded JSONL trace offline (zero LLM/network cost)
```bash
cargo run -p acp-cli -- replay trace.jsonl
```

### 4. Verify the ACP v2 `initialize` handshake (zero LLM token cost)
```bash
cargo run -p acp-cli -- handshake --harness codex
cargo run -p acp-cli -- handshake --harness claude
cargo run -p acp-cli -- handshake --harness antigravity
cargo run -p acp-cli -- handshake --harness grok
```

### 5. Run a streaming prompt from the CLI (v2 + MCP injection + JSONL trace)
```bash
# Claude Code Dynamic Workflows (Ultracode is strictly Claude-only, independent of effort)
cargo run -p acp-cli -- run \
  --harness claude --effort medium --ultracode \
  --show-thoughts --show-tools "Audit all modules in parallel"

# Codex GPT-6.3 Astra Persistent Mode (+ optional persistent background daemon)
cargo run -p acp-cli -- run \
  --harness codex --model gpt-6.3-astra --effort persistent \
  --goal "Verify test suite and fix regressions" --token-budget 500000 \
  --codex-daemon --show-tools "Start overnight verification"

# Generic run with JSONL recording & MCP server injection
cargo run -p acp-cli -- run \
  --harness codex \
  --record /tmp/session.jsonl \
  --mcp-config '{"mcpServers":{"fs":{"command":"npx","args":["-y","@modelcontextprotocol/server-filesystem","."]}}}' \
  "Summarize this repository"
```

> ACP v2 prompt acceptance is non-blocking: `session/prompt` returns a `messageId`, and
> foreground progress/completion arrive as `state_update` notifications. The CLI waits
> for the terminal `idle` state and reports the `stopReason` plus any still-running
> background tasks.

### 6. Use as a Rust Client SDK (`acp-router`)
```rust
use std::sync::Arc;
use acp_core::{AutoApprovePolicy, HarnessConfig, HarnessKind, parse_mcp_servers};
use acp_router::{ClientOptions, HarnessRegistry, MiddlewareOptions, one_shot_prompt};

let mw = MiddlewareOptions::new()
    .with_record_jsonl("/tmp/acp-trace.jsonl")
    .with_mcp_servers(parse_mcp_servers(r#"{"mcpServers":{"docs":{"type":"http","url":"https://mcp.example.com"}}}"#)?);

let agent = HarnessRegistry::build_with_middleware(HarnessKind::Codex, HarnessConfig::new(), mw)?;
let result = one_shot_prompt(
    agent,
    ".",
    "List files in this directory",
    ClientOptions::new().with_permission_policy(Arc::new(AutoApprovePolicy)),
).await?;
println!("{} (bg tasks: {})", result.text, result.background_work.len());
```

For streaming, use `UniverseClient::connect(agent, options)` which returns
`(UniverseClient, mpsc::UnboundedReceiver<ClientEvent>)`; drive the turn with
`new_session` → `send_prompt_text` and consume `ClientEvent::StateChanged` /
`ClientEvent::SessionUpdate` until an `idle` snapshot.

### 7. Embedding in a host with its own permission UI

Verified by `cargo test --workspace` and by a host (Kyanbasu) driving `ClaudeAgent` and
`CodexAgent` in-process:

- Claude: unless `PermissionMode::AutoApprove`, the CLI runs with
  `--permission-prompts host --permission-prompt-tool stdio`, so tool permission requests
  reach the ACP client as `session/request_permission`. Without the tool flag Claude emits
  `permission_denied` and the client never sees the request.
- Codex: `CodexConfig::strict_mcp_config` exposes only the MCP servers from `session/new`.
  It admits one fresh thread on a dedicated Codex app-server. No CLI version is enforced;
  if a Codex release changes these interfaces, startup checks fail closed and acp-universe
  adapts. A temporary direct-tool catalog preserves model selection and removes code mode
  and delegation. Startup checks the catalog, config, thread features and MCP inventory.
  Foreign thread traffic interrupts the offending thread and closes the session. ACP
  clients can detect this between prompts through
  `session_info_update._meta.acpUniverse.postureViolation`. `thread/start` replies are
  validated for approval policy, sandbox and a user approvals reviewer.
- Approval requests carry structured MCP provenance
  (`acpUniverse.mcpServer.name`, plus source and kind) so a host can recognise its own
  server instead of trusting display text. Codex file-change approvals include the
  matching patch under `subject.toolCall.rawInput.changes`.
- Each connection owns its CLI process group: closing it sends TERM, then KILL.
  Cancelling before the turn id is known is latched. CLI stderr is redacted.
- Standard permission options include `allow_always`; a host that wants once-only
  decisions must refuse it.
- For v1-only upstream harnesses (Grok/Antigravity), the internal adapter synthesises the v2
  foreground state machine; background-work lists are empty because v1 has no equivalent.
