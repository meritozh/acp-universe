# acp-universe

Pure-Rust multi-crate Workspace implementing the **Agent Client Protocol (ACP v1 & draft v2)** — both **ACP Server (stdio)** and **Rust Client SDK** — for four coding-agent harnesses, with built-in **JSONL traffic recording/replay**, **MCP server injection/passthrough**, and **ACP v2 independent background work tracking**.

| Crate | Harness | Strategy |
| :--- | :--- | :--- |
| [`crates/acp-core`](crates/acp-core) | Shared Core | Re-exports `agent-client-protocol` (`5.9`, v1 + v2), `HarnessConfig`, `PermissionPolicy`, `JsonLinesProcess`, `NativeAcpBridge`, `RecordingAgent` / `ReplayAgent`, `McpInjectingAgent`, `BackendAgent` / `BackendAgentV2` / `DualProtocolAgent`, `BackgroundWorkTracker` |
| [`crates/acp-codex`](crates/acp-codex) | **OpenAI Codex** | Pure-Rust dual v1/v2 ACP translator over `codex app-server` (JSON-RPC 2.0 + `config.mcp_servers`) — zero Node.js dependency |
| [`crates/acp-claude`](crates/acp-claude) | **Anthropic Claude Code** | Pure-Rust dual v1/v2 ACP translator over `claude -p --input-format stream-json --output-format stream-json` (+ `--mcp-config`) — zero Node.js dependency |
| [`crates/acp-antigravity`](crates/acp-antigravity) | **Google Antigravity** | Native ACP bridge & normalizer over `agy acp --process-per-session` |
| [`crates/acp-grok`](crates/acp-grok) | **xAI Grok Build** | Native ACP bridge & normalizer over `grok agent stdio` (`_x.ai/*` extension helpers) |
| [`crates/acp-router`](crates/acp-router) | Multi-Harness Facade | `UniverseAgent`, `HarnessRegistry`, `MiddlewareOptions`, `UniverseClient` (v1), `UniverseClientV2` (v2 + background work tracking) |
| [`crates/acp-cli`](crates/acp-cli) | CLI Binary (`acp-universe`) | `doctor`, `serve`, `replay`, `handshake`, `run` |

## Quick Start

### 1. Check local harness binaries
```bash
cargo run -p acp-cli -- doctor
```

### 2. Run as a standard ACP stdio server (with optional JSONL recording & MCP injection)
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

### 4. Verify ACP v1 & v2 `initialize` handshakes (zero LLM token cost)
```bash
cargo run -p acp-cli -- handshake --harness codex --protocol v1
cargo run -p acp-cli -- handshake --harness codex --protocol v2
cargo run -p acp-cli -- handshake --harness claude --protocol v2
cargo run -p acp-cli -- handshake --harness antigravity
cargo run -p acp-cli -- handshake --harness grok
```

### 5. Run a streaming prompt from CLI (v1 or v2 + MCP injection + JSONL trace)
```bash
# Claude Code Dynamic Workflows (Ultracode is strictly Claude-only, independent of effort)
cargo run -p acp-cli -- run \
  --harness claude --protocol v2 --effort medium --ultracode \
  --show-thoughts --show-tools "Audit all modules in parallel"

# Codex GPT-6.3 Astra Persistent Mode (+ optional persistent background daemon)
cargo run -p acp-cli -- run \
  --harness codex --protocol v2 --model gpt-6.3-astra --effort persistent \
  --goal "Verify test suite and fix regressions" --token-budget 500000 \
  --codex-daemon --show-tools "Start overnight verification"

# Generic run with JSONL recording & MCP server injection
cargo run -p acp-cli -- run \
  --harness codex --protocol v2 \
  --record /tmp/session.jsonl \
  --mcp-config '{"mcpServers":{"fs":{"command":"npx","args":["-y","@modelcontextprotocol/server-filesystem","."]}}}' \
  "Summarize this repository"
```

### 6. Use as a Rust Client SDK (`acp-router`)
```rust
use std::sync::Arc;
use acp_core::{AutoApprovePolicy, HarnessConfig, HarnessKind, parse_mcp_servers};
use acp_router::{ClientOptions, HarnessRegistry, MiddlewareOptions, one_shot_prompt_v2};

let mw = MiddlewareOptions::new()
    .with_record_jsonl("/tmp/acp-trace.jsonl")
    .with_mcp_servers(parse_mcp_servers(r#"{"mcpServers":{"docs":{"type":"http","url":"https://mcp.example.com"}}}"#)?);

let agent = HarnessRegistry::build_with_middleware(HarnessKind::Codex, HarnessConfig::new(), mw)?;
let result = one_shot_prompt_v2(
    agent,
    ".",
    "List files in this directory",
    ClientOptions::new().with_permission_policy(Arc::new(AutoApprovePolicy)),
).await?;
println!("{} (bg tasks: {})", result.text, result.background_work.len());
```
