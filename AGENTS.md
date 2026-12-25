# AGENTS.md

Repository instructions for AI coding agents working in `acp-universe`.
(`CLAUDE.md` is a relative symlink to this file; always edit `AGENTS.md`.)

## Project Overview

`acp-universe` is a pure-Rust Cargo workspace (Edition 2024) implementing **Agent Client Protocol (ACP v1 & draft v2)** — both **ACP stdio servers** and a **Rust Client SDK** — for four coding-agent harnesses with zero Node.js runtime dependencies:

| Crate | Role |
| :--- | :--- |
| `crates/acp-core` | Core protocol glue re-exporting `agent-client-protocol` (`5.9`), `HarnessConfig`, `PermissionPolicy`, `JsonLinesProcess`, `NativeAcpBridge`, `RecordingAgent` / `ReplayAgent`, `McpInjectingAgent`, `AgentBackend`, `BackendAgent` (v1), `BackendAgentV2` (v2), `DualProtocolAgent`, and `BackgroundWorkTracker`. |
| `crates/acp-codex` | Pure-Rust dual v1/v2 ACP translator over `codex app-server` (and `codex app-server proxy` for daemon mode). |
| `crates/acp-claude` | Pure-Rust dual v1/v2 ACP translator over `claude -p --verbose --input-format stream-json --output-format stream-json --include-partial-messages`. |
| `crates/acp-antigravity` | Native ACP bridge over `agy acp --process-per-session`. |
| `crates/acp-grok` | Native ACP bridge over `grok agent [OPTIONS] stdio` plus `_x.ai/*` extension helpers. |
| `crates/acp-router` | Unified facade: `UniverseAgent`, `HarnessRegistry`, `MiddlewareOptions`, `UniverseClient` (v1), and `UniverseClientV2` (v2). |
| `crates/acp-panel` | Headless single-conversation ACP v2 worker, host lifecycle hooks, permission handling and serializable snapshots. |
| `crates/acp-cli` | Single binary `acp-universe` (`doctor`, `serve`, `replay`, `handshake`, `run`). |

## Standing Architectural Rules

### 1. Dependency & SDK Discipline
- Keep reusable UI under `packages/` as TSX-only nshm modules with `nsh.json` exports. Keep native bridges and styling in hosts. Do not add npm manifests or Node dependencies. Verify panel changes with `cd packages/acp-panel-harness && nsh check && nsh test && nsh build --release`.
- Import ACP SDK & schema types through `acp-core` (`acp_core::acp`, `acp_core::schema`, `acp_core::acp_v2`, `acp_core::schema_v2`).
- Do **not** add a direct `agent-client-protocol-schema` dependency to crates; `agent-client-protocol` pins an exact schema version.
- Do not introduce Node.js / npm / npx runtime dependencies for `acp-codex` or `acp-claude`.

### 2. Strict ACP Protocol Compliance
- Never break standard ACP v1/v2 wire shapes or violate graceful degradation for generic ACP clients (Zed, JetBrains, Neovim, T3 Code).
- Custom extension RPC methods **must** start with `_` (`ExtRequest` / `UntypedMessage`) and be advertised in `initialize` `capabilities._meta`. Unknown non-`_` methods must return JSON-RPC `-32601 Method not found`.
- Custom structured telemetry belongs in `_meta` (e.g., `_meta["anthropic/workflow"]`) or `BackgroundWork::Other("_vendor/...", ...)`, never in ad-hoc top-level keys.
- Use `Channel::duplex()` + `TransportFrame` for cross-harness transport middleware (`RecordingAgent`, `McpInjectingAgent`) so middleware stays transparent across all 4 harnesses and both ACP v1 & v2.

### 3. Strict Harness Feature Isolation
- **Claude Code only**: `ultracode` (Dynamic Workflows toggle), `--ultracode`, `--forward-subagent-text`, and `_anthropic/workflow/*` belong exclusively to `acp-claude`. `ultracode` must remain an independent boolean `SessionConfigOption`, never coupled to `thought_level`. Non-Claude harnesses must reject `ultracode` (`-32602` at RPC, error at CLI).
- **Codex only**: `thought_level = "persistent"` (GPT-6.3 Astra Persistent Mode), `_codex/goal/set|get|clear` (`thread/goal/*`), `_codex/persistent_goal` background work, `--goal`, `--token-budget`, and `--codex-daemon` / `--codex-sock` belong exclusively to `acp-codex`.
- **Grok only**: `_x.ai/*` namespace helpers belong exclusively to `acp-grok`.

### 4. Stdio & Concurrency Hygiene
- ACP stdio servers own `stdout` exclusively for newline-delimited JSON-RPC 2.0. Never write logs, debug prints, or banners to `stdout` (always use `tracing` configured to `stderr`).
- In `acp-core/src/server.rs`, await fast lifecycle requests (`initialize`, `session/new`, `session/load`, `session/set_mode`, `session/set_config_option`) inline so immediate-EOF pipes do not drop replies; spawn `session/prompt` asynchronously so concurrent `session/cancel` and `session/request_permission` round-trips never deadlock.
- Always keep `JsonLinesProcess` stderr tail capture active so subprocess exit errors include diagnostic stderr context.

## Verification & Workflow

Run before finishing any code change:

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

Non-billable live smoke checks against local CLIs (zero LLM token cost):

```bash
cargo run -p acp-cli -- doctor
cargo run -p acp-cli -- handshake --harness codex --protocol v2
cargo run -p acp-cli -- handshake --harness claude --protocol v2 --ultracode
cargo run -p acp-cli -- handshake --harness antigravity
cargo run -p acp-cli -- handshake --harness grok
```

### Testing Conventions
- Add focused unit tests alongside protocol translators (`protocol.rs` / `lib.rs`).
- Add end-to-end tests using mock Python/shell subprocesses or `ReplayAgent` in `crates/acp-router/tests/conformance.rs` to verify full wire framing, permission round-trips, MCP injection, and ACP v2 background work without invoking billable LLM turns.
- When updating Codex `app-server` translations, verify wire fields against `codex app-server generate-json-schema --out /tmp/codex-app-server-schema`.
