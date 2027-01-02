# acp-universe

Pure-Rust multi-crate Workspace implementing the **Agent Client Protocol (ACP v2)** as the single canonical wire protocol — both an **ACP v2 Server (stdio)** and a **Rust Client SDK** — for four coding-agent harnesses, with built-in **JSONL traffic recording/replay**, **MCP server injection/passthrough**, and **ACP v2 independent background-work tracking**.

All external surfaces (the stdio server and the router SDK) speak ACP v2 only. Version differences are contained inside the harness adapters:

- **Codex / Claude Code** are translated natively to v2 from their private stream protocols.
- **Google Antigravity / xAI Grok Build** ship native ACP servers that currently negotiate **v1 only** (verified against `grok 2.0.25`). The private adapter inside `NativeAcpBridge` drives the v1 subprocess and translates both directions to v2, so callers still see a uniform v2 API.

| Crate | Harness | Strategy |
| :--- | :--- | :--- |
| [`crates/acp-core`](crates/acp-core) | Shared Core | Re-exports `agent-client-protocol` (`5.9`, v2), `HarnessConfig`, `PermissionPolicy`, `JsonLinesProcess`, `NativeAcpBridge`, `RecordingAgent` / `ReplayAgent`, `McpInjectingAgent`, the native-v2 `AgentBackend` / `BackendAgent` / `SessionContext`, `BackgroundWorkTracker`, and the internal v1→v2 `native_v1` adapter |
| [`crates/acp-codex`](crates/acp-codex) | **OpenAI Codex** | Native ACP v2 translator over `codex app-server` (JSON-RPC 2.0 + `config.mcp_servers`) — zero Node.js dependency |
| [`crates/acp-claude`](crates/acp-claude) | **Anthropic Claude Code** | Native ACP v2 translator over `claude -p --input-format stream-json --output-format stream-json` (+ `--mcp-config`) — zero Node.js dependency |
| [`crates/acp-antigravity`](crates/acp-antigravity) | **Google Antigravity** | v2 front over `agy acp --process-per-session` via the internal v1 adapter |
| [`crates/acp-grok`](crates/acp-grok) | **xAI Grok Build** | v2 front over `grok agent stdio` (`_x.ai/*` extension helpers) via the internal v1 adapter |
| [`crates/acp-router`](crates/acp-router) | Multi-Harness Facade | `UniverseAgent`, `HarnessRegistry`, `MiddlewareOptions`, and the v2 `UniverseClient` / `ClientEvent` / `one_shot_prompt` |
| [`crates/acp-panel`](crates/acp-panel) | GUI hosts | Single-conversation worker with optional Claude and Codex adapters, permission cards and watch snapshots |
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
> background tasks at that point. A terminal `error` or disconnect before completion
> gives `run` a nonzero exit status. Closing the session stops its remaining work.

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

For streaming, `UniverseClient::connect(agent, options)` returns the client and an
event receiver. Use `new_session_with_response` for initial configuration options,
or `new_session` for the ID alone. After `send_prompt_text`, wait for a non-idle
state followed by `idle`. The first idle snapshot belongs to session setup.
`one_shot_prompt` keeps every tool update in wire order, including status and output.

- Use `send_prompt` with a v2 `PromptRequest` to set an `idempotencyKey`. A retry
  returns the original `messageId` without a second execution or event stream.
  A different prompt while busy is rejected. The adapter keeps keys for the active
  session only. Do not retry automatically after close or a lost connection.
- `resume_session` attaches without replay. Use `resume_session_with_request` with
  `replayFrom: {"type":"start"}` for history on native bridges supporting upstream
  `session/load`. History precedes `replay_complete`, the current state and the
  resume reply. Unsupported cursors and replay on Codex or Claude return `-32602`.
- `close_session` cancels active work and detaches that session. A shared Codex
  server keeps other threads connected. To keep receiving background work, keep
  the session open and continue reading events.

#### Session models

Codex and Claude advertise a `model` select option when discovery yields a usable
catalog. Read `config_options` from the session response and pass an advertised
value ID to `client.set_config_option(session_id, "model", id).await`. Selection
is per session. Refresh the picker from the returned options or the
`config_option_update` notification. Codex can adjust `thought_level` to match
the new model. Claude keeps aliases distinct and waits for `set_model` confirmation.
An unavailable catalog leaves the selector hidden.

#### Structured questions

Implement `acp_router::ElicitationHandler` with `#[async_trait::async_trait]` and pass
`ClientOptions::new().with_elicitation_handler(Arc::new(handler))` to
`UniverseClient::connect` or `one_shot_prompt`. Its async `respond` method takes
`&acp_core::schema::CreateElicitationRequest` and returns a
`CreateElicitationResponse` with `Accept` and optional content, `Decline`, or
`Cancel`. Dismiss pending UI when the response future is dropped. JSONL traces
include form replies, so keep secrets out of forms.

The SDK derives `elicitation.form` from the handler, overriding any raw
elicitation capabilities. External stdio clients opt in with
`"elicitation": {"form": {}}` in their initialize capabilities. An empty
`"elicitation": {}` leaves forms disabled. Only session-scoped forms are
supported. A pending form or permission sets the foreground to `requires_action`.
The last answer restores `running` if the turn is still live. Withdrawing a
pending request sends `$/cancel_request` with its original request ID.

| Harness request | With form support | Without form support |
| --- | --- | --- |
| Codex MCP form | Send `elicitation/create` with MCP server provenance | Cancel |
| Codex `item/tool/requestUserInput` | Collect non-secret answers by question ID | Return `-32601` |
| Claude `AskUserQuestion` | Put answers in `updatedInput.answers` by question text | Use the usual permission policy |
| Native v1 form | Forward for live sessions outside history replay | Omit the capability and cancel unsolicited forms |

Codex empty-schema MCP tool approvals still use once-only permissions. URL
and OpenAI-specific forms are cancelled. Secret or empty Codex question sets
return `-32601`. Strict Codex mode ties `experimental_request_user_input` to
form support, keeps `update_plan` disabled and leaves
`default_mode_request_user_input` untouched. Unrecognized Claude questions
follow the permission policy. Declining a recognized Claude form denies the
tool without interrupting the turn. Cancelling it requests interruption.

### 7. Embedding in a host with its own permission UI

The SDK and stdio server require ACP v2. The CLI has no `--protocol` switch.
Hosts using the previous v1 API, including Kyanbasu, require a separate migration.
The workspace tests exercise the following behavior with mock subprocesses.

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
  Awaiting the client close waits for process teardown. Cancelling before the turn id
  is known is latched. Unexpected exits include the last 4 KiB of stderr, withheld
  for launches with explicit environment variables or MCP configuration.
- Use `HarnessConfig::with_command_wrapper`, `with_clear_env` and `with_cwd` to
  control child execution. The wrapper is an argv prefix, without shell parsing.
  Claude uses the requested session directory when no launch directory is set.
  `NativeAcpBridge::custom(name, AcpAgentConfig)` exposes the same builders for
  any v1 stdio agent and has no built-in harness identity (`kind() == None`).
- Standard permission options include `allow_always`; a host that wants once-only
  decisions must refuse it.
- For v1-only upstream harnesses (Grok/Antigravity), the internal adapter synthesises the v2
  foreground state machine. Background-work lists are empty because v1 has no equivalent.
  `login` and `logout` are available together when supported by the upstream.
  Login-only upstream methods appear in `capabilities._meta["acpUniverse/upstreamAuthMethods"]`
  for discovery. Authenticate those agents through their own CLI.

## Embedding a panel

Implement `acp_panel::PanelHost` to supply client identity, a working directory
and session resources. Return a guard and MCP servers from `open_session`.
The worker drops the guard on switch, failed setup, disconnect or shutdown.
Use `begin_turn` and `end_turn` for temporary control. Keep hooks short and
avoid calling back into the handle while a hook runs.

Pass the host and ordered agent specs to `Handle::new`. The first ID is selected.
The `claude` and `codex` helpers pass the resolved CLI path and working directory
to your config factory. Disable default features for a custom-only host using
`AgentSpec::new` or `AgentSpec::custom`.

Publish `subscribe()` snapshots to the UI and forward `send`, `select`, `respond`
and `stop` to the handle. Stop preserves a responsive session. Switching agents
clears the transcript. Call `shutdown` on quit and `remount` before reusing that
handle. Automatic approval is off by default. Check the agent, server, source
and tool from `mcp_tool` against host policy before allowing a once-only choice.

The optional [nsh components](packages/acp-panel) consume the same snapshots.
The [harness](packages/acp-panel-harness) uses an in-memory bridge and needs no CLI credentials.
