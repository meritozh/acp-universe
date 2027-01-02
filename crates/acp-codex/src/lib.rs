//! Pure Rust ACP adapter for OpenAI Codex via `codex app-server`.
//!
//! Spawns `codex app-server` over stdio (JSON-RPC 2.0) and translates between
//! ACP v2 (`initialize`, `session/new`, `session/resume`, `session/prompt`,
//! `session/cancel`, `session/update`, `session/request_permission`) and Codex's
//! native `thread/*`, `turn/*`, `item/*`, and approval RPCs.

pub mod protocol;
mod strict;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;

use acp_core::acp::{self, Client, ConnectTo};
use acp_core::schema as v2;
use acp_core::schema::{
    AgentCapabilities, CancelSessionNotification, Implementation, McpCapabilities,
    McpHttpCapabilities, McpStdioCapabilities, Meta, NewSessionRequest, NewSessionResponse,
    PermissionOptionKind, PromptCapabilities, PromptEmbeddedContextCapabilities,
    PromptImageCapabilities, PromptRequest, RequestPermissionRequest, RequestPermissionSubject,
    ResumeSessionRequest, ResumeSessionResponse, SessionCapabilities, SessionConfigOptionValue,
    SessionId, SessionInfoUpdate, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, StopReason, ToolCallContent, ToolCallId, ToolCallUpdate,
    ToolKind,
};
use acp_core::session_model::{include_model, select_model};
use acp_core::{
    AgentBackend, BackendAgent, CoreError, HarnessConfig, HarnessHealth, HarnessKind,
    JsonLinesProcess, PermissionDecision, PermissionMode, SessionContext,
    interpret_permission_response, mcp_servers_to_codex_config, probe_harness,
    standard_permission_options,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::{Mutex, OnceCell, oneshot};
use tokio::task::{AbortHandle, JoinSet};
use tracing::{debug, trace, warn};

use crate::protocol::{
    CODEX_PERSISTENT_GOAL_KIND, CodexModels, IncomingRpcMessage, codex_config_options,
    codex_goal_to_background_work, codex_item_completed_to_update, codex_item_to_tool_call,
    codex_plan_to_acp, content_blocks_to_codex_inputs, permission_mode_to_codex,
};

/// Codex adapter configuration layered on top of [`HarnessConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CodexConfig {
    pub base: HarnessConfig,
    /// Optional Codex feature flags passed via `--enable <FEATURE>`.
    pub enable_features: Vec<String>,
    /// Connect to the persistent background `codex app-server daemon` via
    /// `codex app-server proxy` instead of spawning an ephemeral server process.
    pub use_daemon: bool,
    /// One fresh thread, direct tools and only session-supplied MCP servers.
    /// Not tied to a CLI version: startup verifies the effective config, model
    /// catalog, thread permissions and MCP inventory, and fails closed on mismatch.
    #[serde(default)]
    pub strict_mcp_config: bool,
    /// Optional Unix domain socket path passed to `codex app-server proxy --sock <PATH>`.
    pub daemon_socket: Option<PathBuf>,
}

impl From<HarnessConfig> for CodexConfig {
    fn from(base: HarnessConfig) -> Self {
        Self {
            base,
            enable_features: Vec::new(),
            use_daemon: false,
            strict_mcp_config: false,
            daemon_socket: None,
        }
    }
}

enum PendingRequest {
    Reply(oneshot::Sender<acp::Result<Value>>, bool),
    StartTurn(String),
}

enum CancelState {
    Running,
    Pending(i64),
    Sent,
}

struct ActiveTurn {
    cancel: CancelState,
    turn_id: Option<String>,
    file_changes: HashMap<String, Value>,
    cx: SessionContext,
    completion_tx: oneshot::Sender<acp::Result<StopReason>>,
}

impl ActiveTurn {
    // Called under the turns lock on either side of the cancel / ID race.
    // The dispatcher must never await the interrupt reply it will itself read.
    fn interrupt_if_ready(&mut self, thread: &str, process: &JsonLinesProcess) -> acp::Result<()> {
        if let CancelState::Pending(id) = self.cancel
            && let Some(turn_id) = &self.turn_id
        {
            process.send_json(&json!({
                "jsonrpc": "2.0", "id": id, "method": "turn/interrupt",
                "params": {"threadId": thread, "turnId": turn_id},
            }))?;
            self.cancel = CancelState::Sent;
        }
        Ok(())
    }

    fn started(&mut self, thread: &str, id: &str, process: &JsonLinesProcess) {
        self.turn_id.get_or_insert_with(|| id.to_owned());
        let _ = self.interrupt_if_ready(thread, process);
    }
}

struct CodexSessionState {
    autonomous_turn: Option<String>,
    cwd: PathBuf,
    permission_mode: PermissionMode,
    model: Option<String>,
    models: CodexModels,
    effort: String,
    /// Persistent session context retained across Resting/wakeup cycles in GPT-6.3 Astra Persistent Mode.
    cx: SessionContext,
}

impl CodexSessionState {
    fn new(
        base: &HarnessConfig,
        cwd: PathBuf,
        cx: SessionContext,
        model: Option<&str>,
        mut models: CodexModels,
    ) -> Self {
        let model = model
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| base.model.clone());
        if let Some(id) = &model {
            include_model(&mut models.choices, id);
        }
        let initial_effort = base.effort.as_deref().unwrap_or("high");
        let effort = normalize_effort(&models, model.as_deref(), initial_effort);
        Self {
            autonomous_turn: None,
            cwd,
            permission_mode: base.permission_mode,
            model,
            models,
            effort,
            cx,
        }
    }

    fn config_options(&self) -> Vec<v2::SessionConfigOption> {
        codex_config_options(&self.effort, self.model.as_deref(), &self.models)
    }
}

fn normalize_effort(models: &CodexModels, model: Option<&str>, effort: &str) -> String {
    model
        .map(|id| models.effort_after_switch(id, effort))
        .unwrap_or(effort)
        .to_owned()
}

// Codex request ids can be numbers or strings. Include the thread so that
// a resolution for another session cannot withdraw this interaction.
type ServerRequestKey = (String, Value);

#[derive(Default)]
struct ServerRequests {
    tasks: JoinSet<(ServerRequestKey, Value)>,
    pending: HashMap<ServerRequestKey, AbortHandle>,
}

impl ServerRequests {
    fn spawn(&mut self, key: ServerRequestKey, task: impl Future<Output = Value> + Send + 'static) {
        let response_key = key.clone();
        let handle = self.tasks.spawn(async move { (response_key, task.await) });
        if let Some(previous) = self.pending.insert(key, handle) {
            previous.abort();
        }
    }

    fn resolve(&mut self, params: &Value) {
        if let (Some(thread), Some(id)) = (params["threadId"].as_str(), params.get("requestId"))
            && let Some(handle) = self.pending.remove(&(thread.to_owned(), id.clone()))
        {
            handle.abort();
        }
    }

    // Only the dispatcher writes replies. A withdrawn task may have already
    // finished, or its request id may have been reused before we join it.
    async fn next_reply(&mut self) -> Option<Value> {
        let (id, (key, reply)) = self.tasks.join_next_with_id().await?.ok()?;
        if self.pending.get(&key)?.id() != id {
            return None;
        }
        self.pending.remove(&key);
        Some(reply)
    }
}

struct AppServerHandle {
    form: bool,
    catalog: Option<tempfile::NamedTempFile>,
    models: OnceCell<CodexModels>,
    new_session_lock: Mutex<()>,
    violated: Arc<AtomicBool>,
    process: Arc<JsonLinesProcess>,
    _dispatcher: JoinSet<()>,
    next_id: AtomicI64,
    pending_requests: Arc<Mutex<HashMap<i64, PendingRequest>>>,
    active_turns: Arc<Mutex<HashMap<String, ActiveTurn>>>,
    sessions: Arc<Mutex<HashMap<String, CodexSessionState>>>,
}

impl AppServerHandle {
    async fn start(config: &CodexConfig, form: bool) -> acp::Result<Arc<Self>> {
        let binary = config.base.effective_binary(HarnessKind::Codex);
        let mut args = vec!["app-server".to_owned()];
        if config.use_daemon {
            args.push("proxy".to_owned());
            if let Some(sock) = &config.daemon_socket {
                args.push("--sock".to_owned());
                args.push(sock.to_string_lossy().into_owned());
            }
        }
        for feat in &config.enable_features {
            args.push("--enable".to_owned());
            args.push(feat.clone());
        }
        args.extend(config.base.extra_args.iter().cloned());

        let catalog = if config.strict_mcp_config {
            if config.use_daemon {
                return Err(acp::Error::invalid_params()
                    .data("strict MCP requires a dedicated Codex app-server"));
            }
            Some(strict::configure(&binary, &config.base, &mut args, form).await?)
        } else {
            None
        };
        let strict = catalog.is_some();
        let violated = Arc::new(AtomicBool::new(false));
        let violation = violated.clone();

        let (process, mut stdout_rx) =
            JsonLinesProcess::spawn_with_options(&binary, &args, (&config.base).into())
                .map_err(acp::Error::from)?;

        let process = Arc::new(process);
        let pending_requests: Arc<Mutex<HashMap<i64, PendingRequest>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let active_turns: Arc<Mutex<HashMap<String, ActiveTurn>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let sessions: Arc<Mutex<HashMap<String, CodexSessionState>>> =
            Arc::new(Mutex::new(HashMap::new()));

        // Background dispatcher for all messages arriving from `codex app-server`.
        let disp_process = Arc::clone(&process);
        let disp_pending = Arc::clone(&pending_requests);
        let disp_turns = Arc::clone(&active_turns);
        let disp_sessions = Arc::clone(&sessions);
        // Dropping the handle aborts the dispatcher and its server-request tasks,
        // including cancellation before the handle is registered.
        let mut dispatcher = JoinSet::new();
        dispatcher.spawn(async move {
            let mut requests = ServerRequests::default();
            let mut owner: Option<String> = None;
            loop {
                let line = tokio::select! {
                    line = stdout_rx.recv() => match line { Some(line) => line, None => break },
                    reply = requests.next_reply(), if !requests.tasks.is_empty() => {
                        if let Some(reply) = reply {
                            let _ = disp_process.send_json(&reply);
                        }
                        continue;
                    }
                };
                let msg: IncomingRpcMessage = match serde_json::from_str(&line) {
                    Ok(m) => m,
                    Err(_) => {
                        warn!("ignoring non-JSON-RPC line from codex app-server");
                        continue;
                    }
                };

                if strict
                    && msg.method.is_some()
                    && let Some(params) = &msg.params
                    && let Some(other) = strict::foreign_thread(params, owner.as_deref())
                {
                    violation.store(true, Ordering::Release);
                    requests.tasks.abort_all();
                    strict::interrupt(&disp_process, &mut stdout_rx, other, params).await;
                    // A violation between prompts has no request to fail. Notify
                    // the ACP session even when the foreground turn is idle.
                    for (id, session) in disp_sessions.lock().await.iter() {
                        let mut meta = Meta::new();
                        meta.insert(
                            "acpUniverse".into(),
                            json!({"postureViolation":strict::FOREIGN}),
                        );
                        let _ = session.cx.send_update(
                            &SessionId::new(id.clone()),
                            SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new().meta(meta)),
                        );
                    }
                    break;
                }
                match (msg.id, msg.method) {
                    // Response to one of our outgoing JSON-RPC requests
                    (Some(id), None) => {
                        if let Some(num_id) = id.as_i64()
                            && let Some(pending) = disp_pending.lock().await.remove(&num_id)
                        {
                            let outcome = if let Some(err) = msg.error {
                                Err(acp::Error::internal_error()
                                    .data(format!("codex rpc error {}", err.code)))
                            } else {
                                Ok(msg.result.unwrap_or(Value::Null))
                            };
                            // Bind the ID in wire order. A completion or approval can
                            // already be queued behind this reply.
                            match (pending, outcome) {
                                (PendingRequest::Reply(tx, starts_thread), result) => {
                                    if strict && starts_thread {
                                        owner = result
                                            .as_ref()
                                            .ok()
                                            .and_then(|v| v["thread"]["id"].as_str())
                                            .map(str::to_owned);
                                    }
                                    let _ = tx.send(result);
                                }
                                (PendingRequest::StartTurn(thread), Ok(result)) => {
                                    if let Some(id) =
                                        result.pointer("/turn/id").and_then(Value::as_str)
                                        && let Some(turn) = disp_turns.lock().await.get_mut(&thread)
                                    {
                                        turn.started(&thread, id, &disp_process);
                                    }
                                }
                                (PendingRequest::StartTurn(thread), Err(err)) => {
                                    if let Some(turn) = disp_turns.lock().await.remove(&thread) {
                                        let _ = turn.completion_tx.send(Err(err));
                                    }
                                }
                            }
                        }
                    }
                    // Server notification (streaming deltas, item updates, goals, autonomous wakeups)
                    (None, Some(method)) => {
                        let params = msg.params.unwrap_or(Value::Null);
                        if method == "serverRequest/resolved" {
                            requests.resolve(&params);
                            continue;
                        }
                        handle_server_notification(
                            &method,
                            &params,
                            &disp_turns,
                            &disp_sessions,
                            &disp_process,
                        )
                        .await;
                    }
                    // Server request (interactive approvals, dynamic tool calls)
                    (Some(req_id), Some(method)) => {
                        let mut params = msg.params.unwrap_or(Value::Null);
                        // Codex sends the patch separately. Snapshot it in wire order,
                        // before a later update or completion can overtake the request.
                        if method == "item/fileChange/requestApproval"
                            && let Some(thread) = params["threadId"].as_str()
                            && let Some(turn_id) = params["turnId"].as_str()
                            && let Some(item) = params["itemId"].as_str()
                            && let Some(turn) = disp_turns.lock().await.get(thread)
                            && turn.turn_id.as_deref() == Some(turn_id)
                            && let Some(changes) = turn.file_changes.get(item)
                        {
                            params["changes"] = changes.clone();
                        }
                        let turns_ref = Arc::clone(&disp_turns);
                        let sessions_ref = Arc::clone(&disp_sessions);
                        let key = (
                            params["threadId"].as_str().unwrap_or_default().to_owned(),
                            req_id.clone(),
                        );
                        requests.spawn(key, async move {
                            handle_server_request(
                                req_id,
                                &method,
                                &params,
                                &turns_ref,
                                &sessions_ref,
                            )
                            .await
                        });
                    }
                    (None, None) => {}
                }
            }

            // Subprocess exited: fail any in-flight requests and turns cleanly.
            let error = if violation.load(Ordering::Acquire) {
                disp_process.shutdown().await;
                acp::Error::internal_error().data(strict::FOREIGN)
            } else {
                disp_process
                    .disconnect_error("codex app-server disconnected")
                    .await
            };
            for (_, pending) in disp_pending.lock().await.drain() {
                if let PendingRequest::Reply(tx, _) = pending {
                    let _ = tx.send(Err(error.clone()));
                }
            }
            for (_, turn) in disp_turns.lock().await.drain() {
                let _ = turn.completion_tx.send(Err(error.clone()));
            }
        });

        let handle = Arc::new(Self {
            form,
            catalog,
            models: OnceCell::new(),
            violated,
            new_session_lock: Mutex::new(()),
            process,
            _dispatcher: dispatcher,
            next_id: AtomicI64::new(1),
            pending_requests,
            active_turns,
            sessions,
        });

        // Perform Codex app-server `initialize` + `initialized` handshake.
        let init = handle
            .request(
                "initialize",
                json!({
                    "clientInfo": {
                        "name": "acp-codex",
                        "title": "ACP Universe Codex Adapter",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "capabilities": {
                        "experimentalApi": true
                    }
                }),
            )
            .await
            .and_then(|_| handle.notify("initialized", json!({})));
        if let Err(error) = init {
            handle.process.shutdown().await;
            if handle.process.stderr_snapshot().trim().is_empty() {
                return Err(error);
            }
            return Err(handle
                .process
                .disconnect_error("codex app-server initialization failed")
                .await);
        }
        debug!("codex app-server initialized");
        Ok(handle)
    }

    // Codex recursively merges even an empty mcp_servers table. Disable
    // inherited entries by name in the same layer that supplies session MCP.
    async fn isolate_mcp(&self, params: &mut Value) -> acp::Result<HashSet<String>> {
        let reply = self
            .request(
                "config/read",
                json!({"cwd": params["cwd"],"includeLayers":true}),
            )
            .await?;
        let config = &reply["config"];
        strict::check_config(
            &reply,
            self.catalog.as_ref().expect("strict catalog").path(),
            self.form,
        )?;
        let inherited = config["mcp_servers"]
            .as_object()
            .ok_or_else(|| CoreError::Protocol("codex missing MCP configuration".into()))?;
        let allowed: HashSet<_> = params["config"]["mcp_servers"]
            .as_object()
            .into_iter()
            .flat_map(|servers| servers.keys().cloned())
            .collect();
        for name in inherited.keys() {
            // A same-name merge could retain foreign command arguments or env.
            if allowed.contains(name) {
                return Err(
                    CoreError::Protocol("codex inherited MCP name collision".into()).into(),
                );
            }
            params["config"]["mcp_servers"][name] = json!({"enabled": false});
        }
        Ok(allowed)
    }

    async fn verify_mcp(&self, thread: &str, mut allowed: HashSet<String>) -> acp::Result<()> {
        let reply = self
            .request(
                "mcpServerStatus/list",
                json!({
                    "threadId": thread, "detail": "toolsAndAuthOnly",
                }),
            )
            .await?;
        let invalid = || CoreError::Protocol("codex strict MCP inventory mismatch".into());
        let servers = reply["data"].as_array().ok_or_else(invalid)?;
        for server in servers {
            let name = server["name"].as_str().ok_or_else(invalid)?;
            let tools = server["tools"].as_object().ok_or_else(invalid)?;
            if server["runtimeStatus"] == "disabled" {
                if !tools.is_empty() {
                    return Err(invalid().into());
                }
            } else if !allowed.remove(name) || !server["pluginId"].is_null() {
                return Err(invalid().into());
            }
        }
        // An incomplete inventory cannot establish isolation.
        if !allowed.is_empty() || reply.get("nextCursor") != Some(&Value::Null) {
            return Err(invalid().into());
        }
        Ok(())
    }

    async fn fetch_models(&self) -> acp::Result<CodexModels> {
        let mut models = CodexModels::default();
        let mut params = json!({"includeHidden": false});
        let strict_path = self.catalog.as_ref().map(|file| file.path());
        for _ in 0..10 {
            let page = self.request("model/list", params.clone()).await?;
            let next = models
                .add_page(&page, strict_path)
                .map_err(|reason| acp::Error::internal_error().data(reason))?;
            let Some(cursor) = next else {
                return if models.choices.is_empty() {
                    Err(acp::Error::internal_error().data("empty Codex model catalog"))
                } else {
                    Ok(models)
                };
            };
            params["cursor"] = json!(cursor);
        }
        Err(acp::Error::internal_error().data("Codex model list exceeded page limit"))
    }

    async fn session_models(&self) -> CodexModels {
        let discovery = self.models.get_or_try_init(|| self.fetch_models());
        match tokio::time::timeout(Duration::from_secs(10), discovery).await {
            Ok(Ok(models)) => models.clone(),
            Ok(Err(error)) => {
                debug!(%error, "Codex model discovery unavailable");
                CodexModels::default()
            }
            Err(_) => {
                // Dropping the fetch closes the outstanding page's receiver.
                self.pending_requests.lock().await.retain(
                    |_, pending| !matches!(pending, PendingRequest::Reply(tx, _) if tx.is_closed()),
                );
                debug!("Codex model discovery timed out");
                CodexModels::default()
            }
        }
    }

    async fn request(&self, method: &str, params: Value) -> acp::Result<Value> {
        let (tx, rx) = oneshot::channel();
        self.send_request(
            method,
            params,
            PendingRequest::Reply(tx, method == "thread/start"),
        )
        .await?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("codex request channel closed"))?
    }

    async fn send_request(
        &self,
        method: &str,
        params: Value,
        pending: PendingRequest,
    ) -> acp::Result<i64> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut requests = self.pending_requests.lock().await;
            if self.violated.load(Ordering::Acquire) {
                return Err(acp::Error::internal_error().data(strict::FOREIGN));
            }
            requests.insert(id, pending);
        }

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if self.process.send_json(&payload).is_err() {
            self.pending_requests.lock().await.remove(&id);
            return Err(self
                .process
                .disconnect_error("codex app-server disconnected")
                .await);
        }

        Ok(id)
    }

    fn notify(&self, method: &str, params: Value) -> acp::Result<()> {
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        self.process.send_json(&payload).map_err(acp::Error::from)
    }
}

async fn resolve_session_cx(
    thread_id: &str,
    active_turns: &Arc<Mutex<HashMap<String, ActiveTurn>>>,
    sessions: &Arc<Mutex<HashMap<String, CodexSessionState>>>,
) -> Option<SessionContext> {
    if let Some(cx) = active_turns
        .lock()
        .await
        .get(thread_id)
        .map(|t| t.cx.clone())
    {
        return Some(cx);
    }
    sessions.lock().await.get(thread_id).map(|s| s.cx.clone())
}

async fn handle_server_notification(
    method: &str,
    params: &Value,
    active_turns: &Arc<Mutex<HashMap<String, ActiveTurn>>>,
    sessions: &Arc<Mutex<HashMap<String, CodexSessionState>>>,
    process: &JsonLinesProcess,
) {
    let Some(thread_id) = params.get("threadId").and_then(Value::as_str) else {
        trace!(method, "ignoring threadless codex notification");
        return;
    };

    if (method == "item/fileChange/patchUpdated"
        || (matches!(method, "item/started" | "item/completed")
            && params["item"]["type"] == "fileChange"))
        && let Some(turn_id) = params["turnId"].as_str()
        && let Some(turn) = active_turns.lock().await.get_mut(thread_id)
        && turn.turn_id.as_deref() == Some(turn_id)
    {
        let (id, changes) = if method == "item/fileChange/patchUpdated" {
            (&params["itemId"], &params["changes"])
        } else {
            let item = &params["item"];
            (&item["id"], &item["changes"])
        };
        if let Some(id) = id.as_str() {
            if method == "item/completed" {
                turn.file_changes.remove(id);
            } else if changes.is_array() {
                turn.file_changes.insert(id.to_owned(), changes.clone());
            }
        }
    }

    match method {
        "thread/settings/updated" | "model/rerouted" => {
            // A server-side override is not a change to the user's selection.
            trace!(
                method,
                thread_id, "Codex reported a runtime model or settings change"
            );
        }
        "thread/tokenUsage/updated" => {
            if let Some(usage) = protocol::token_usage(&params["tokenUsage"])
                && let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await
            {
                let _ = cx.send_update(
                    &SessionId::new(thread_id),
                    SessionUpdate::UsageUpdate(usage),
                );
            }
        }
        "turn/started" => {
            // In GPT-6.3 Astra Persistent Mode, Codex autonomously wakes up from Resting
            // and starts new turns without an explicit client `session/prompt`.
            if let Some(turn) = active_turns.lock().await.get_mut(thread_id) {
                if let Some(id) = params.pointer("/turn/id").and_then(Value::as_str) {
                    turn.started(thread_id, id, process);
                }
                return;
            }
            if let Some(session) = sessions.lock().await.get_mut(thread_id) {
                session.autonomous_turn = params
                    .pointer("/turn/id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let _ = session
                    .cx
                    .notify_foreground_running(&SessionId::new(thread_id.to_owned()));
            }
        }
        "thread/goal/updated" => {
            if let Some(goal) = params.get("goal")
                && let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await
            {
                let bg = codex_goal_to_background_work(goal);
                let _ = cx.upsert_other_background_work(
                    &SessionId::new(thread_id.to_owned()),
                    CODEX_PERSISTENT_GOAL_KIND,
                    bg,
                );
            }
        }
        "thread/goal/cleared" => {
            if let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await {
                let _ = cx.upsert_other_background_work(
                    &SessionId::new(thread_id.to_owned()),
                    CODEX_PERSISTENT_GOAL_KIND,
                    None,
                );
            }
        }
        "item/agentMessage/delta" => {
            if let Some(delta) = params.get("delta").and_then(Value::as_str)
                && let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await
            {
                let _ = cx.send_text_chunk(&SessionId::new(thread_id), delta);
            }
        }
        "item/reasoning/textDelta" | "item/reasoning/summaryTextDelta" => {
            if let Some(delta) = params.get("delta").and_then(Value::as_str)
                && let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await
            {
                let _ = cx.send_thought_chunk(&SessionId::new(thread_id), delta);
            }
        }
        "item/started" => {
            if let Some(item) = params.get("item")
                && let Some(tool_call) = codex_item_to_tool_call(item)
                && let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await
            {
                let _ = cx.send_tool_call_update(&SessionId::new(thread_id), tool_call);
            }
        }
        "item/commandExecution/outputDelta" | "item/fileChange/outputDelta" => {
            if let (Some(item_id), Some(delta)) = (
                params.get("itemId").and_then(Value::as_str),
                params.get("delta").and_then(Value::as_str),
            ) && !delta.is_empty()
                && let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await
            {
                let update = ToolCallUpdate::new(ToolCallId::new(item_id.to_owned()))
                    .content(vec![ToolCallContent::from(delta.to_owned())]);
                let _ = cx.send_tool_call_update(&SessionId::new(thread_id), update);
            }
        }
        "item/completed" => {
            if let Some(item) = params.get("item")
                && let Some(update) = codex_item_completed_to_update(item)
                && let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await
            {
                let _ = cx.send_tool_call_update(&SessionId::new(thread_id), update);
            }
        }
        "turn/plan/updated" => {
            if let Some(plan) = codex_plan_to_acp(params)
                && let Some(cx) = resolve_session_cx(thread_id, active_turns, sessions).await
            {
                let _ = cx.send_plan(&SessionId::new(thread_id), plan);
            }
        }
        "turn/completed" => {
            let status = params
                .pointer("/turn/status")
                .and_then(Value::as_str)
                .unwrap_or("completed");
            let outcome = match status {
                "completed" => Ok(StopReason::EndTurn),
                "interrupted" => Ok(StopReason::Cancelled),
                "failed" => Err(acp::Error::internal_error().data("codex turn failed")),
                _ => Ok(StopReason::EndTurn),
            };
            let completed = {
                let mut turns = active_turns.lock().await;
                if let Some(turn) = turns.get(thread_id)
                    && (turn.turn_id.is_none()
                        || turn.turn_id.as_deref()
                            != params.pointer("/turn/id").and_then(Value::as_str))
                {
                    return;
                }
                turns.remove(thread_id)
            };
            let emit_turn_usage = |cx: &SessionContext| {
                let turn = &params["turn"];
                if let Some(usage) = turn
                    .get("tokenUsage")
                    .or_else(|| turn.get("usage"))
                    .and_then(protocol::token_usage)
                {
                    let _ = cx.send_update(
                        &SessionId::new(thread_id),
                        SessionUpdate::UsageUpdate(usage),
                    );
                }
            };
            if let Some(turn) = completed {
                emit_turn_usage(&turn.cx);
                let _ = turn.completion_tx.send(outcome);
            } else if let Some(session) = sessions.lock().await.get_mut(thread_id)
                && session.autonomous_turn.is_some()
                && session.autonomous_turn.as_deref()
                    == params.pointer("/turn/id").and_then(Value::as_str)
            {
                session.autonomous_turn = None;
                let cx = &session.cx;
                emit_turn_usage(cx);
                // Autonomous Persistent Mode turn finished -> return to Resting (`Idle` + live goal).
                let v2_stop = match status {
                    "interrupted" => Some(v2::StopReason::Cancelled),
                    "failed" => Some(v2::StopReason::Refusal),
                    _ => Some(v2::StopReason::EndTurn),
                };
                let _ = cx.notify_foreground_idle(&SessionId::new(thread_id.to_owned()), v2_stop);
            }
        }
        _ => {
            trace!(method, thread_id, "unhandled codex notification");
        }
    }
}

async fn mcp_elicitation(
    id: &Value,
    params: &Value,
    active_turns: &Mutex<HashMap<String, ActiveTurn>>,
    sessions: &Mutex<HashMap<String, CodexSessionState>>,
) -> Option<Value> {
    let thread = params["threadId"].as_str()?;
    if params["mode"] != "form" || !sessions.lock().await.contains_key(thread) {
        return None;
    }
    let cx = {
        let turns = active_turns.lock().await;
        let active = turns.get(thread)?;
        if !params["turnId"].is_null() && active.turn_id.as_deref()? != params["turnId"].as_str()? {
            return None;
        }
        active.cx.clone()
    };
    let schema = &params["requestedSchema"];
    // An approval must never fall through to a generic form, even with non-empty properties.
    if params["_meta"]["codex_approval_kind"] == "mcp_tool_call" {
        if schema["type"] == "object"
            && schema["properties"]
                .as_object()
                .is_some_and(serde_json::Map::is_empty)
        {
            return mcp_approval(id, params, &cx).await;
        }
        return None;
    }
    mcp_form(params, &cx).await
}

async fn mcp_form(params: &Value, cx: &SessionContext) -> Option<Value> {
    if !cx.supports_form_elicitation() {
        return None;
    }
    let server = params["serverName"].as_str()?;
    let schema = protocol::mcp_form_schema(params["requestedSchema"].clone())?;
    let scope = v2::ElicitationSessionScope::new(params["threadId"].as_str()?);
    let request = v2::CreateElicitationRequest::new(
        v2::ElicitationFormMode::new(scope, schema),
        params["message"].as_str()?,
    )
    .meta(Meta::from_iter([(
        "acpUniverse".into(),
        json!({
            "mcpServer":{"name":server,"source":"codex_mcp_elicitation"}
        }),
    )]));
    match cx.create_elicitation(request).await.ok()?.action {
        v2::ElicitationAction::Accept(answer) => {
            Some(json!({"action":"accept","content":answer.content.unwrap_or_default()}))
        }
        v2::ElicitationAction::Decline => Some(json!({"action":"decline"})),
        _ => None,
    }
}

async fn mcp_approval(id: &Value, params: &Value, cx: &SessionContext) -> Option<Value> {
    let thread = params["threadId"].as_str()?;
    let server = params["serverName"].as_str()?;
    let tool = params["_meta"]["tool_name"].as_str()?;
    let message = params["message"].as_str()?;
    let meta = Meta::from_iter([(
        "acpUniverse".to_owned(),
        json!({
            "mcpServer": {"name": server, "source": "codex_mcp_elicitation"},
            "codexApprovalKind": "mcp_tool_call",
            "toolName": tool,
        }),
    )]);
    let tool_call = ToolCallUpdate::new(ToolCallId::new(format!("codex-elicitation-{id}")))
        .title(message.to_owned())
        .kind(ToolKind::Other)
        .raw_input(params.clone())
        .meta(meta);
    let mut options = standard_permission_options();
    options.retain(|opt| {
        matches!(
            opt.kind,
            PermissionOptionKind::AllowOnce | PermissionOptionKind::RejectOnce
        )
    });
    let req = RequestPermissionRequest::new(
        SessionId::new(thread.to_owned()),
        message.to_owned(),
        options.clone(),
    )
    .subject(RequestPermissionSubject::from(tool_call));
    let response = cx.request_permission(req).await.ok()?;
    match interpret_permission_response(&response, &options) {
        PermissionDecision::AllowOnce => Some(json!({"action": "accept", "content": {}})),
        PermissionDecision::RejectOnce => Some(json!({"action": "decline"})),
        _ => None,
    }
}

async fn handle_server_request(
    req_id: Value,
    method: &str,
    params: &Value,
    active_turns: &Arc<Mutex<HashMap<String, ActiveTurn>>>,
    sessions: &Arc<Mutex<HashMap<String, CodexSessionState>>>,
) -> Value {
    let thread_id = params
        .get("threadId")
        .and_then(Value::as_str)
        .unwrap_or_default();

    let cx = resolve_session_cx(thread_id, active_turns, sessions).await;

    let result = match method {
        "mcpServer/elicitation/request" => mcp_elicitation(&req_id, params, active_turns, sessions)
            .await
            .unwrap_or_else(|| json!({"action": "cancel"})),
        "item/tool/requestUserInput" => {
            let Some(cx) = cx.filter(SessionContext::supports_form_elicitation) else {
                return unsupported_request(req_id, method);
            };
            let Some(input) = protocol::UserInput::parse(params) else {
                return unsupported_request(req_id, method);
            };
            input.answers(cx.create_elicitation(input.request()).await.ok())
        }
        "item/commandExecution/requestApproval" => {
            let item_id = params
                .get("itemId")
                .and_then(Value::as_str)
                .unwrap_or("command");
            let command = params
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or("Run command");
            let decision = ask_client_permission(
                cx.as_ref(),
                thread_id,
                item_id,
                format!("Run `{command}`"),
                "commandExecution",
                ToolKind::Execute,
                params.clone(),
            )
            .await;
            let codex_decision = match decision {
                PermissionDecision::AllowOnce => "accept",
                PermissionDecision::AllowAlways => "acceptForSession",
                PermissionDecision::RejectOnce | PermissionDecision::RejectAlways => "decline",
                PermissionDecision::Cancelled => "cancel",
            };
            json!({ "decision": codex_decision })
        }
        "item/fileChange/requestApproval" => {
            let item_id = params
                .get("itemId")
                .and_then(Value::as_str)
                .unwrap_or("file_change");
            let reason = params
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("Apply file changes");
            let decision = ask_client_permission(
                cx.as_ref(),
                thread_id,
                item_id,
                reason.to_owned(),
                "fileChange",
                ToolKind::Edit,
                params.clone(),
            )
            .await;
            let codex_decision = match decision {
                PermissionDecision::AllowOnce => "accept",
                PermissionDecision::AllowAlways => "acceptForSession",
                PermissionDecision::RejectOnce | PermissionDecision::RejectAlways => "decline",
                PermissionDecision::Cancelled => "cancel",
            };
            json!({ "decision": codex_decision })
        }
        "item/permissions/requestApproval" => {
            let item_id = params
                .get("itemId")
                .and_then(Value::as_str)
                .unwrap_or("permissions");
            let reason = params
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("Additional permissions requested");
            let decision = ask_client_permission(
                cx.as_ref(),
                thread_id,
                item_id,
                reason.to_owned(),
                "permissions",
                ToolKind::Other,
                params.clone(),
            )
            .await;
            match decision {
                PermissionDecision::AllowOnce => json!({
                    "permissions": params.get("permissions").cloned().unwrap_or_else(|| json!({})),
                    "scope": "turn"
                }),
                PermissionDecision::AllowAlways => json!({
                    "permissions": params.get("permissions").cloned().unwrap_or_else(|| json!({})),
                    "scope": "session"
                }),
                _ => json!({
                    "permissions": {},
                    "scope": "turn"
                }),
            }
        }
        other => return unsupported_request(req_id, other),
    };
    json!({"jsonrpc":"2.0", "id":req_id, "result":result})
}

fn unsupported_request(req_id: Value, method: &str) -> Value {
    warn!(method, "unsupported codex server request");
    json!({
        "jsonrpc": "2.0", "id": req_id,
        "error": {"code": -32601, "message": format!("method not supported by acp-codex: {method}")}
    })
}

async fn ask_client_permission(
    cx: Option<&SessionContext>,
    thread_id: &str,
    item_id: &str,
    title: String,
    name: &str,
    kind: ToolKind,
    raw_input: Value,
) -> PermissionDecision {
    let Some(cx) = cx else {
        return PermissionDecision::RejectOnce;
    };
    let options = standard_permission_options();
    let tool_call = ToolCallUpdate::new(ToolCallId::new(item_id.to_owned()))
        .title(title.clone())
        .name(name.to_owned())
        .kind(kind)
        .raw_input(raw_input);
    let req =
        RequestPermissionRequest::new(SessionId::new(thread_id.to_owned()), title, options.clone())
            .subject(RequestPermissionSubject::from(tool_call));
    match cx.request_permission(req).await {
        Ok(resp) => interpret_permission_response(&resp, &options),
        Err(err) => {
            warn!(%err, "ACP client permission request failed; rejecting");
            PermissionDecision::RejectOnce
        }
    }
}

fn thread_start_params(base: &HarnessConfig, req: &NewSessionRequest) -> Value {
    let (approval_policy, sandbox) = permission_mode_to_codex(base.permission_mode);
    let mut params = json!({
        "cwd": req.cwd.0.to_string_lossy(),
        "approvalPolicy": approval_policy,
        "sandbox": sandbox,
        "serviceName": "acp-universe",
    });
    if base.permission_mode != PermissionMode::AutoApprove {
        params["approvalsReviewer"] = json!("user");
    }
    if let Some(model) = &base.model {
        params["model"] = json!(model);
    }
    if let Some(Value::Object(servers)) = mcp_servers_to_codex_config(&req.mcp_servers) {
        merge_mcp_servers(&mut params, servers);
    }
    params
}

fn merge_mcp_servers(params: &mut Value, servers: Map<String, Value>) {
    for (name, config) in servers {
        params["config"]["mcp_servers"][name] = config;
    }
}

fn validate_thread_permissions(reply: &Value, mode: PermissionMode) -> Result<(), CoreError> {
    let (policy, sandbox) = permission_mode_to_codex(mode);
    if reply["approvalPolicy"] != policy {
        return Err(CoreError::Protocol(format!(
            "codex thread/start approvalPolicy mismatch: expected {policy}"
        )));
    }
    if mode != PermissionMode::AutoApprove && reply["approvalsReviewer"] != "user" {
        return Err(CoreError::Protocol(
            "codex thread/start approvalsReviewer mismatch: expected user".into(),
        ));
    }
    // thread/start takes a SandboxMode string and returns a tagged SandboxPolicy.
    let expected_type = match sandbox {
        "read-only" => "readOnly",
        "workspace-write" => "workspaceWrite",
        "danger-full-access" => "dangerFullAccess",
        _ => return Err(CoreError::Protocol("unknown Codex sandbox mode".into())),
    };
    if reply["sandbox"]["type"] != expected_type {
        return Err(CoreError::Protocol(format!(
            "codex thread/start sandbox mismatch: expected {sandbox}"
        )));
    }
    Ok(())
}

/// Pure Rust [`AgentBackend`] driving `codex app-server`.
pub struct CodexBackend {
    client_supports_form: AtomicBool,
    config: CodexConfig,
    server: Mutex<Option<Arc<AppServerHandle>>>,
}

impl CodexBackend {
    #[must_use]
    pub fn new(config: CodexConfig) -> Self {
        Self {
            config,
            server: Mutex::new(None),
            client_supports_form: AtomicBool::new(false),
        }
    }

    async fn ensure_server(&self) -> acp::Result<Arc<AppServerHandle>> {
        let mut guard = self.server.lock().await;
        if let Some(handle) = guard.as_ref() {
            return Ok(Arc::clone(handle));
        }
        let handle = AppServerHandle::start(
            &self.config,
            self.client_supports_form.load(Ordering::Acquire),
        )
        .await?;
        *guard = Some(Arc::clone(&handle));
        Ok(handle)
    }

    pub async fn shutdown(&self) {
        if let Some(handle) = self.server.lock().await.take() {
            handle.process.shutdown().await;
        }
    }
}

#[async_trait]
impl AgentBackend for CodexBackend {
    async fn shutdown(&self) {
        self.shutdown().await;
    }

    fn info(&self) -> Implementation {
        Implementation::new("acp-codex", env!("CARGO_PKG_VERSION"))
            .title("ACP Universe Codex Adapter".to_owned())
    }

    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities::new().session(
            SessionCapabilities::new()
                .prompt(
                    PromptCapabilities::new()
                        .image(PromptImageCapabilities::new())
                        .embedded_context(PromptEmbeddedContextCapabilities::new()),
                )
                .mcp(
                    McpCapabilities::new()
                        .stdio(McpStdioCapabilities::new())
                        .http(McpHttpCapabilities::new()),
                ),
        )
    }

    fn capabilities_meta(&self) -> Option<Meta> {
        let mut meta = Map::new();
        meta.insert(
            "codex".to_owned(),
            json!({
                "persistentMode": true,
                "daemonProxy": self.config.use_daemon,
                "extMethods": ["_codex/goal/set", "_codex/goal/get", "_codex/goal/clear"]
            }),
        );
        Some(meta)
    }

    async fn initialize(&self, client: &v2::ClientCapabilities) -> acp::Result<()> {
        self.client_supports_form.store(
            client
                .elicitation
                .as_ref()
                .is_some_and(|e| e.supports_form()),
            Ordering::Release,
        );
        // Eagerly spawn/validate the dedicated app-server so a missing or
        // immediately-exiting binary fails the ACP handshake.
        self.ensure_server().await.map(|_| ())
    }

    async fn new_session(
        &self,
        req: NewSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<NewSessionResponse> {
        let server = self.ensure_server().await?;
        let _guard = if self.config.strict_mcp_config {
            let guard = server.new_session_lock.lock().await;
            if !server.sessions.lock().await.is_empty() {
                return Err(
                    acp::Error::invalid_params().data("strict Codex allows only one session")
                );
            }
            Some(guard)
        } else {
            None
        };
        let mut params = thread_start_params(&self.config.base, &req);
        let allowed = if self.config.strict_mcp_config {
            Some(server.isolate_mcp(&mut params).await?)
        } else {
            None
        };
        let (resp, models) = tokio::join!(
            server.request("thread/start", params),
            server.session_models()
        );
        let resp = resp?;
        validate_thread_permissions(&resp, self.config.base.permission_mode)?;
        let thread_id = resp
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .ok_or_else(|| CoreError::Protocol("codex thread/start missing thread.id".into()))?
            .to_owned();

        if let Some(allowed) = allowed {
            server.verify_mcp(&thread_id, allowed).await?;
            server.verify_tools(&thread_id, &resp["model"]).await?;
        }

        let session = CodexSessionState::new(
            &self.config.base,
            req.cwd.into_inner(),
            cx,
            resp["model"].as_str(),
            models,
        );
        let options = session.config_options();

        let mut sessions = server.sessions.lock().await;
        if server.violated.load(Ordering::Acquire) {
            return Err(acp::Error::internal_error().data(strict::FOREIGN));
        }
        sessions.insert(thread_id.clone(), session);

        Ok(NewSessionResponse::new(SessionId::new(thread_id)).config_options(options))
    }

    async fn resume_session(
        &self,
        req: ResumeSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<ResumeSessionResponse> {
        if self.config.strict_mcp_config {
            return Err(
                acp::Error::invalid_params().data("strict MCP requires a fresh Codex thread")
            );
        }
        let server = self.ensure_server().await?;
        let thread_id = req.session_id.0.to_string();
        let (approval_policy, sandbox) = permission_mode_to_codex(self.config.base.permission_mode);

        let mut params = json!({
            "threadId": thread_id,
            "cwd": req.cwd.0.to_string_lossy(),
            "approvalPolicy": approval_policy,
            "sandbox": sandbox,
        });
        let selected = server
            .sessions
            .lock()
            .await
            .get(&thread_id)
            .and_then(|s| s.model.clone());
        if let Some(model) = selected.as_ref().or(self.config.base.model.as_ref()) {
            params["model"] = json!(model);
        }
        if let Some(mcp_cfg) = mcp_servers_to_codex_config(&req.mcp_servers) {
            params["config"] = json!({ "mcp_servers": mcp_cfg });
        }

        let (resp, models) = tokio::join!(
            server.request("thread/resume", params),
            server.session_models()
        );
        let resp = resp?;
        let mut sessions = server.sessions.lock().await;
        let mut session = CodexSessionState::new(
            &self.config.base,
            req.cwd.into_inner(),
            cx,
            selected.as_deref().or_else(|| resp["model"].as_str()),
            models,
        );
        if let Some(previous) = sessions.remove(&thread_id) {
            // Keep the original hidden launch model even after switching away.
            if previous.model.is_some() && !previous.models.choices.is_empty() {
                session.models = previous.models;
            }
            session.effort =
                normalize_effort(&session.models, session.model.as_deref(), &previous.effort);
        }
        let options = session.config_options();
        sessions.insert(thread_id, session);

        Ok(ResumeSessionResponse::new().config_options(options))
    }

    async fn prompt(&self, req: PromptRequest, cx: SessionContext) -> acp::Result<StopReason> {
        let server = self.ensure_server().await?;
        let thread_id = req.session_id.0.to_string();

        let session_meta = server.sessions.lock().await.get_mut(&thread_id).map(|s| {
            // Refresh persistent SessionContext for any future autonomous Persistent Mode wakeups.
            s.cx = cx.clone();
            (
                s.cwd.clone(),
                s.permission_mode,
                s.effort.clone(),
                s.model.clone(),
            )
        });
        let (cwd, mode, effort, model) =
            session_meta.ok_or_else(|| CoreError::SessionNotFound(thread_id.clone()))?;
        let (approval_policy, _) = permission_mode_to_codex(mode);

        let (completion_tx, completion_rx) = oneshot::channel();
        {
            let mut turns = server.active_turns.lock().await;
            if turns.contains_key(&thread_id) {
                return Err(
                    acp::Error::invalid_params().data("codex thread already has an active turn")
                );
            }
            turns.insert(
                thread_id.clone(),
                ActiveTurn {
                    cancel: CancelState::Running,
                    turn_id: None,
                    file_changes: HashMap::new(),
                    cx,
                    completion_tx,
                },
            );
        }

        let mut params = json!({
            "threadId": thread_id,
            "input": content_blocks_to_codex_inputs(&req.prompt),
            "cwd": cwd.to_string_lossy(),
            "approvalPolicy": approval_policy,
            "effort": effort,
        });
        if let Some(model) = model {
            params["model"] = json!(model);
        }

        let start_id = match server
            .send_request(
                "turn/start",
                params,
                PendingRequest::StartTurn(thread_id.clone()),
            )
            .await
        {
            Ok(id) => id,
            Err(err) => {
                server.active_turns.lock().await.remove(&thread_id);
                return Err(err);
            }
        };

        // turn/started and turn/completed can both precede the RPC reply.
        // Forget that reply before accepting the next prompt on this thread.
        let outcome = completion_rx.await;
        server.pending_requests.lock().await.remove(&start_id);
        outcome.map_err(|_| {
            acp::Error::internal_error().data("codex turn completion channel closed")
        })?
    }

    async fn cancel(&self, notif: CancelSessionNotification) -> acp::Result<()> {
        let Some(server) = self.server.lock().await.clone() else {
            return Ok(());
        };
        let thread = notif.session_id.0.as_ref();
        if let Some(turn) = server.active_turns.lock().await.get_mut(thread)
            && matches!(turn.cancel, CancelState::Running)
        {
            turn.cancel = CancelState::Pending(server.next_id.fetch_add(1, Ordering::Relaxed));
            turn.interrupt_if_ready(thread, &server.process)?;
        } else if let Some(turn_id) = server
            .sessions
            .lock()
            .await
            .get(thread)
            .and_then(|s| s.autonomous_turn.clone())
        {
            server.process.send_json(&json!({
                "jsonrpc":"2.0", "id": server.next_id.fetch_add(1, Ordering::Relaxed),
                "method":"turn/interrupt", "params":{"threadId":thread, "turnId":turn_id},
            }))?;
        }
        Ok(())
    }

    async fn close_session(&self, sid: &SessionId) -> acp::Result<()> {
        let mut slot = self.server.lock().await;
        let Some(server) = slot.as_ref() else {
            return Ok(());
        };
        let id = sid.0.as_ref();
        let session = server.sessions.lock().await.remove(id);
        let Some(session) = session else {
            return Ok(());
        };
        let last = server.sessions.lock().await.is_empty();
        // A dedicated process with no other sessions owns all remaining work.
        if last && !self.config.use_daemon {
            server.process.shutdown().await;
            *slot = None;
            return Ok(());
        }

        // A shared server survives close. The prompt task was detached, so take
        // over its completion receiver. In particular do not unsubscribe before
        // a pending turn/start has supplied the ID needed for turn/interrupt.
        let completion = server.active_turns.lock().await.get_mut(id).map(|turn| {
            let (tx, rx) = oneshot::channel();
            turn.completion_tx = tx;
            rx
        });
        let cleanup = async {
            let has_live_goal = session.cx.background_items(sid).iter().any(|item| matches!(
                item, v2::BackgroundWork::Other(goal)
                    if goal.kind == CODEX_PERSISTENT_GOAL_KIND && goal.fields.get("status").is_some_and(|s| s == "active")
            ));
            // Even a failed pause should not skip the unsubscribe.
            let mut pause = Ok(());
            if has_live_goal {
                pause = server
                    .request(
                        "thread/goal/set",
                        json!({
                            "threadId":id, "status":"paused", "origin":"automatic"
                        }),
                    )
                    .await
                    .map(|_| ());
            }
            if let Some(completion) = completion {
                // All outcomes (including a failed start) mean the turn is over.
                let _ = completion.await;
            }
            server
                .request("thread/unsubscribe", json!({"threadId":id}))
                .await?;
            pause
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), cleanup).await;
        server.active_turns.lock().await.remove(id);
        server
            .pending_requests
            .lock()
            .await
            .retain(|_, pending| match pending {
                PendingRequest::StartTurn(thread) => thread != id,
                PendingRequest::Reply(tx, _) => !tx.is_closed(),
            });
        result.map_err(|_| acp::Error::internal_error().data("Codex session close timed out"))?
    }

    async fn set_config_option(
        &self,
        req: SetSessionConfigOptionRequest,
        cx: SessionContext,
    ) -> acp::Result<SetSessionConfigOptionResponse> {
        let server = self.ensure_server().await?;
        let mut sessions = server.sessions.lock().await;
        let session = sessions
            .get_mut(req.session_id.0.as_ref())
            .ok_or_else(|| CoreError::SessionNotFound(req.session_id.0.to_string()))?;
        match req.config_id.0.as_ref() {
            "model" => {
                if session.model.is_none() {
                    return Err(acp::Error::invalid_params().data("model selection unavailable"));
                }
                let model = select_model(&req.value, &session.models.choices)?;
                if session.model.as_deref() != Some(&model.id) {
                    session.effort = session
                        .models
                        .effort_after_switch(&model.id, &session.effort)
                        .to_owned();
                    session.model = Some(model.id.clone());
                }
            }
            "thought_level" => {
                let SessionConfigOptionValue::Id { value: val } = &req.value else {
                    return Err(acp::Error::invalid_params()
                        .data("`thought_level` expects a select value id"));
                };
                let level = val.0.as_ref();
                if !session
                    .models
                    .supports_effort(session.model.as_deref(), level)
                {
                    return Err(acp::Error::invalid_params().data(format!(
                        "unsupported Codex thought_level `{level}` for this model"
                    )));
                }
                session.effort = level.to_owned();
            }
            "mode" => {
                let SessionConfigOptionValue::Id { value: val } = &req.value else {
                    return Err(
                        acp::Error::invalid_params().data("`mode` expects a select value id")
                    );
                };
                let mode: PermissionMode = val
                    .0
                    .parse()
                    .map_err(|msg: String| acp::Error::invalid_params().data(msg))?;
                session.permission_mode = mode;
            }
            other => {
                return Err(acp::Error::invalid_params().data(format!(
                    "unknown Codex config option `{other}` (note: `ultracode` is Claude Code only)"
                )));
            }
        }
        let options = session.config_options();
        drop(sessions);
        cx.send_config_options(&req.session_id, options.clone())?;
        Ok(SetSessionConfigOptionResponse::new(options))
    }

    async fn ext_request(
        &self,
        method: &str,
        params: Value,
        cx: SessionContext,
    ) -> acp::Result<Value> {
        let server = self.ensure_server().await?;
        let thread_id = params
            .get("threadId")
            .or_else(|| params.get("sessionId"))
            .and_then(Value::as_str)
            .ok_or_else(|| acp::Error::invalid_params().data("missing `sessionId` or `threadId`"))?
            .to_owned();

        match method {
            "_codex/goal/set" => {
                let mut rpc_params = json!({
                    "threadId": thread_id,
                    "origin": params.get("origin").and_then(Value::as_str).unwrap_or("user"),
                });
                if let Some(obj) = params.get("objective") {
                    rpc_params["objective"] = obj.clone();
                }
                if let Some(status) = params.get("status") {
                    rpc_params["status"] = status.clone();
                }
                if let Some(budget) = params.get("tokenBudget") {
                    rpc_params["tokenBudget"] = budget.clone();
                }
                let resp = server.request("thread/goal/set", rpc_params).await?;
                if let Some(goal) = resp.get("goal") {
                    let bg = codex_goal_to_background_work(goal);
                    let _ = cx.upsert_other_background_work(
                        &SessionId::new(thread_id),
                        CODEX_PERSISTENT_GOAL_KIND,
                        bg,
                    );
                }
                Ok(resp)
            }
            "_codex/goal/get" => {
                server
                    .request("thread/goal/get", json!({ "threadId": thread_id }))
                    .await
            }
            "_codex/goal/clear" => {
                let resp = server
                    .request(
                        "thread/goal/clear",
                        json!({
                            "threadId": thread_id,
                            "origin": params.get("origin").and_then(Value::as_str).unwrap_or("user"),
                        }),
                    )
                    .await?;
                let _ = cx.upsert_other_background_work(
                    &SessionId::new(thread_id),
                    CODEX_PERSISTENT_GOAL_KIND,
                    None,
                );
                Ok(resp)
            }
            other => Err(acp::Error::method_not_found()
                .data(format!("unsupported Codex extension method `{other}`"))),
        }
    }
}

/// Top-level Codex ACP agent component implementing [`ConnectTo<Client>`]
/// for ACP v2 clients via [`BackendAgent`].
#[derive(Clone)]
pub struct CodexAgent {
    config: CodexConfig,
}

impl CodexAgent {
    #[must_use]
    pub fn new(config: CodexConfig) -> Self {
        Self { config }
    }

    #[must_use]
    pub fn from_harness_config(config: HarnessConfig) -> Self {
        Self::new(CodexConfig::from(config))
    }

    #[must_use]
    pub fn config(&self) -> &CodexConfig {
        &self.config
    }

    /// Probe whether `codex` is installed locally and report its version.
    pub async fn health(&self) -> HarnessHealth {
        probe_harness(HarnessKind::Codex, &self.config.base).await
    }
}

impl Default for CodexAgent {
    fn default() -> Self {
        Self::new(CodexConfig::default())
    }
}

impl ConnectTo<Client> for CodexAgent {
    async fn connect_to(self, client: impl ConnectTo<acp::Agent>) -> acp::Result<()> {
        BackendAgent::new(CodexBackend::new(self.config))
            .connect_to(client)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use acp_core::schema::{EnvVariable, McpServer, McpServerStdio};

    #[tokio::test]
    async fn cancel_without_server_does_not_launch_codex() {
        let config = HarnessConfig::new().with_binary("/no/such/codex");
        let backend = CodexBackend::new(config.into());
        backend
            .cancel(CancelSessionNotification::new(SessionId::new("unknown")))
            .await
            .unwrap();
        assert!(backend.server.lock().await.is_none());
    }

    #[test]
    fn thread_start_requests_user_review_except_for_auto_approve() {
        let req = NewSessionRequest::new(PathBuf::from("/tmp"));
        for mode in [
            PermissionMode::Ask,
            PermissionMode::Plan,
            PermissionMode::AcceptEdits,
        ] {
            let params =
                thread_start_params(&HarnessConfig::new().with_permission_mode(mode), &req);
            assert_eq!(params["approvalsReviewer"], "user");
            assert_eq!(params["approvalPolicy"], "on-request");
            if mode == PermissionMode::Plan {
                assert_eq!(params["sandbox"], "read-only");
            }
        }
        let base = HarnessConfig::new().with_permission_mode(PermissionMode::AutoApprove);
        assert!(
            thread_start_params(&base, &req)
                .get("approvalsReviewer")
                .is_none()
        );
    }

    #[test]
    fn thread_start_merges_mcp_servers_and_preserves_stdio_env() {
        let mut params =
            json!({"config":{"other":true,"mcp_servers":{"existing":{"command":"test"}}}});
        let server = McpServerStdio::new("kyanbasu_panel", "/mock").env(vec![
            EnvVariable::new("KYANBASU_AGENT_SOCKET", "/private/agent.sock"),
            EnvVariable::new("KYANBASU_NO_LAUNCH", "1"),
        ]);
        let req = NewSessionRequest::new(PathBuf::from("/tmp"))
            .mcp_servers(vec![McpServer::Stdio(server)]);
        let start = thread_start_params(&HarnessConfig::new(), &req);
        let servers = start["config"]["mcp_servers"].as_object().unwrap().clone();
        merge_mcp_servers(&mut params, servers);
        let config = &params["config"];
        assert_eq!(config["other"], true);
        assert_eq!(config["mcp_servers"]["existing"]["command"], "test");
        assert_eq!(
            config["mcp_servers"]["kyanbasu_panel"]["env"],
            json!({
                "KYANBASU_AGENT_SOCKET": "/private/agent.sock", "KYANBASU_NO_LAUNCH": "1"
            })
        );
    }

    #[test]
    fn initial_and_resumed_effort_clamps_unsupported_persistent_to_model_default() {
        let mut models = CodexModels::default();
        models
            .add_page(
                &json!({
                    "data": [{
                        "model": "gpt-6.2-sol",
                        "displayName": "GPT-6.2 Sol",
                        "defaultReasoningEffort": "medium",
                        "supportedReasoningEfforts": [
                            {"reasoningEffort": "low"},
                            {"reasoningEffort": "medium"},
                            {"reasoningEffort": "high"}
                        ]
                    }],
                    "nextCursor": null
                }),
                None,
            )
            .unwrap();
        assert_eq!(
            normalize_effort(&models, Some("gpt-6.2-sol"), "persistent"),
            "medium"
        );
        assert_eq!(
            normalize_effort(&models, Some("gpt-6.2-sol"), "high"),
            "high"
        );
    }
}
