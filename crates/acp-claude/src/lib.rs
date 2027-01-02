//! Pure Rust ACP adapter for Anthropic Claude Code via bidirectional `stream-json`.
//!
//! Spawns `claude -p --verbose --input-format stream-json --output-format stream-json --include-partial-messages`
//! per ACP session and translates NDJSON events (`stream_event`, `assistant`, `user` tool results,
//! `control_request`, `result`) directly into ACP v2 notifications and permission round-trips.

pub mod protocol;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use acp_core::acp::{self, Client, ConnectTo};
use acp_core::schema as v2;
use acp_core::schema::{
    AgentCapabilities, CancelSessionNotification, Implementation, McpCapabilities,
    McpHttpCapabilities, McpServer, McpStdioCapabilities, Meta, NewSessionRequest,
    NewSessionResponse, PromptCapabilities, PromptEmbeddedContextCapabilities,
    PromptImageCapabilities, PromptRequest, RequestPermissionRequest, RequestPermissionSubject,
    ResumeSessionRequest, ResumeSessionResponse, SessionCapabilities, SessionConfigOptionValue,
    SessionId, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse, StopReason,
    ToolCallId, ToolCallUpdate,
};
use acp_core::session_model::{ModelChoice, include_model, select_model};
use acp_core::{
    AgentBackend, BackendAgent, CoreError, HarnessConfig, HarnessHealth, HarnessKind,
    JsonLinesProcess, PermissionDecision, PermissionMode, SessionContext,
    interpret_permission_response, mcp_servers_to_claude_json, probe_harness,
    standard_permission_options,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;
use tracing::{debug, trace, warn};
use uuid::Uuid;

use crate::protocol::{
    build_allow_control_response, build_claude_args, build_control_request,
    build_deny_control_response, build_user_message, claude_config_options,
    claude_result_stop_reason, claude_tool_result_to_acp, claude_tool_use_to_acp, infer_tool_kind,
    permission_mode_to_claude, translate_workflow_event,
};

/// Claude Code adapter configuration layered on top of [`HarnessConfig`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaudeConfig {
    pub base: HarnessConfig,
    /// Optional inline JSON string passed to `--mcp-config`.
    pub mcp_config_json: Option<String>,
    /// Pass `--bare` to skip local hooks/plugins/CLAUDE.md discovery.
    pub bare: bool,
    /// Claude-only toggle enabling Dynamic Workflows (`ultracode`) independently of effort level.
    pub ultracode: bool,
    /// Pass `--forward-subagent-text` so subagent output is forwarded with `parent_tool_use_id` (default `true`).
    pub forward_subagent_text: bool,
}

impl Default for ClaudeConfig {
    fn default() -> Self {
        Self {
            base: HarnessConfig::default(),
            mcp_config_json: None,
            bare: false,
            ultracode: false,
            forward_subagent_text: true,
        }
    }
}

impl From<HarnessConfig> for ClaudeConfig {
    fn from(base: HarnessConfig) -> Self {
        Self {
            base,
            ..Self::default()
        }
    }
}

struct ActiveTurnState {
    usage: protocol::ClaudeUsage,
    cx: SessionContext,
    completion_tx: Option<oneshot::Sender<acp::Result<StopReason>>>,
    streamed_any_text: bool,
    streamed_any_thought: bool,
    announced_tools: HashSet<String>,
    cancelled: Arc<AtomicBool>,
}

const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
const DISCONNECTED: &str = "claude process disconnected";
type ControlResult = Result<Value, String>;
type ControlWaiters = std::sync::Mutex<HashMap<String, oneshot::Sender<ControlResult>>>;

// Remove unanswered requests even when a caller drops the control future.
struct PendingControl<'a> {
    id: String,
    waiters: &'a ControlWaiters,
}

impl Drop for PendingControl<'_> {
    fn drop(&mut self) {
        self.waiters.lock().unwrap().remove(&self.id);
    }
}

fn dispatch_control_response(waiters: &ControlWaiters, response: &Value) {
    let Some(id) = response["request_id"].as_str() else {
        return;
    };
    let Some(tx) = waiters.lock().unwrap().remove(id) else {
        // Late responses and fire-and-forget requests have no waiter.
        return;
    };
    let outcome = match response["subtype"].as_str() {
        Some("success") => Ok(response["response"].clone()),
        Some("error") => Err(response["error"]
            .as_str()
            .unwrap_or("Claude control request failed")
            .into()),
        _ => Err("invalid Claude control response".into()),
    };
    let _ = tx.send(outcome);
}

struct ClaudeSessionHandle {
    session_id: String,
    process: Arc<JsonLinesProcess>,
    _dispatcher: JoinSet<()>,
    active_turn: Arc<Mutex<Option<ActiveTurnState>>>,
    pending_controls: Arc<ControlWaiters>,
    models: Vec<ModelChoice>,
    model: Mutex<String>,
    effort: Arc<Mutex<String>>,
    ultracode: Arc<AtomicBool>,
    /// Child subagent/task IDs announced by Dynamic Workflows so standard
    /// `session/cancel(child_id)` routes to `stop_task` on the parent process.
    subagent_ids: Arc<Mutex<HashSet<String>>>,
}

impl ClaudeSessionHandle {
    async fn config_options(&self) -> Vec<v2::SessionConfigOption> {
        let model = self.model.lock().await;
        let effort = self.effort.lock().await;
        claude_config_options(
            &effort,
            self.ultracode.load(Ordering::Relaxed),
            &model,
            &self.models,
        )
    }

    async fn control(&self, request: Value, timeout: Duration) -> ControlResult {
        let pending = PendingControl {
            id: Uuid::new_v4().to_string(),
            waiters: &self.pending_controls,
        };
        let (tx, rx) = oneshot::channel();
        pending
            .waiters
            .lock()
            .unwrap()
            .insert(pending.id.clone(), tx);
        self.process
            .send_json(&build_control_request(&pending.id, request))
            .map_err(|_| DISCONNECTED.to_owned())?;
        tokio::time::timeout(timeout, rx)
            .await
            .map_err(|_| "Claude control request timed out".to_owned())?
            .map_err(|_| DISCONNECTED.to_owned())?
    }

    async fn spawn(
        config: &ClaudeConfig,
        cwd: PathBuf,
        resume_id: Option<String>,
        selected_model: Option<&str>,
        mcp_servers: &[McpServer],
    ) -> acp::Result<Arc<Self>> {
        let session_id = resume_id
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        let merged_mcp = mcp_servers_to_claude_json(mcp_servers, config.mcp_config_json.as_deref());

        let binary = config.base.effective_binary(HarnessKind::Claude);
        let launch = config.base.model.as_deref();
        let model = selected_model
            .or(launch)
            .filter(|id| *id != "default" || launch.is_some());
        let args = build_claude_args(
            &config.base,
            model,
            resume_id.as_deref(),
            resume_id.is_none().then_some(session_id.as_str()),
            merged_mcp.as_deref(),
            config.bare,
            config.forward_subagent_text,
        );

        let cwd = std::path::absolute(config.base.cwd.as_ref().unwrap_or(&cwd))
            .map_err(CoreError::from)?;
        let (process, mut stdout_rx) = JsonLinesProcess::spawn_with_options(
            &binary,
            &args,
            acp_core::SpawnOptions {
                cwd: Some(&cwd),
                ..(&config.base).into()
            },
        )
        .map_err(acp::Error::from)?;
        let process = Arc::new(process);
        let active_turn: Arc<Mutex<Option<ActiveTurnState>>> = Arc::new(Mutex::new(None));
        let subagent_ids: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
        let pending_controls = Arc::new(ControlWaiters::default());
        let disp_controls = Arc::clone(&pending_controls);

        let disp_process = Arc::clone(&process);
        let disp_turn = Arc::clone(&active_turn);
        let disp_subagents = Arc::clone(&subagent_ids);
        let disp_session_id = session_id.clone();

        // Dropping the handle aborts the dispatcher and its permission tasks,
        // including cancellation before the handle is registered.
        let mut dispatcher = JoinSet::new();
        dispatcher.spawn(async move {
            let mut permissions = JoinSet::new();
            while let Some(line) = stdout_rx.recv().await {
                let event: Value = match serde_json::from_str(&line) {
                    Ok(v) => v,
                    Err(_) => {
                        warn!("ignoring non-JSON line from claude stdout");
                        continue;
                    }
                };

                if let Some(wf) = translate_workflow_event(&event) {
                    handle_workflow_translation(&disp_session_id, wf, &disp_turn, &disp_subagents)
                        .await;
                    continue;
                }

                let event_type = event.get("type").and_then(Value::as_str).unwrap_or("");
                if matches!(
                    event_type,
                    "stream_event" | "assistant" | "result" | "message_start" | "message_delta"
                ) && let Some(turn) = disp_turn.lock().await.as_mut()
                    && let Some(usage) = turn.usage.update(&event)
                {
                    let _ = turn.cx.send_update(
                        &SessionId::new(disp_session_id.clone()),
                        v2::SessionUpdate::UsageUpdate(usage),
                    );
                }
                match event_type {
                    "system" => {
                        let subtype = event.get("subtype").and_then(Value::as_str);
                        debug!(
                            session_id = %disp_session_id,
                            ?subtype,
                            "claude system event"
                        );
                    }
                    "stream_event" => {
                        if let Some(inner) = event.get("event") {
                            handle_stream_event(&disp_session_id, inner, &disp_turn).await;
                        }
                    }
                    "assistant" => {
                        handle_assistant_event(&disp_session_id, &event, &disp_turn).await;
                    }
                    "user" => {
                        handle_user_tool_results(&disp_session_id, &event, &disp_turn).await;
                    }
                    "control_response" => {
                        dispatch_control_response(&disp_controls, &event["response"]);
                    }
                    "control_request" => {
                        let proc_ref = Arc::clone(&disp_process);
                        let turn_ref = Arc::clone(&disp_turn);
                        let sid = disp_session_id.clone();
                        let cwd = cwd.clone();
                        while permissions.try_join_next().is_some() {}
                        permissions.spawn(async move {
                            handle_control_request(&sid, &event, &proc_ref, &turn_ref, &cwd).await;
                        });
                    }
                    "result" => {
                        let mut guard = disp_turn.lock().await;
                        if let Some(mut turn) = guard.take() {
                            let is_error = event
                                .get("is_error")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            let cancelled = turn.cancelled.load(Ordering::Relaxed);
                            let outcome = if is_error && !cancelled {
                                Err(acp::Error::internal_error().data("claude turn failed"))
                            } else {
                                Ok(claude_result_stop_reason(&event, cancelled))
                            };
                            if let Some(tx) = turn.completion_tx.take() {
                                let _ = tx.send(outcome);
                            }
                        }
                    }
                    other => {
                        trace!(event_type = other, "unhandled claude stream-json event");
                    }
                }
            }

            // The process has latched EOF before we drain the active turn.
            for (_, tx) in disp_controls.lock().unwrap().drain() {
                let _ = tx.send(Err(DISCONNECTED.to_owned()));
            }
            if let Some(mut turn) = disp_turn.lock().await.take()
                && let Some(tx) = turn.completion_tx.take()
            {
                let _ = tx.send(Err(disp_process
                    .disconnect_error("claude process disconnected")
                    .await));
            }
        });

        let initial_effort = config
            .base
            .effort
            .clone()
            .unwrap_or_else(|| "high".to_owned());

        let current = model.unwrap_or("default");
        let mut handle = Self {
            session_id,
            process,
            _dispatcher: dispatcher,
            active_turn,
            pending_controls,
            models: Vec::new(),
            model: Mutex::new(current.to_owned()),
            effort: Arc::new(Mutex::new(initial_effort)),
            ultracode: Arc::new(AtomicBool::new(config.ultracode)),
            subagent_ids,
        };
        // Older Claude versions may not support the optional control handshake.
        match handle
            .control(json!({"subtype":"initialize"}), CONTROL_TIMEOUT)
            .await
        {
            Ok(response) => {
                handle.models = protocol::claude_models(&response, current);
                // A resumed process can start on a different model. Keep the
                // original launch choice available for switching back.
                include_model(&mut handle.models, launch.unwrap_or("default"));
            }
            Err(_) => debug!("Claude control initialization unavailable"),
        }
        Ok(Arc::new(handle))
    }
}

async fn handle_workflow_translation(
    session_id: &str,
    wf: crate::protocol::WorkflowEventTranslation,
    active_turn: &Arc<Mutex<Option<ActiveTurnState>>>,
    subagent_ids: &Arc<Mutex<HashSet<String>>>,
) {
    let cx = active_turn
        .lock()
        .await
        .as_ref()
        .map(|turn| turn.cx.clone());
    let Some(cx) = cx else {
        return;
    };

    let sid = SessionId::new(session_id.to_owned());

    if let Some(tool_update) = wf.tool_update {
        let _ = cx.send_tool_call_update(&sid, tool_update);
    }
    if let Some(wf_id) = wf.workflow_tool_id {
        let bg_tool =
            v2::BackgroundWork::ToolCall(v2::BackgroundToolCall::new(v2::ToolCallId::new(wf_id)));
        if wf.workflow_active {
            let _ = cx.register_background_work(&sid, bg_tool);
        } else {
            let _ = cx.complete_background_work(&sid, &bg_tool);
        }
    }
    if let Some(plan) = wf.plan {
        let _ = cx.send_plan(&sid, plan);
    }
    for (child_id, sub_update, active) in wf.subagent_updates {
        subagent_ids.lock().await.insert(child_id.clone());
        let _ = cx.send_subagent_update(&sid, sub_update);
        let bg_sub =
            v2::BackgroundWork::Subagent(v2::BackgroundSubagent::new(v2::SessionId::new(child_id)));
        if active {
            let _ = cx.register_background_work(&sid, bg_sub);
        } else {
            let _ = cx.complete_background_work(&sid, &bg_sub);
        }
    }
}

async fn handle_stream_event(
    session_id: &str,
    inner: &Value,
    active_turn: &Arc<Mutex<Option<ActiveTurnState>>>,
) {
    let inner_type = inner.get("type").and_then(Value::as_str).unwrap_or("");
    let mut guard = active_turn.lock().await;
    let Some(turn) = guard.as_mut() else {
        return;
    };
    let sid = SessionId::new(session_id);

    match inner_type {
        "content_block_start" => {
            if let Some(block) = inner.get("content_block")
                && block.get("type").and_then(Value::as_str) == Some("tool_use")
                && let Some(call) = claude_tool_use_to_acp(block)
            {
                turn.announced_tools.insert(call.tool_call_id.0.to_string());
                let _ = turn.cx.send_tool_call_update(&sid, call);
            }
        }
        "content_block_delta" => {
            let Some(delta) = inner.get("delta") else {
                return;
            };
            match delta.get("type").and_then(Value::as_str) {
                Some("text_delta") => {
                    if let Some(text) = delta.get("text").and_then(Value::as_str)
                        && !text.is_empty()
                    {
                        turn.streamed_any_text = true;
                        let _ = turn.cx.send_text_chunk(&sid, text);
                    }
                }
                Some("thinking_delta") => {
                    if let Some(thinking) = delta.get("thinking").and_then(Value::as_str)
                        && !thinking.is_empty()
                    {
                        turn.streamed_any_thought = true;
                        let _ = turn.cx.send_thought_chunk(&sid, thinking);
                    }
                }
                _ => {}
            }
        }
        _ => {}
    }
}

async fn handle_assistant_event(
    session_id: &str,
    event: &Value,
    active_turn: &Arc<Mutex<Option<ActiveTurnState>>>,
) {
    let Some(blocks) = event.pointer("/message/content").and_then(Value::as_array) else {
        return;
    };
    let mut guard = active_turn.lock().await;
    let Some(turn) = guard.as_mut() else {
        return;
    };
    let sid = SessionId::new(session_id);

    for block in blocks {
        match block.get("type").and_then(Value::as_str) {
            Some("text") if !turn.streamed_any_text => {
                if let Some(text) = block.get("text").and_then(Value::as_str)
                    && !text.is_empty()
                {
                    let _ = turn.cx.send_text_chunk(&sid, text);
                }
            }
            Some("thinking") if !turn.streamed_any_thought => {
                if let Some(text) = block.get("thinking").and_then(Value::as_str)
                    && !text.is_empty()
                {
                    let _ = turn.cx.send_thought_chunk(&sid, text);
                }
            }
            Some("tool_use") => {
                if let Some(call) = claude_tool_use_to_acp(block) {
                    let id = call.tool_call_id.0.to_string();
                    if turn.announced_tools.insert(id) {
                        let _ = turn.cx.send_tool_call_update(&sid, call);
                    }
                }
            }
            _ => {}
        }
    }

    // Reset per-message streaming flags so subsequent assistant turns within the
    // same prompt (after tool results) still work cleanly.
    turn.streamed_any_text = false;
    turn.streamed_any_thought = false;
}

async fn handle_user_tool_results(
    session_id: &str,
    event: &Value,
    active_turn: &Arc<Mutex<Option<ActiveTurnState>>>,
) {
    let Some(blocks) = event.pointer("/message/content").and_then(Value::as_array) else {
        return;
    };
    let guard = active_turn.lock().await;
    let Some(turn) = guard.as_ref() else {
        return;
    };
    let sid = SessionId::new(session_id);

    for block in blocks {
        if block.get("type").and_then(Value::as_str) == Some("tool_result")
            && let Some(update) = claude_tool_result_to_acp(block)
        {
            let _ = turn.cx.send_tool_call_update(&sid, update);
        }
    }
}

async fn handle_control_request(
    session_id: &str,
    event: &Value,
    process: &Arc<JsonLinesProcess>,
    active_turn: &Arc<Mutex<Option<ActiveTurnState>>>,
    cwd: &std::path::Path,
) {
    let Some(request_id) = event.get("request_id").and_then(Value::as_str) else {
        return;
    };
    let Some(req) = event.get("request") else {
        return;
    };
    let subtype = req.get("subtype").and_then(Value::as_str).unwrap_or("");
    if subtype != "can_use_tool" {
        let resp = build_deny_control_response(
            request_id,
            &format!("unsupported claude control request subtype: {subtype}"),
            false,
        );
        let _ = process.send_json(&resp);
        return;
    }

    let tool_name = req
        .get("tool_name")
        .and_then(Value::as_str)
        .unwrap_or("Tool");
    let mut tool_input = req.get("input").cloned().unwrap_or_else(|| json!({}));
    let tool_use_id = req
        .get("tool_use_id")
        .and_then(Value::as_str)
        .unwrap_or(request_id);

    let cx = active_turn
        .lock()
        .await
        .as_ref()
        .map(|turn| turn.cx.clone());

    if tool_name == "AskUserQuestion"
        && let Some(cx) = cx.as_ref().filter(|cx| cx.supports_form_elicitation())
        && let Some(questions) = protocol::parse_questions(&tool_input)
    {
        let form = questions.request(session_id, tool_use_id);
        let response = match cx.create_elicitation(form).await.map(|r| r.action) {
            Ok(v2::ElicitationAction::Accept(accepted)) => {
                tool_input["answers"] = questions.answers(accepted);
                build_allow_control_response(request_id, tool_input)
            }
            Ok(v2::ElicitationAction::Decline) => {
                build_deny_control_response(request_id, "The user declined to answer", false)
            }
            _ => build_deny_control_response(request_id, "Cancelled by ACP client", true),
        };
        let _ = process.send_json(&response);
        return;
    }

    let decision = if let Some(cx) = cx {
        let options = standard_permission_options();
        // Only the CLI's structured server identity is provenance. Tool input is untrusted.
        let meta = req.get("mcp_server").and_then(|server| {
            let name = server["name"].as_str()?;
            let source = server["source"].as_str()?;
            Some(Meta::from_iter([(
                "acpUniverse".to_owned(),
                json!({"mcpServer": {"name": name, "source": source}}),
            )]))
        });
        let title = format!("Allow {tool_name}");
        let mut tc = ToolCallUpdate::new(ToolCallId::new(tool_use_id.to_owned()))
            .title(title.clone())
            .name(tool_name.to_owned())
            .kind(infer_tool_kind(tool_name))
            .raw_input(tool_input.clone());
        let locations = protocol::tool_locations(&tool_input, cwd);
        if !locations.is_empty() {
            tc = tc.locations(locations);
        }
        if let Some(meta) = meta {
            tc = tc.meta(meta);
        }
        let acp_req = RequestPermissionRequest::new(
            SessionId::new(session_id.to_owned()),
            title,
            options.clone(),
        )
        .subject(RequestPermissionSubject::from(tc));
        match cx.request_permission(acp_req).await {
            Ok(resp) => interpret_permission_response(&resp, &options),
            Err(err) => {
                warn!(%err, "ACP client permission request failed; denying Claude tool");
                PermissionDecision::RejectOnce
            }
        }
    } else {
        PermissionDecision::RejectOnce
    };

    let control_reply = match decision {
        PermissionDecision::AllowOnce | PermissionDecision::AllowAlways => {
            build_allow_control_response(request_id, tool_input)
        }
        PermissionDecision::RejectOnce | PermissionDecision::RejectAlways => {
            build_deny_control_response(request_id, "Denied by ACP client", false)
        }
        PermissionDecision::Cancelled => {
            build_deny_control_response(request_id, "Cancelled by ACP client", true)
        }
    };
    let _ = process.send_json(&control_reply);
}

/// Pure Rust [`AgentBackend`] driving Claude Code's bidirectional `stream-json` protocol.
pub struct ClaudeBackend {
    config: ClaudeConfig,
    sessions: Mutex<HashMap<String, Arc<ClaudeSessionHandle>>>,
}

impl ClaudeBackend {
    #[must_use]
    pub fn new(config: ClaudeConfig) -> Self {
        Self {
            config,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    pub async fn shutdown_all(&self) {
        let drained: Vec<_> = self.sessions.lock().await.drain().collect();
        let mut shutdowns = JoinSet::new();
        for (_, session) in drained {
            shutdowns.spawn(async move { session.process.shutdown().await });
        }
        shutdowns.join_all().await;
    }
}

#[async_trait]
impl AgentBackend for ClaudeBackend {
    async fn shutdown(&self) {
        self.shutdown_all().await;
    }

    fn info(&self) -> Implementation {
        Implementation::new("acp-claude", env!("CARGO_PKG_VERSION"))
            .title("ACP Universe Claude Code Adapter".to_owned())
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
            "anthropic".to_owned(),
            json!({
                "dynamicWorkflows": true,
                "ultracode": true,
                "subagentStreaming": self.config.forward_subagent_text,
                "extMethods": ["_anthropic/workflow/stop_task"]
            }),
        );
        Some(meta)
    }

    async fn new_session(
        &self,
        req: NewSessionRequest,
        _cx: SessionContext,
    ) -> acp::Result<NewSessionResponse> {
        let handle =
            ClaudeSessionHandle::spawn(&self.config, req.cwd.0, None, None, &req.mcp_servers)
                .await?;
        let session_id = handle.session_id.clone();
        let options = handle.config_options().await;
        self.sessions
            .lock()
            .await
            .insert(session_id.clone(), handle);
        Ok(NewSessionResponse::new(SessionId::new(session_id)).config_options(options))
    }

    async fn resume_session(
        &self,
        req: ResumeSessionRequest,
        _cx: SessionContext,
    ) -> acp::Result<ResumeSessionResponse> {
        let id = req.session_id.0.to_string();
        let previous = self.sessions.lock().await.get(&id).cloned();
        let selected = match previous {
            Some(handle) => Some(handle.model.lock().await.clone()),
            None => None,
        };
        let handle = ClaudeSessionHandle::spawn(
            &self.config,
            req.cwd.0,
            Some(id.clone()),
            selected.as_deref(),
            &req.mcp_servers,
        )
        .await?;
        let options = handle.config_options().await;
        let previous = self.sessions.lock().await.insert(id, handle);
        if let Some(previous) = previous {
            previous.process.shutdown().await;
        }
        Ok(ResumeSessionResponse::new().config_options(options))
    }

    async fn close_session(&self, sid: &SessionId) -> acp::Result<()> {
        let session = self.sessions.lock().await.remove(sid.0.as_ref());
        if let Some(session) = session {
            session.process.shutdown().await;
        }
        Ok(())
    }

    async fn prompt(&self, req: PromptRequest, cx: SessionContext) -> acp::Result<StopReason> {
        let session_id = req.session_id.0.to_string();
        let session = self
            .sessions
            .lock()
            .await
            .get(&session_id)
            .cloned()
            .ok_or_else(|| CoreError::SessionNotFound(session_id.clone()))?;

        let (completion_tx, completion_rx) = oneshot::channel();
        {
            let mut active = session.active_turn.lock().await;
            if active.is_some() {
                return Err(acp::Error::invalid_params().data("Claude session is busy"));
            }
            *active = Some(ActiveTurnState {
                usage: protocol::ClaudeUsage::default(),
                cx,
                completion_tx: Some(completion_tx),
                streamed_any_text: false,
                streamed_any_thought: false,
                announced_tools: HashSet::new(),
                cancelled: Arc::new(AtomicBool::new(false)),
            });
        }

        let user_msg = build_user_message(&req.prompt);
        if session.process.send_json(&user_msg).is_err() {
            *session.active_turn.lock().await = None;
            return Err(session
                .process
                .disconnect_error("claude process disconnected")
                .await);
        }

        completion_rx.await.map_err(|_| {
            acp::Error::internal_error().data("claude turn completion channel closed")
        })?
    }

    async fn cancel(&self, notif: CancelSessionNotification) -> acp::Result<()> {
        let target_id = notif.session_id.0.to_string();
        let sessions = self.sessions.lock().await;

        // 1. Direct parent session cancel -> interrupt whole turn
        if let Some(session) = sessions.get(&target_id).cloned() {
            drop(sessions);
            if let Some(active) = session.active_turn.lock().await.as_ref() {
                active.cancelled.store(true, Ordering::Relaxed);
            }
            let req = build_control_request(
                &Uuid::new_v4().to_string(),
                json!({ "subtype": "interrupt" }),
            );
            let _ = session.process.send_json(&req);
            return Ok(());
        }

        // 2. Child subagent session cancel (standard ACP `session/cancel(child_id)`) -> fine-grained `stop_task`
        for session in sessions.values() {
            if session.subagent_ids.lock().await.contains(&target_id) {
                let req = build_control_request(
                    &Uuid::new_v4().to_string(),
                    json!({
                        "subtype": "stop_task",
                        "task_id": target_id,
                    }),
                );
                let _ = session.process.send_json(&req);
                return Ok(());
            }
        }
        Ok(())
    }

    async fn set_config_option(
        &self,
        req: SetSessionConfigOptionRequest,
        cx: SessionContext,
    ) -> acp::Result<SetSessionConfigOptionResponse> {
        let session_id = req.session_id.0.to_string();
        let session = self
            .sessions
            .lock()
            .await
            .get(&session_id)
            .cloned()
            .ok_or_else(|| CoreError::SessionNotFound(session_id.clone()))?;

        match req.config_id.0.as_ref() {
            "model" => {
                let choice = select_model(&req.value, &session.models)?;
                let mut model = session.model.lock().await;
                session
                    .control(
                        json!({"subtype":"set_model","model":choice.id}),
                        CONTROL_TIMEOUT,
                    )
                    .await
                    .map_err(|_| {
                        acp::Error::internal_error().data("Claude did not confirm set_model")
                    })?;
                model.clone_from(&choice.id);
            }
            "thought_level" => {
                let SessionConfigOptionValue::Id { value: val } = &req.value else {
                    return Err(acp::Error::invalid_params()
                        .data("`thought_level` expects a select value id"));
                };
                let level = val.0.as_ref();
                if !matches!(level, "low" | "medium" | "high" | "xhigh" | "max") {
                    return Err(acp::Error::invalid_params().data(format!(
                        "invalid Claude thought_level `{level}`; expected low|medium|high|xhigh|max"
                    )));
                }
                let ctrl = build_control_request(
                    &Uuid::new_v4().to_string(),
                    json!({
                        "subtype": "set_effort",
                        "effort": level,
                    }),
                );
                session.process.send_json(&ctrl)?;
                *session.effort.lock().await = level.to_owned();
            }
            "ultracode" => {
                let SessionConfigOptionValue::Boolean { value: enabled } = req.value else {
                    return Err(acp::Error::invalid_params()
                        .data("`ultracode` expects a boolean value (Claude-only)"));
                };
                let ctrl = build_control_request(
                    &Uuid::new_v4().to_string(),
                    json!({
                        "subtype": "set_ultracode",
                        "enabled": enabled,
                    }),
                );
                session.process.send_json(&ctrl)?;
                session.ultracode.store(enabled, Ordering::Relaxed);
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
                let ctrl = build_control_request(
                    &Uuid::new_v4().to_string(),
                    json!({
                        "subtype": "set_permission_mode",
                        "mode": permission_mode_to_claude(mode),
                    }),
                );
                session.process.send_json(&ctrl).map_err(acp::Error::from)?;
            }
            other => {
                return Err(acp::Error::invalid_params()
                    .data(format!("unknown Claude config option `{other}`")));
            }
        }

        let options = session.config_options().await;
        cx.send_config_options(&req.session_id, options.clone())?;
        Ok(SetSessionConfigOptionResponse::new(options))
    }

    async fn ext_request(
        &self,
        method: &str,
        params: Value,
        _cx: SessionContext,
    ) -> acp::Result<Value> {
        match method {
            "_anthropic/workflow/stop_task" => {
                let session_id = params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .ok_or_else(|| acp::Error::invalid_params().data("missing `sessionId`"))?;
                let task_id = params
                    .get("taskId")
                    .and_then(Value::as_str)
                    .ok_or_else(|| acp::Error::invalid_params().data("missing `taskId`"))?;
                let session = self
                    .sessions
                    .lock()
                    .await
                    .get(session_id)
                    .cloned()
                    .ok_or_else(|| CoreError::SessionNotFound(session_id.to_owned()))?;
                let req = build_control_request(
                    &Uuid::new_v4().to_string(),
                    json!({
                        "subtype": "stop_task",
                        "task_id": task_id,
                    }),
                );
                session.process.send_json(&req).map_err(acp::Error::from)?;
                Ok(json!({ "stopped": true, "taskId": task_id }))
            }
            other => Err(acp::Error::method_not_found()
                .data(format!("unsupported Claude extension method `{other}`"))),
        }
    }
}

/// Top-level Claude Code ACP agent component implementing [`ConnectTo<Client>`]
/// for ACP v2 clients via [`BackendAgent`].
#[derive(Clone)]
pub struct ClaudeAgent {
    config: ClaudeConfig,
}

impl ClaudeAgent {
    #[must_use]
    pub fn new(config: ClaudeConfig) -> Self {
        Self { config }
    }

    #[must_use]
    pub fn from_harness_config(config: HarnessConfig) -> Self {
        Self::new(ClaudeConfig::from(config))
    }

    #[must_use]
    pub fn config(&self) -> &ClaudeConfig {
        &self.config
    }

    /// Probe whether `claude` is installed locally and report its version.
    pub async fn health(&self) -> HarnessHealth {
        probe_harness(HarnessKind::Claude, &self.config.base).await
    }
}

impl Default for ClaudeAgent {
    fn default() -> Self {
        Self::new(ClaudeConfig::default())
    }
}

impl ConnectTo<Client> for ClaudeAgent {
    async fn connect_to(self, client: impl ConnectTo<acp::Agent>) -> acp::Result<()> {
        if self.config.base.effort.as_deref() == Some("persistent") {
            return Err(acp::Error::invalid_params().data("persistent is Codex only"));
        }
        BackendAgent::new(ClaudeBackend::new(self.config))
            .connect_to(client)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn controls_correlate_reordered_replies_and_release_waiters_on_timeout_and_eof() {
        let script = r#"
import sys, json
def respond(req, subtype="success", **fields):
    print(json.dumps(dict(type="control_response",response=dict(
        request_id=req["request_id"],subtype=subtype,**fields))),flush=True)
for line in sys.stdin:
    req = json.loads(line)
    kind = req["request"]["subtype"]
    if kind == "initialize": respond(req, response=dict(models=[]))
    elif kind == "first": first = req
    elif kind == "second":
        respond(req, "error", error="rejected")
        respond(first, response=dict(ok=True))
    elif kind == "ignore": ignored = req
    elif kind == "after":
        respond(ignored, response=dict(late=True))
        respond(req, response=dict(after=True))
    elif kind == "exit": sys.exit(0)
"#;
        let config = HarnessConfig::new()
            .with_binary("/unused")
            .with_command_wrapper(["python3", "-c", script]);
        let session =
            ClaudeSessionHandle::spawn(&config.into(), std::env::temp_dir(), None, None, &[])
                .await
                .unwrap();
        let send = |kind: &str| session.control(json!({"subtype":kind}), CONTROL_TIMEOUT);
        let (first, second) = tokio::join!(biased; send("first"), send("second"));
        assert_eq!(first.unwrap(), json!({"ok":true}));
        assert_eq!(second.unwrap_err(), "rejected");
        let error = session
            .control(json!({"subtype":"ignore"}), Duration::from_millis(20))
            .await
            .unwrap_err();
        assert!(error.contains("timed out"));
        assert!(session.pending_controls.lock().unwrap().is_empty());
        assert_eq!(send("after").await.unwrap(), json!({"after":true}));
        let (a, b) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(biased; send("first"), send("exit"))
        })
        .await
        .unwrap();
        assert_eq!(a.unwrap_err(), DISCONNECTED);
        assert_eq!(b.unwrap_err(), DISCONNECTED);
        assert_eq!(send("after").await.unwrap_err(), DISCONNECTED);
        assert!(session.pending_controls.lock().unwrap().is_empty());
        session.process.shutdown().await;
    }
}
