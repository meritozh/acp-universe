use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use tracing::{debug, warn};

use crate::acp::{
    self, Agent, Client, ConnectTo, Stdio, UntypedMessage,
    v2::{ConnectionTo, Responder, schema as v2},
};
use crate::tracker::{BackgroundWorkTracker, ForegroundState, SessionWorkSnapshot};

/// Serve any ACP v2-capable component (`ConnectTo<Client>`) over standard input/output.
pub async fn serve_stdio(agent: impl ConnectTo<Client>) -> acp::Result<()> {
    agent.connect_to(Stdio::new()).await
}

/// Active connection context passed to [`AgentBackend`] methods so they can stream
/// ACP v2 `session/update` notifications, send `session/request_permission`, and
/// publish independent background-work state.
///
/// The session id is supplied per call because backends assign session ids and
/// extension requests carry their target id in params.
#[derive(Clone)]
pub struct SessionContext {
    connection: ConnectionTo<Client>,
    tracker: BackgroundWorkTracker,
    agent_msg_id: v2::MessageId,
    thought_msg_id: v2::MessageId,
}

impl SessionContext {
    pub(crate) fn new(
        connection: ConnectionTo<Client>,
        tracker: BackgroundWorkTracker,
        turn_seq: u64,
    ) -> Self {
        Self {
            connection,
            tracker,
            agent_msg_id: v2::MessageId::new(format!("agent-msg-{turn_seq}")),
            thought_msg_id: v2::MessageId::new(format!("thought-msg-{turn_seq}")),
        }
    }

    fn sid_str(sid: &v2::SessionId) -> String {
        sid.0.to_string()
    }

    /// Send an arbitrary ACP v2 `SessionUpdate` notification.
    pub fn send_update(
        &self,
        session_id: &v2::SessionId,
        update: v2::SessionUpdate,
    ) -> acp::Result<()> {
        self.connection
            .send_notification(v2::UpdateSessionNotification::new(
                session_id.clone(),
                update,
            ))
    }

    /// Stream an assistant text chunk (`agent_message_chunk`).
    pub fn send_text_chunk(
        &self,
        session_id: &v2::SessionId,
        text: impl Into<String>,
    ) -> acp::Result<()> {
        self.send_update(
            session_id,
            v2::SessionUpdate::AgentMessageChunk(v2::ContentChunk::new(
                v2::ContentBlock::Text(v2::TextContent::new(text)),
                self.agent_msg_id.clone(),
            )),
        )
    }

    /// Stream an internal reasoning/thinking chunk (`agent_thought_chunk`).
    pub fn send_thought_chunk(
        &self,
        session_id: &v2::SessionId,
        text: impl Into<String>,
    ) -> acp::Result<()> {
        self.send_update(
            session_id,
            v2::SessionUpdate::AgentThoughtChunk(v2::ContentChunk::new(
                v2::ContentBlock::Text(v2::TextContent::new(text)),
                self.thought_msg_id.clone(),
            )),
        )
    }

    /// Notify the client of tool call creation/progress (v2 upsert semantics).
    pub fn send_tool_call_update(
        &self,
        session_id: &v2::SessionId,
        update: v2::ToolCallUpdate,
    ) -> acp::Result<()> {
        self.send_update(session_id, v2::SessionUpdate::ToolCallUpdate(update))
    }

    /// Replace the session plan with the given entries.
    pub fn send_plan(
        &self,
        session_id: &v2::SessionId,
        entries: Vec<v2::PlanEntry>,
    ) -> acp::Result<()> {
        let plan = v2::PlanUpdate::new(v2::PlanUpdateContent::Items(v2::PlanItems::new(
            v2::PlanId::new("default"),
            entries,
        )));
        self.send_update(session_id, v2::SessionUpdate::PlanUpdate(plan))
    }

    /// Advertise updated session configuration options.
    pub fn send_config_options(
        &self,
        session_id: &v2::SessionId,
        options: Vec<v2::SessionConfigOption>,
    ) -> acp::Result<()> {
        self.send_update(
            session_id,
            v2::SessionUpdate::ConfigOptionUpdate(v2::ConfigOptionUpdate::new(options)),
        )
    }

    /// Announce or update a child subagent session (`subagent_update`).
    pub fn send_subagent_update(
        &self,
        parent_session_id: &v2::SessionId,
        update: v2::SubagentUpdate,
    ) -> acp::Result<()> {
        self.send_update(parent_session_id, v2::SessionUpdate::SubagentUpdate(update))
    }

    /// Request interactive permission from the ACP client and await its decision.
    pub async fn request_permission(
        &self,
        request: v2::RequestPermissionRequest,
    ) -> acp::Result<v2::RequestPermissionResponse> {
        let sid = Self::sid_str(&request.session_id);
        let bg = self.tracker.background_items(&sid);
        let _ = self.emit_state(
            &sid,
            v2::StateUpdate::RequiresAction(v2::RequiresActionStateUpdate::new().background(bg)),
        );

        let response = self.connection.send_request(request).block_task().await;

        let bg_after = self.tracker.background_items(&sid);
        let _ = self.emit_state(
            &sid,
            v2::StateUpdate::Running(v2::RunningStateUpdate::new().background(bg_after)),
        );

        response
    }

    /// Register an independent background work item.
    pub fn register_background_work(
        &self,
        session_id: &v2::SessionId,
        item: v2::BackgroundWork,
    ) -> acp::Result<()> {
        let sid = Self::sid_str(session_id);
        let bg = self.tracker.register_background(&sid, item);
        let current = self.tracker.snapshot(&sid).unwrap_or_default();
        self.emit_snapshot_state(&sid, &current, bg)
    }

    /// Replace or clear a custom `BackgroundWork::Other` entry matching `kind`.
    pub fn upsert_other_background_work(
        &self,
        session_id: &v2::SessionId,
        kind: &str,
        item: Option<v2::BackgroundWork>,
    ) -> acp::Result<()> {
        let sid = Self::sid_str(session_id);
        let bg = self.tracker.upsert_other_background(&sid, kind, item);
        let current = self.tracker.snapshot(&sid).unwrap_or_default();
        self.emit_snapshot_state(&sid, &current, bg)
    }

    /// Mark a background work item as completed.
    pub fn complete_background_work(
        &self,
        session_id: &v2::SessionId,
        item: &v2::BackgroundWork,
    ) -> acp::Result<()> {
        let sid = Self::sid_str(session_id);
        let bg = self.tracker.complete_background(&sid, item);
        let current = self.tracker.snapshot(&sid).unwrap_or_default();
        self.emit_snapshot_state(&sid, &current, bg)
    }

    /// Transition foreground state to `Running` (e.g. autonomous wakeup).
    pub fn notify_foreground_running(&self, session_id: &v2::SessionId) -> acp::Result<()> {
        let sid = Self::sid_str(session_id);
        let bg = self.tracker.background_items(&sid);
        self.emit_state(
            &sid,
            v2::StateUpdate::Running(v2::RunningStateUpdate::new().background(bg)),
        )
    }

    /// Transition foreground state to `Idle` while preserving active background work.
    pub fn notify_foreground_idle(
        &self,
        session_id: &v2::SessionId,
        stop_reason: Option<v2::StopReason>,
    ) -> acp::Result<()> {
        let sid = Self::sid_str(session_id);
        let bg = self.tracker.background_items(&sid);
        self.emit_state(
            &sid,
            v2::StateUpdate::Idle(
                v2::IdleStateUpdate::new()
                    .stop_reason(stop_reason)
                    .background(bg),
            ),
        )
    }

    fn emit_snapshot_state(
        &self,
        session_id: &str,
        current: &SessionWorkSnapshot,
        bg: Vec<v2::BackgroundWork>,
    ) -> acp::Result<()> {
        let state = match current.foreground {
            ForegroundState::Running => {
                v2::StateUpdate::Running(v2::RunningStateUpdate::new().background(bg))
            }
            ForegroundState::RequiresAction => {
                v2::StateUpdate::RequiresAction(v2::RequiresActionStateUpdate::new().background(bg))
            }
            ForegroundState::Unknown => {
                v2::StateUpdate::Unknown(v2::UnknownStateUpdate::new().background(bg))
            }
            ForegroundState::Idle | ForegroundState::Other(_) => v2::StateUpdate::Idle(
                v2::IdleStateUpdate::new()
                    .stop_reason(current.stop_reason.clone())
                    .background(bg),
            ),
        };
        self.emit_state(session_id, state)
    }

    fn emit_state(&self, session_id: &str, state: v2::StateUpdate) -> acp::Result<()> {
        self.tracker.apply_state_update(session_id, &state);
        self.connection
            .send_notification(v2::UpdateSessionNotification::new(
                v2::SessionId::new(session_id.to_owned()),
                v2::SessionUpdate::StateUpdate(state),
            ))
    }
}

/// High-level trait for implementing pure-Rust translated ACP v2 agents
/// (`acp-codex`, `acp-claude`). Wrap any [`AgentBackend`] in [`BackendAgent`] to
/// get a `ConnectTo<Client>` component usable over `Stdio` or in-process.
#[async_trait]
pub trait AgentBackend: Send + Sync + 'static {
    /// Human/programmatic identifier of this agent implementation.
    fn info(&self) -> v2::Implementation;

    /// Capabilities advertised during `initialize`. Defaults to the v2 baseline session group.
    fn capabilities(&self) -> v2::AgentCapabilities {
        v2::AgentCapabilities::new().session(v2::SessionCapabilities::new())
    }

    /// Optional `_meta` capabilities (e.g. `_codex/goal/*`, `_anthropic/workflow/*`).
    fn capabilities_meta(&self) -> Option<v2::Meta> {
        None
    }

    /// One-time initialization hook invoked while handling ACP `initialize`.
    ///
    /// Translating backends use this to eagerly spawn/validate their upstream CLI so
    /// that a missing or immediately-exiting harness fails the handshake instead of
    /// being deferred to the first session request.
    async fn initialize(&self) -> acp::Result<()> {
        Ok(())
    }

    /// Handle ACP v2 `session/new`.
    async fn new_session(
        &self,
        req: v2::NewSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::NewSessionResponse>;

    /// Handle ACP v2 `session/resume` (restore an existing/persisted session).
    async fn resume_session(
        &self,
        _req: v2::ResumeSessionRequest,
        _cx: SessionContext,
    ) -> acp::Result<v2::ResumeSessionResponse> {
        Err(acp::Error::method_not_found().data("session/resume not supported by this backend"))
    }

    /// Handle the execution of an accepted `session/prompt` turn.
    ///
    /// The v2 server acknowledges prompt insertion immediately; the returned
    /// [`v2::StopReason`] is emitted in the terminal `idle` state update.
    async fn prompt(
        &self,
        req: v2::PromptRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::StopReason>;

    /// Handle ACP v2 `session/cancel` notification.
    async fn cancel(&self, _notif: v2::CancelSessionNotification) -> acp::Result<()> {
        Ok(())
    }

    /// Handle `session/set_config_option` (`thought_level`, Claude `ultracode`, etc.).
    async fn set_config_option(
        &self,
        _req: v2::SetSessionConfigOptionRequest,
        _cx: SessionContext,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        Err(acp::Error::method_not_found()
            .data("session/set_config_option not supported by this backend"))
    }

    /// Handle spec-compliant `_`-prefixed extension requests.
    async fn ext_request(
        &self,
        method: &str,
        _params: serde_json::Value,
        _cx: SessionContext,
    ) -> acp::Result<serde_json::Value> {
        Err(acp::Error::method_not_found()
            .data(format!("extension method `{method}` not supported")))
    }
}

#[derive(Clone)]
struct SessionMeta {
    cwd: std::path::PathBuf,
    active: bool,
}

/// Bridges an [`AgentBackend`] into a native ACP v2 [`ConnectTo<Client>`] component
/// with non-blocking prompt acceptance, session listing/resume/close, and
/// independent background-work state snapshots.
pub struct BackendAgent<B: AgentBackend> {
    backend: Arc<B>,
    tracker: BackgroundWorkTracker,
    sessions: Arc<std::sync::Mutex<std::collections::HashMap<String, SessionMeta>>>,
    seq: Arc<AtomicU64>,
}

impl<B: AgentBackend> Clone for BackendAgent<B> {
    fn clone(&self) -> Self {
        Self {
            backend: Arc::clone(&self.backend),
            tracker: self.tracker.clone(),
            sessions: Arc::clone(&self.sessions),
            seq: Arc::clone(&self.seq),
        }
    }
}

impl<B: AgentBackend> BackendAgent<B> {
    #[must_use]
    pub fn new(backend: B) -> Self {
        Self::from_arc(Arc::new(backend))
    }

    #[must_use]
    pub fn from_arc(backend: Arc<B>) -> Self {
        Self {
            backend,
            tracker: BackgroundWorkTracker::new(),
            sessions: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            seq: Arc::new(AtomicU64::new(1)),
        }
    }

    #[must_use]
    pub fn tracker(&self) -> &BackgroundWorkTracker {
        &self.tracker
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }

    fn context(&self, cx: ConnectionTo<Client>) -> SessionContext {
        SessionContext::new(cx, self.tracker.clone(), self.next_seq())
    }
}

impl<B: AgentBackend> ConnectTo<Client> for BackendAgent<B> {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        let name = self.backend.info().name.clone();
        let this_init = self.clone();
        let this_new = self.clone();
        let this_list = self.clone();
        let this_resume = self.clone();
        let this_close = self.clone();
        let this_prompt = self.clone();
        let this_config = self.clone();
        let this_ext = self.clone();
        let this_cancel = self.clone();

        Agent
            .v2()
            .name(name)
            .on_receive_request(
                async move |req: v2::InitializeRequest,
                            responder: Responder<v2::InitializeResponse>,
                            _cx: ConnectionTo<Client>| {
                    debug!("ACP v2 initialize request");
                    this_init.backend.initialize().await?;
                    let info = this_init.backend.info();
                    let mut caps = this_init.backend.capabilities();
                    if let Some(meta) = this_init.backend.capabilities_meta() {
                        caps = caps.meta(meta);
                    }
                    let resp =
                        v2::InitializeResponse::new(req.protocol_version, info).capabilities(caps);
                    responder.respond(resp)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::NewSessionRequest,
                            responder: Responder<v2::NewSessionResponse>,
                            cx: ConnectionTo<Client>| {
                    let cwd = req.cwd.0.clone();
                    let ctx = this_new.context(cx.clone());
                    let resp = this_new.backend.new_session(req, ctx).await?;
                    let sid = resp.session_id.clone();

                    if let Ok(mut map) = this_new.sessions.lock() {
                        map.insert(sid.0.to_string(), SessionMeta { cwd, active: true });
                    }

                    let idle =
                        v2::StateUpdate::Idle(v2::IdleStateUpdate::new().background(Vec::new()));
                    this_new.tracker.apply_state_update(sid.0.as_ref(), &idle);
                    let _ = cx.send_notification(v2::UpdateSessionNotification::new(
                        sid,
                        v2::SessionUpdate::StateUpdate(idle),
                    ));

                    responder.respond(resp)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::ListSessionsRequest,
                            responder: Responder<v2::ListSessionsResponse>,
                            _cx: ConnectionTo<Client>| {
                    let infos: Vec<v2::SessionInfo> = this_list
                        .sessions
                        .lock()
                        .map(|map| {
                            map.iter()
                                .filter(|(_, meta)| {
                                    meta.active
                                        && req.cwd.as_ref().is_none_or(|cwd| cwd.0 == meta.cwd)
                                })
                                .map(|(id, meta)| {
                                    v2::SessionInfo::new(
                                        v2::SessionId::new(id.clone()),
                                        v2::AbsolutePath::new(meta.cwd.clone()),
                                    )
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    responder.respond(v2::ListSessionsResponse::new(infos))
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::ResumeSessionRequest,
                            responder: Responder<v2::ResumeSessionResponse>,
                            cx: ConnectionTo<Client>| {
                    let sid = req.session_id.clone();
                    let cwd = req.cwd.0.clone();
                    let ctx = this_resume.context(cx.clone());
                    let resp = this_resume.backend.resume_session(req, ctx).await?;

                    if let Ok(mut map) = this_resume.sessions.lock() {
                        map.insert(sid.0.to_string(), SessionMeta { cwd, active: true });
                    }

                    let bg = this_resume.tracker.background_items(sid.0.as_ref());
                    let idle = v2::StateUpdate::Idle(v2::IdleStateUpdate::new().background(bg));
                    this_resume
                        .tracker
                        .apply_state_update(sid.0.as_ref(), &idle);
                    let _ = cx.send_notification(v2::UpdateSessionNotification::new(
                        sid.clone(),
                        v2::SessionUpdate::StateUpdate(idle),
                    ));

                    responder.respond(resp)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::CloseSessionRequest,
                            responder: Responder<v2::CloseSessionResponse>,
                            _cx: ConnectionTo<Client>| {
                    let sid = req.session_id.0.to_string();
                    if let Ok(mut map) = this_close.sessions.lock()
                        && let Some(meta) = map.get_mut(&sid)
                    {
                        meta.active = false;
                    }
                    let _ = this_close
                        .backend
                        .cancel(v2::CancelSessionNotification::new(v2::SessionId::new(sid)))
                        .await;
                    responder.respond(v2::CloseSessionResponse::new())
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::PromptRequest,
                            responder: Responder<v2::PromptResponse>,
                            cx: ConnectionTo<Client>| {
                    let sid = req.session_id.clone();
                    let turn_seq = this_prompt.next_seq();
                    let user_msg_id = v2::MessageId::new(format!("user-msg-{turn_seq}"));

                    // ACP v2: acknowledge prompt acceptance immediately.
                    responder.respond(v2::PromptResponse::new(user_msg_id.clone()))?;

                    let ctx =
                        SessionContext::new(cx.clone(), this_prompt.tracker.clone(), turn_seq);
                    let backend = Arc::clone(&this_prompt.backend);
                    let tracker = this_prompt.tracker.clone();
                    let spawn_cx = cx.clone();

                    cx.spawn(async move {
                        let bg = tracker.background_items(sid.0.as_ref());
                        let running =
                            v2::StateUpdate::Running(v2::RunningStateUpdate::new().background(bg));
                        tracker.apply_state_update(sid.0.as_ref(), &running);
                        let _ = spawn_cx.send_notification(v2::UpdateSessionNotification::new(
                            sid.clone(),
                            v2::SessionUpdate::StateUpdate(running),
                        ));

                        let stop_reason = match backend.prompt(req, ctx).await {
                            Ok(reason) => reason,
                            Err(err) => {
                                warn!(%err, session_id = %sid.0, "ACP v2 prompt execution error");
                                let schema_err: v2::Error = err.into();
                                v2::StopReason::Error(v2::ErrorStopReason::new().error(schema_err))
                            }
                        };

                        let remaining_bg = tracker.background_items(sid.0.as_ref());
                        let idle = v2::StateUpdate::Idle(
                            v2::IdleStateUpdate::new()
                                .stop_reason(stop_reason)
                                .background(remaining_bg),
                        );
                        tracker.apply_state_update(sid.0.as_ref(), &idle);
                        let _ = spawn_cx.send_notification(v2::UpdateSessionNotification::new(
                            sid,
                            v2::SessionUpdate::StateUpdate(idle),
                        ));
                        Ok(())
                    })
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::SetSessionConfigOptionRequest,
                            responder: Responder<v2::SetSessionConfigOptionResponse>,
                            cx: ConnectionTo<Client>| {
                    let ctx = this_config.context(cx);
                    let resp = this_config.backend.set_config_option(req, ctx).await?;
                    responder.respond(resp)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: UntypedMessage,
                            responder: Responder<serde_json::Value>,
                            cx: ConnectionTo<Client>| {
                    if !req.method.starts_with('_') {
                        return responder.respond_with_error(
                            acp::Error::method_not_found()
                                .data(format!("method `{}` not found", req.method)),
                        );
                    }
                    let ctx = this_ext.context(cx);
                    let res = this_ext
                        .backend
                        .ext_request(&req.method, req.params, ctx)
                        .await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_notification(
                async move |notif: v2::CancelSessionNotification, cx: ConnectionTo<Client>| {
                    let backend = Arc::clone(&this_cancel.backend);
                    cx.spawn(async move {
                        let _ = backend.cancel(notif).await;
                        Ok(())
                    })
                },
                acp::on_receive_notification!(),
            )
            .connect_to(client)
            .await
    }
}
