use futures::future::{AbortHandle, Abortable};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use tokio::sync::watch;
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

/// Serializes state snapshots with detach and binds blocking replies to
/// the foreground turn that requested them, including autonomous turns.
#[derive(Default)]
struct Attachment {
    closed: bool,
    // Dropping the sender wakes every blocking request on this turn.
    permissions: Option<watch::Sender<()>>,
}

impl Attachment {
    fn close(&mut self) {
        self.closed = true;
        self.permissions = None;
    }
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
    client: Arc<v2::ClientCapabilities>,
    tracker: BackgroundWorkTracker,
    // All contexts for an attachment share this gate. A previous attachment
    // cannot publish updates after close, even if the same id is resumed.
    attachment: Arc<Mutex<Attachment>>,
    agent_msg_id: v2::MessageId,
    thought_msg_id: v2::MessageId,
}

/// A harness may withdraw a single question without ending the turn.
/// Cancel its wire request and release the foreground gate even on task abort.
struct PendingInteraction<'a> {
    context: &'a SessionContext,
    sid: &'a str,
    cancellation: acp::RequestCancellationHandle,
    ended: Option<watch::Receiver<()>>,
}

impl Drop for PendingInteraction<'_> {
    fn drop(&mut self) {
        if let Some(ended) = self.ended.take() {
            let _ = self.cancellation.cancel();
            let _ = self.context.finish_interaction(self.sid, ended);
        }
    }
}

impl SessionContext {
    pub(crate) fn new(
        connection: ConnectionTo<Client>,
        client: Arc<v2::ClientCapabilities>,
        tracker: BackgroundWorkTracker,
        turn_seq: u64,
    ) -> Self {
        Self {
            connection,
            client,
            tracker,
            attachment: Arc::default(),
            agent_msg_id: v2::MessageId::new(format!("agent-msg-{turn_seq}")),
            thought_msg_id: v2::MessageId::new(format!("thought-msg-{turn_seq}")),
        }
    }

    pub fn client_capabilities(&self) -> &v2::ClientCapabilities {
        &self.client
    }

    pub fn supports_form_elicitation(&self) -> bool {
        self.client
            .elicitation
            .as_ref()
            .is_some_and(|e| e.supports_form())
    }

    fn live(&self) -> acp::Result<std::sync::MutexGuard<'_, Attachment>> {
        let attachment = self.attachment.lock().unwrap();
        if attachment.closed {
            return Err(acp::Error::request_cancelled());
        }
        Ok(attachment)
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
        let _guard = self.live()?;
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
        self.blocking_request(&request.session_id.clone(), request)
            .await
    }

    /// Ask a session-scoped form question during a live foreground turn.
    pub async fn create_elicitation(
        &self,
        request: v2::CreateElicitationRequest,
    ) -> acp::Result<v2::CreateElicitationResponse> {
        let (v2::ElicitationMode::Form(_), v2::ElicitationScope::Session(scope)) =
            (&request.mode, request.scope())
        else {
            return Err(acp::Error::invalid_params());
        };
        if !self.supports_form_elicitation() {
            return Err(
                acp::Error::method_not_found().data("client did not advertise elicitation.form")
            );
        }
        self.blocking_request(&scope.session_id.clone(), request)
            .await
    }

    async fn blocking_request<R: acp::JsonRpcRequest>(
        &self,
        sid: &v2::SessionId,
        request: R,
    ) -> acp::Result<R::Response> {
        let sid = Self::sid_str(sid);
        let (pending, ended) = {
            let attachment = self.live()?;
            let turn = attachment
                .permissions
                .as_ref()
                .ok_or_else(acp::Error::request_cancelled)?;
            let bg = self.tracker.background_items(&sid);
            self.emit_state(
                &sid,
                v2::StateUpdate::RequiresAction(
                    v2::RequiresActionStateUpdate::new().background(bg),
                ),
            )?;
            (self.connection.send_request(request), turn.subscribe())
        };
        let mut guard = PendingInteraction {
            context: self,
            sid: &sid,
            // The handle retains raw_id() and shares the SDK drop guard. A raw
            // send_cancel_request here would cancel a dropped block_task twice.
            cancellation: pending.cancellation_handle(),
            ended: Some(ended),
        };
        let response = tokio::select! {
            biased;
            result = pending.block_task() => result,
            _ = guard.ended.as_mut().unwrap().changed() => return Err(acp::Error::request_cancelled()),
        };
        self.finish_interaction(&sid, guard.ended.take().unwrap())?;
        response
    }

    fn finish_interaction(&self, sid: &str, ended: watch::Receiver<()>) -> acp::Result<()> {
        let attachment = self.live()?;
        // Both futures may have become ready before this task was polled.
        ended
            .has_changed()
            .map_err(|_| acp::Error::request_cancelled())?;
        if attachment
            .permissions
            .as_ref()
            .is_some_and(|turn| turn.receiver_count() == 1)
        {
            let bg = self.tracker.background_items(sid);
            self.emit_state(
                sid,
                v2::StateUpdate::Running(v2::RunningStateUpdate::new().background(bg)),
            )?;
        }
        // Release the subscription before another waiter can count it.
        drop(ended);
        Ok(())
    }

    /// Current independent background work, including while a backend is detaching.
    pub fn background_items(&self, session_id: &v2::SessionId) -> Vec<v2::BackgroundWork> {
        self.tracker.background_items(&session_id.0)
    }

    /// Register an independent background work item.
    pub fn register_background_work(
        &self,
        session_id: &v2::SessionId,
        item: v2::BackgroundWork,
    ) -> acp::Result<()> {
        let sid = Self::sid_str(session_id);
        let _guard = self.live()?;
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
        let _guard = self.live()?;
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
        let _guard = self.live()?;
        let bg = self.tracker.complete_background(&sid, item);
        let current = self.tracker.snapshot(&sid).unwrap_or_default();
        self.emit_snapshot_state(&sid, &current, bg)
    }

    /// Transition foreground state to `Running` (e.g. autonomous wakeup).
    pub fn notify_foreground_running(&self, session_id: &v2::SessionId) -> acp::Result<()> {
        let sid = Self::sid_str(session_id);
        let mut attachment = self.live()?;
        attachment
            .permissions
            .get_or_insert_with(|| watch::channel(()).0);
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
        let mut attachment = self.live()?;
        attachment.permissions = None;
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

    // Caller holds the attachment guard through both the tracker and wire writes.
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
    async fn initialize(&self, _client: &v2::ClientCapabilities) -> acp::Result<()> {
        Ok(())
    }

    /// Release connection-owned resources before connect_to returns, including on error.
    async fn shutdown(&self) {}

    fn auth_methods(&self) -> Vec<v2::AuthMethod> {
        Vec::new()
    }

    async fn login(&self, _req: v2::LoginAuthRequest) -> acp::Result<v2::LoginAuthResponse> {
        Err(acp::Error::method_not_found())
    }

    async fn logout(&self, _req: v2::LogoutAuthRequest) -> acp::Result<v2::LogoutAuthResponse> {
        Err(acp::Error::method_not_found())
    }

    /// Release the attachment, including background resources, after cancellation.
    async fn close_session(&self, _sid: &v2::SessionId) -> acp::Result<()> {
        Ok(())
    }

    /// Backends with retained history stream it during resume before returning.
    fn supports_replay(&self) -> bool {
        false
    }

    /// Reject unsupported input before acknowledging insertion.
    fn validate_prompt(&self, _req: &v2::PromptRequest) -> acp::Result<()> {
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

struct Turn {
    abort: AbortHandle,
    started: bool,
    cancelled: bool,
}

struct SessionMeta {
    cwd: std::path::PathBuf,
    attachment: Arc<Mutex<Attachment>>,
    turn: Option<Turn>,
    // Only live ACP insertions are retained, never the text of prompts.
    submissions: HashMap<v2::IdempotencyKey, v2::MessageId>,
}

impl SessionMeta {
    fn new(cwd: std::path::PathBuf, ctx: &SessionContext) -> Self {
        Self {
            cwd,
            attachment: ctx.attachment.clone(),
            turn: None,
            submissions: HashMap::new(),
        }
    }
}

/// Bridges an [`AgentBackend`] into a native ACP v2 [`ConnectTo<Client>`] component
/// with non-blocking prompt acceptance, session listing/resume/close, and
/// independent background-work state snapshots.
pub struct BackendAgent<B: AgentBackend> {
    backend: Arc<B>,
    client: Arc<OnceLock<v2::ClientCapabilities>>,
    tracker: BackgroundWorkTracker,
    sessions: Arc<Mutex<HashMap<String, SessionMeta>>>,
    seq: Arc<AtomicU64>,
}

impl<B: AgentBackend> Clone for BackendAgent<B> {
    fn clone(&self) -> Self {
        Self {
            backend: Arc::clone(&self.backend),
            client: self.client.clone(),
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
            client: Arc::default(),
            tracker: BackgroundWorkTracker::new(),
            sessions: Arc::default(),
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
        SessionContext::new(
            cx,
            Arc::new(self.client.get().cloned().unwrap_or_default()),
            self.tracker.clone(),
            self.next_seq(),
        )
    }

    fn attached(
        &self,
        sid: &v2::SessionId,
        cx: ConnectionTo<Client>,
    ) -> acp::Result<SessionContext> {
        let mut ctx = self.context(cx);
        let sessions = self.sessions.lock().unwrap();
        let session = sessions
            .get(sid.0.as_ref())
            .ok_or_else(|| v2::Error::session_not_found(sid.clone()))?;
        ctx.attachment = session.attachment.clone();
        Ok(ctx)
    }

    fn accept_prompt(
        &self,
        req: v2::PromptRequest,
        responder: Responder<v2::PromptResponse>,
        cx: ConnectionTo<Client>,
    ) -> acp::Result<()> {
        let sid = req.session_id.clone();
        let mut ctx = self.context(cx.clone());
        let (abort, registration) = AbortHandle::new_pair();
        {
            let mut sessions = self.sessions.lock().unwrap();
            let Some(session) = sessions.get_mut(sid.0.as_ref()) else {
                return responder.respond_with_error(v2::Error::session_not_found(sid).into());
            };
            if let Some(key) = &req.idempotency_key
                && let Some(id) = session.submissions.get(key)
            {
                return responder.respond(v2::PromptResponse::new(id.clone()));
            }
            if session.turn.is_some() || self.tracker.snapshot(&sid.0).is_some_and(|s| !s.is_idle())
            {
                return responder
                    .respond_with_error(acp::Error::invalid_params().data("session is busy"));
            }
            if req.prompt.is_empty() {
                return responder
                    .respond_with_error(acp::Error::invalid_params().data("empty prompt"));
            }
            if let Err(err) = self.backend.validate_prompt(&req) {
                return responder.respond_with_error(err);
            }
            ctx.attachment = session.attachment.clone();
            let id = v2::MessageId::new(uuid::Uuid::new_v4().to_string());
            if let Some(key) = req.idempotency_key.clone() {
                session.submissions.insert(key, id.clone());
            }
            session.turn = Some(Turn {
                abort,
                started: false,
                cancelled: false,
            });
            ctx.send_update(
                &sid,
                v2::SessionUpdate::UserMessage(
                    v2::UserMessage::new(id.clone()).content(req.prompt.clone()),
                ),
            )?;
            responder.respond(v2::PromptResponse::new(id))?;
            ctx.notify_foreground_running(&sid)?;
        }

        let backend = self.backend.clone();
        let sessions = self.sessions.clone();
        cx.spawn(async move {
            let work = async {
                // A queued task can be cancelled before it gets its first poll.
                {
                    let mut sessions = sessions.lock().unwrap();
                    let Some(turn) = sessions.get_mut(sid.0.as_ref())
                        .filter(|s| Arc::ptr_eq(&s.attachment, &ctx.attachment))
                        .and_then(|s| s.turn.as_mut())
                    else { return Ok(v2::StopReason::Cancelled); };
                    if turn.cancelled {
                        return Ok(v2::StopReason::Cancelled);
                    }
                    turn.started = true;
                }
                backend.prompt(req, ctx.clone()).await
            };
            let Ok(result) = Abortable::new(work, registration).await else {
                // Close owns the final idle notification.
                return Ok(());
            };
            let mut sessions = sessions.lock().unwrap();
            if let Some(session) = sessions.get_mut(sid.0.as_ref())
                && Arc::ptr_eq(&session.attachment, &ctx.attachment)
                && let Some(turn) = session.turn.take()
            {
                let reason = if turn.cancelled {
                    v2::StopReason::Cancelled
                } else {
                    result.unwrap_or_else(|err| {
                        warn!(code = ?err.code, session_id = %sid.0, "ACP v2 prompt execution error");
                        v2::StopReason::Error(v2::ErrorStopReason::new().error(v2::Error::from(err)))
                    })
                };
                ctx.notify_foreground_idle(&sid, Some(reason))?;
            }
            Ok(())
        })
    }

    async fn close(&self, sid: v2::SessionId, cx: ConnectionTo<Client>) -> acp::Result<()> {
        let Some(session) = self.sessions.lock().unwrap().remove(sid.0.as_ref()) else {
            return Ok(());
        };
        session.attachment.lock().unwrap().close();
        let busy =
            session.turn.is_some() || self.tracker.snapshot(&sid.0).is_some_and(|s| !s.is_idle());
        if let Some(turn) = &session.turn {
            turn.abort.abort();
        }
        if busy
            && session
                .turn
                .as_ref()
                .is_none_or(|turn| turn.started && !turn.cancelled)
        {
            let _ = self
                .backend
                .cancel(v2::CancelSessionNotification::new(sid.clone()))
                .await;
        }
        let result = self.backend.close_session(&sid).await;
        self.tracker.remove_session(&sid.0);
        if busy {
            let idle = v2::IdleStateUpdate::new()
                .stop_reason(v2::StopReason::Cancelled)
                .background(Vec::new());
            cx.send_notification(v2::UpdateSessionNotification::new(
                sid,
                v2::SessionUpdate::StateUpdate(v2::StateUpdate::Idle(idle)),
            ))?;
        }
        result
    }
}

impl<B: AgentBackend> ConnectTo<Client> for BackendAgent<B> {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        let name = self.backend.info().name.clone();
        let this_init = self.clone();
        let login = self.backend.clone();
        let logout = self.backend.clone();
        let this_new = self.clone();
        let this_list = self.clone();
        let this_resume = self.clone();
        let this_close = self.clone();
        let this_prompt = self.clone();
        let this_config = self.clone();
        let this_ext = self.clone();
        let this_cancel = self.clone();

        let result = Agent
            .v2()
            .name(name)
            .on_receive_request(
                async move |req: v2::InitializeRequest,
                            responder: Responder<v2::InitializeResponse>,
                            _cx: ConnectionTo<Client>| {
                    debug!("ACP v2 initialize request");
                    if this_init.client.set(req.capabilities.clone()).is_err() {
                        return responder.respond_with_error(acp::Error::invalid_request());
                    }
                    if let Err(err) = this_init.backend.initialize(&req.capabilities).await {
                        return responder.respond_with_error(err);
                    }
                    let info = this_init.backend.info();
                    let mut caps = this_init.backend.capabilities();
                    if let Some(meta) = this_init.backend.capabilities_meta() {
                        caps = caps.meta(meta);
                    }
                    let resp = v2::InitializeResponse::new(req.protocol_version, info)
                        .capabilities(caps)
                        .auth_methods(this_init.backend.auth_methods());
                    responder.respond(resp)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::LoginAuthRequest,
                            responder: Responder<v2::LoginAuthResponse>,
                            _cx| {
                    responder.respond_with_result(login.login(req).await)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::LogoutAuthRequest,
                            responder: Responder<v2::LogoutAuthResponse>,
                            _cx| {
                    responder.respond_with_result(logout.logout(req).await)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::NewSessionRequest,
                            responder: Responder<v2::NewSessionResponse>,
                            cx: ConnectionTo<Client>| {
                    let cwd = req.cwd.0.clone();
                    let ctx = this_new.context(cx.clone());
                    let resp = match this_new.backend.new_session(req, ctx.clone()).await {
                        Ok(resp) => resp,
                        Err(err) => return responder.respond_with_error(err),
                    };
                    let sid = resp.session_id.clone();

                    if let Ok(mut map) = this_new.sessions.lock() {
                        map.insert(sid.0.to_string(), SessionMeta::new(cwd, &ctx));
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
                                    req.cwd.as_ref().is_none_or(|cwd| cwd.0 == meta.cwd)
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
                    let replay = req.replay_from.is_some();
                    if replay
                        && (!matches!(req.replay_from, Some(v2::ReplayFrom::Start(_)))
                            || !this_resume.backend.supports_replay())
                    {
                        return responder.respond_with_error(
                            acp::Error::invalid_params().data("unsupported replay cursor"),
                        );
                    }
                    if this_resume
                        .sessions
                        .lock()
                        .unwrap()
                        .get(sid.0.as_ref())
                        .is_some_and(|s| s.turn.is_some())
                        || this_resume
                            .tracker
                            .snapshot(&sid.0)
                            .is_some_and(|s| !s.is_idle())
                    {
                        return responder.respond_with_error(
                            acp::Error::invalid_params().data("session is busy"),
                        );
                    }
                    let ctx = this_resume.context(cx.clone());
                    let resp = match this_resume.backend.resume_session(req, ctx.clone()).await {
                        Ok(resp) => resp,
                        Err(err) => return responder.respond_with_error(err),
                    };
                    {
                        let mut sessions = this_resume.sessions.lock().unwrap();
                        let mut next = SessionMeta::new(cwd, &ctx);
                        if let Some(prev) = sessions.remove(sid.0.as_ref()) {
                            prev.attachment.lock().unwrap().close();
                            next.submissions = prev.submissions;
                        }
                        sessions.insert(sid.0.to_string(), next);
                    }
                    if replay {
                        ctx.send_update(
                            &sid,
                            v2::SessionUpdate::ReplayComplete(v2::ReplayComplete::new()),
                        )?;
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
                            cx: ConnectionTo<Client>| {
                    let result = this_close.close(req.session_id, cx).await;
                    responder.respond_with_result(result.map(|()| v2::CloseSessionResponse::new()))
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::PromptRequest,
                            responder: Responder<v2::PromptResponse>,
                            cx: ConnectionTo<Client>| {
                    this_prompt.accept_prompt(req, responder, cx)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::SetSessionConfigOptionRequest,
                            responder: Responder<v2::SetSessionConfigOptionResponse>,
                            cx: ConnectionTo<Client>| {
                    let ctx = match this_config.attached(&req.session_id, cx) {
                        Ok(ctx) => ctx,
                        Err(err) => return responder.respond_with_error(err),
                    };
                    responder
                        .respond_with_result(this_config.backend.set_config_option(req, ctx).await)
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
                    let ctx = match req
                        .params
                        .get("threadId")
                        .or_else(|| req.params.get("sessionId"))
                        .and_then(|v| v.as_str())
                    {
                        Some(sid) => match this_ext.attached(&v2::SessionId::new(sid), cx) {
                            Ok(ctx) => ctx,
                            Err(err) => return responder.respond_with_error(err),
                        },
                        None => this_ext.context(cx),
                    };
                    let res = this_ext
                        .backend
                        .ext_request(&req.method, req.params, ctx)
                        .await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_notification(
                async move |notif: v2::CancelSessionNotification, _cx: ConnectionTo<Client>| {
                    {
                        let mut sessions = this_cancel.sessions.lock().unwrap();
                        if let Some(session) = sessions.get_mut(notif.session_id.0.as_ref()) {
                            if let Some(turn) = &mut session.turn {
                                if turn.cancelled {
                                    return Ok(());
                                }
                                turn.cancelled = true;
                                if !turn.started {
                                    return Ok(());
                                }
                            } else if this_cancel
                                .tracker
                                .snapshot(&notif.session_id.0)
                                .is_none_or(|s| s.is_idle())
                            {
                                return Ok(());
                            }
                            session.attachment.lock().unwrap().permissions = None;
                        }
                    }
                    // Child sessions may be cancellable without a top-level entry.
                    this_cancel.backend.cancel(notif).await
                },
                acp::on_receive_notification!(),
            )
            .connect_to(client)
            .await;
        self.backend.shutdown().await;
        result
    }
}
