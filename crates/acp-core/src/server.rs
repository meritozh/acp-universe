use std::sync::Arc;

use async_trait::async_trait;
use tracing::{debug, warn};

use crate::acp::{self, Agent, Client, ConnectTo, Stdio, UntypedMessage, v1::ConnectionTo};
use crate::schema::{
    AgentCapabilities, CancelNotification, ConfigOptionUpdate, ContentBlock, ContentChunk,
    Implementation, InitializeRequest, InitializeResponse, LoadSessionRequest, LoadSessionResponse,
    Meta, NewSessionRequest, NewSessionResponse, Plan, PromptRequest, PromptResponse,
    RequestPermissionRequest, RequestPermissionResponse, SessionConfigOption, SessionId,
    SessionNotification, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, SetSessionModeRequest, SetSessionModeResponse, TextContent,
    ToolCall, ToolCallUpdate,
};
use crate::v2_support::{V2SessionBridge, convert_via_json};

/// Serve any ACP-capable component (`ConnectTo<Client>`) over standard input/output.
pub async fn serve_stdio(agent: impl ConnectTo<Client>) -> acp::Result<()> {
    agent.connect_to(Stdio::new()).await
}

#[derive(Clone)]
enum SessionTransport {
    V1(ConnectionTo<Client>),
    V2(Arc<V2SessionBridge>),
}

/// Active connection context passed to [`AgentBackend`] methods so they can stream
/// ACP `session/update` notifications, send `session/request_permission` requests,
/// and publish ACP v2 independent background work items.
#[derive(Clone)]
pub struct SessionContext {
    transport: SessionTransport,
}

impl SessionContext {
    #[must_use]
    pub fn new(connection: ConnectionTo<Client>) -> Self {
        Self {
            transport: SessionTransport::V1(connection),
        }
    }

    pub(crate) fn from_v2(bridge: Arc<V2SessionBridge>) -> Self {
        Self {
            transport: SessionTransport::V2(bridge),
        }
    }

    /// Access the underlying `agent-client-protocol` v1 connection handle (returns `None` on v2).
    #[must_use]
    pub fn connection(&self) -> Option<&ConnectionTo<Client>> {
        match &self.transport {
            SessionTransport::V1(cx) => Some(cx),
            SessionTransport::V2(_) => None,
        }
    }

    /// Returns `true` when this session is connected over ACP v2.
    #[must_use]
    pub fn is_v2(&self) -> bool {
        matches!(self.transport, SessionTransport::V2(_))
    }

    /// Send an arbitrary `SessionUpdate` notification to the connected ACP client.
    pub fn send_update(
        &self,
        session_id: impl Into<SessionId>,
        update: SessionUpdate,
    ) -> acp::Result<()> {
        let sid = session_id.into();
        match &self.transport {
            SessionTransport::V1(cx) => cx.send_notification(SessionNotification::new(sid, update)),
            SessionTransport::V2(bridge) => bridge.send_v1_update(sid.0.as_ref(), update),
        }
    }

    /// Stream an assistant text chunk (`agent_message_chunk`).
    pub fn send_text_chunk(
        &self,
        session_id: impl Into<SessionId>,
        text: impl Into<String>,
    ) -> acp::Result<()> {
        self.send_update(
            session_id,
            SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new(text),
            ))),
        )
    }

    /// Stream an internal reasoning/thinking chunk (`agent_thought_chunk`).
    pub fn send_thought_chunk(
        &self,
        session_id: impl Into<SessionId>,
        text: impl Into<String>,
    ) -> acp::Result<()> {
        self.send_update(
            session_id,
            SessionUpdate::AgentThoughtChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new(text),
            ))),
        )
    }

    /// Notify the client that a new tool call has started.
    pub fn send_tool_call(
        &self,
        session_id: impl Into<SessionId>,
        tool_call: ToolCall,
    ) -> acp::Result<()> {
        self.send_update(session_id, SessionUpdate::ToolCall(tool_call))
    }

    /// Notify the client of tool call progress or completion.
    pub fn send_tool_call_update(
        &self,
        session_id: impl Into<SessionId>,
        update: ToolCallUpdate,
    ) -> acp::Result<()> {
        self.send_update(session_id, SessionUpdate::ToolCallUpdate(update))
    }

    /// Notify the client of an updated agent plan.
    pub fn send_plan(&self, session_id: impl Into<SessionId>, plan: Plan) -> acp::Result<()> {
        self.send_update(session_id, SessionUpdate::Plan(plan))
    }

    /// Notify the client of updated `SessionConfigOption` values (`config_option_update`).
    pub fn send_config_options(
        &self,
        session_id: impl Into<SessionId>,
        options: Vec<SessionConfigOption>,
    ) -> acp::Result<()> {
        self.send_update(
            session_id,
            SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(options)),
        )
    }

    /// Announce or update a child subagent session (`subagent_update`).
    pub fn send_subagent_update(
        &self,
        parent_session_id: impl Into<SessionId>,
        update: crate::schema_v2::SubagentUpdate,
    ) -> acp::Result<()> {
        let sid = parent_session_id.into();
        match &self.transport {
            SessionTransport::V1(cx) => {
                let v1_sub: crate::schema::SubagentUpdate = convert_via_json(&update)?;
                cx.send_notification(SessionNotification::new(
                    sid,
                    SessionUpdate::SubagentUpdate(v1_sub),
                ))
            }
            SessionTransport::V2(bridge) => {
                bridge.send_v2_subagent_update(sid.0.as_ref(), update)
            }
        }
    }

    /// Request interactive permission from the ACP client and await its decision.
    pub async fn request_permission(
        &self,
        request: RequestPermissionRequest,
    ) -> acp::Result<RequestPermissionResponse> {
        match &self.transport {
            SessionTransport::V1(cx) => cx.send_request(request).block_task().await,
            SessionTransport::V2(bridge) => bridge.request_permission_v1(request).await,
        }
    }

    /// Register an independent ACP v2 background work item (no-op on ACP v1 connections).
    pub fn register_background_work(
        &self,
        session_id: impl Into<SessionId>,
        item: crate::schema_v2::BackgroundWork,
    ) -> acp::Result<()> {
        let sid = session_id.into();
        match &self.transport {
            SessionTransport::V1(_) => Ok(()),
            SessionTransport::V2(bridge) => bridge.register_background_work(sid.0.as_ref(), item),
        }
    }

    /// Replace or clear a custom `BackgroundWork::Other` entry matching `kind` (e.g. `"_codex/persistent_goal"`).
    pub fn upsert_other_background_work(
        &self,
        session_id: impl Into<SessionId>,
        kind: &str,
        item: Option<crate::schema_v2::BackgroundWork>,
    ) -> acp::Result<()> {
        let sid = session_id.into();
        match &self.transport {
            SessionTransport::V1(_) => Ok(()),
            SessionTransport::V2(bridge) => {
                bridge.upsert_other_background_work(sid.0.as_ref(), kind, item)
            }
        }
    }

    /// Mark an independent ACP v2 background work item as completed (no-op on ACP v1 connections).
    pub fn complete_background_work(
        &self,
        session_id: impl Into<SessionId>,
        item: &crate::schema_v2::BackgroundWork,
    ) -> acp::Result<()> {
        let sid = session_id.into();
        match &self.transport {
            SessionTransport::V1(_) => Ok(()),
            SessionTransport::V2(bridge) => bridge.complete_background_work(sid.0.as_ref(), item),
        }
    }

    /// Transition an ACP v2 session's foreground state to `Running` (e.g. autonomous wakeup).
    pub fn notify_foreground_running(&self, session_id: impl Into<SessionId>) -> acp::Result<()> {
        let sid = session_id.into();
        match &self.transport {
            SessionTransport::V1(_) => Ok(()),
            SessionTransport::V2(bridge) => bridge.notify_foreground_running(sid.0.as_ref()),
        }
    }

    /// Transition an ACP v2 session's foreground state to `Idle` while preserving active background work.
    pub fn notify_foreground_idle(
        &self,
        session_id: impl Into<SessionId>,
        stop_reason: Option<crate::schema_v2::StopReason>,
    ) -> acp::Result<()> {
        let sid = session_id.into();
        match &self.transport {
            SessionTransport::V1(_) => Ok(()),
            SessionTransport::V2(bridge) => {
                bridge.notify_foreground_idle(sid.0.as_ref(), stop_reason)
            }
        }
    }
}

/// High-level trait for implementing pure-Rust translated ACP agents (`acp-codex`, `acp-claude`).
///
/// Wrap any `AgentBackend` in [`BackendAgent`] to get a `ConnectTo<Client>` component that
/// works both over `Stdio` (as an ACP Server) and in-process (for the Rust Client SDK).
#[async_trait]
pub trait AgentBackend: Send + Sync + 'static {
    /// Human/programmatic identifier of this agent implementation.
    fn info(&self) -> Implementation;

    /// Capabilities advertised during `initialize`.
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities::new()
    }

    /// Optional `_meta` capabilities advertised during `initialize` (e.g. `_codex/goal/*` or `_anthropic/workflow/*`).
    fn capabilities_meta(&self) -> Option<Meta> {
        None
    }

    /// Handle ACP `initialize`.
    async fn initialize(&self, req: InitializeRequest) -> acp::Result<InitializeResponse> {
        let mut caps = self.capabilities();
        if let Some(meta) = self.capabilities_meta() {
            caps = caps.meta(meta);
        }
        Ok(InitializeResponse::new(req.protocol_version)
            .agent_info(self.info())
            .agent_capabilities(caps))
    }

    /// Handle ACP `session/new`.
    async fn new_session(
        &self,
        req: NewSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<NewSessionResponse>;

    /// Handle ACP `session/load` (override if the backend supports loading persisted sessions).
    async fn load_session(
        &self,
        _req: LoadSessionRequest,
        _cx: SessionContext,
    ) -> acp::Result<LoadSessionResponse> {
        Err(acp::Error::method_not_found().data("session/load not supported by this backend"))
    }

    /// Handle ACP `session/prompt`.
    ///
    /// Executed on a spawned task so concurrent `session/cancel` notifications and
    /// `session/request_permission` round-trips never deadlock the JSON-RPC event loop.
    async fn prompt(
        &self,
        req: PromptRequest,
        cx: SessionContext,
    ) -> acp::Result<PromptResponse>;

    /// Handle ACP `session/cancel` notification.
    async fn cancel(&self, _notif: CancelNotification) -> acp::Result<()> {
        Ok(())
    }

    /// Handle ACP `session/set_mode`.
    async fn set_session_mode(
        &self,
        _req: SetSessionModeRequest,
    ) -> acp::Result<SetSessionModeResponse> {
        Err(acp::Error::method_not_found().data("session/set_mode not supported by this backend"))
    }

    /// Handle ACP `session/set_config_option` (`thought_level`, Claude `ultracode`, etc.).
    async fn set_config_option(
        &self,
        _req: SetSessionConfigOptionRequest,
        _cx: SessionContext,
    ) -> acp::Result<SetSessionConfigOptionResponse> {
        Err(acp::Error::method_not_found()
            .data("session/set_config_option not supported by this backend"))
    }

    /// Handle spec-compliant `_`-prefixed extension requests (`ExtRequest`), such as
    /// `_codex/goal/set` or `_anthropic/workflow/stop_task`.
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

/// Bridges an [`AgentBackend`] into an official `agent-client-protocol` v1 [`ConnectTo<Client>`].
pub struct BackendAgent<B: AgentBackend> {
    backend: Arc<B>,
}

impl<B: AgentBackend> Clone for BackendAgent<B> {
    fn clone(&self) -> Self {
        Self {
            backend: Arc::clone(&self.backend),
        }
    }
}

impl<B: AgentBackend> BackendAgent<B> {
    #[must_use]
    pub fn new(backend: B) -> Self {
        Self {
            backend: Arc::new(backend),
        }
    }

    #[must_use]
    pub fn from_arc(backend: Arc<B>) -> Self {
        Self { backend }
    }

    #[must_use]
    pub fn backend(&self) -> &Arc<B> {
        &self.backend
    }
}

impl<B: AgentBackend> ConnectTo<Client> for BackendAgent<B> {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        let name = self.backend.info().name;
        let b_init = Arc::clone(&self.backend);
        let b_new = Arc::clone(&self.backend);
        let b_load = Arc::clone(&self.backend);
        let b_prompt = Arc::clone(&self.backend);
        let b_mode = Arc::clone(&self.backend);
        let b_config = Arc::clone(&self.backend);
        let b_ext = Arc::clone(&self.backend);
        let b_cancel = Arc::clone(&self.backend);

        Agent
            .v1()
            .name(name)
            .on_receive_request(
                async move |req: InitializeRequest, responder, _cx| {
                    debug!("ACP initialize request");
                    let res = b_init.initialize(req).await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: NewSessionRequest, responder, cx| {
                    debug!(cwd = %req.cwd.display(), "ACP session/new request");
                    let session_cx = SessionContext::new(cx);
                    let res = b_new.new_session(req, session_cx).await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: LoadSessionRequest, responder, cx| {
                    debug!(session_id = %req.session_id, "ACP session/load request");
                    let session_cx = SessionContext::new(cx);
                    let res = b_load.load_session(req, session_cx).await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: PromptRequest, responder, cx| {
                    let backend = Arc::clone(&b_prompt);
                    let session_cx = SessionContext::new(cx.clone());
                    cx.spawn(async move {
                        debug!(session_id = %req.session_id, "ACP session/prompt request");
                        let res = backend.prompt(req, session_cx).await;
                        if let Err(err) = responder.respond_with_result(res) {
                            warn!(%err, "failed sending prompt response");
                        }
                        Ok(())
                    })
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: SetSessionModeRequest, responder, _cx| {
                    let res = b_mode.set_session_mode(req).await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: SetSessionConfigOptionRequest, responder, cx| {
                    let session_cx = SessionContext::new(cx);
                    let res = b_config.set_config_option(req, session_cx).await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: UntypedMessage, responder, cx| {
                    if !req.method.starts_with('_') {
                        return responder.respond_with_error(
                            acp::Error::method_not_found()
                                .data(format!("method `{}` not found", req.method)),
                        );
                    }
                    let session_cx = SessionContext::new(cx);
                    let res = b_ext.ext_request(&req.method, req.params, session_cx).await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_notification(
                async move |notif: CancelNotification, cx| {
                    let backend = Arc::clone(&b_cancel);
                    cx.spawn(async move {
                        debug!(session_id = %notif.session_id, "ACP session/cancel notification");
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
