//! High-level Rust ACP v2 Client SDK with live foreground state and
//! independent background-work tracking. This is the single client abstraction
//! used by both the CLI and in-process hosts; protocol-version adaptation for
//! v1-only upstream harnesses is handled inside the harness adapters.

use std::path::PathBuf;
use std::sync::Arc;

use acp_core::acp::{self, Agent, Client, ConnectTo, UntypedMessage, schema::ProtocolVersion};
use acp_core::acp_v2::{ConnectionTo, InitializeOutcome, Responder};
use acp_core::schema as v2;
use acp_core::{
    BackgroundWorkTracker, PermissionDecision, PermissionPolicy, SessionWorkSnapshot,
    interpret_permission_response,
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};

/// Answers session-scoped ACP forms. The response future is dropped when
/// the agent withdraws its question, so handlers should dismiss any pending UI.
#[async_trait::async_trait]
pub trait ElicitationHandler: Send + Sync {
    async fn respond(&self, req: &v2::CreateElicitationRequest) -> v2::CreateElicitationResponse;
}

/// Options configuring a [`UniverseClient`] connection.
#[derive(Clone)]
pub struct ClientOptions {
    pub client_name: String,
    pub client_version: String,
    pub client_capabilities: v2::ClientCapabilities,
    pub elicitation_handler: Option<Arc<dyn ElicitationHandler>>,
    pub permission_policy: Arc<dyn PermissionPolicy>,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            client_name: "acp-universe-client".to_owned(),
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            client_capabilities: v2::ClientCapabilities::default(),
            elicitation_handler: None,
            permission_policy: Arc::new(acp_core::AutoApprovePolicy),
        }
    }
}

impl ClientOptions {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Enable elicitation.form for this connection.
    #[must_use]
    pub fn with_elicitation_handler(mut self, handler: Arc<dyn ElicitationHandler>) -> Self {
        self.elicitation_handler = Some(handler);
        self
    }

    #[must_use]
    pub fn with_permission_policy(mut self, policy: Arc<dyn PermissionPolicy>) -> Self {
        self.permission_policy = policy;
        self
    }

    #[must_use]
    pub fn with_client_info(mut self, name: impl Into<String>, version: impl Into<String>) -> Self {
        self.client_name = name.into();
        self.client_version = version.into();
        self
    }

    #[must_use]
    pub fn with_client_capabilities(mut self, caps: v2::ClientCapabilities) -> Self {
        self.client_capabilities = caps;
        self
    }
}

/// Streaming events emitted by an active [`UniverseClient`] connection.
#[derive(Debug, Clone)]
pub enum ClientEvent {
    SessionUpdate {
        session_id: v2::SessionId,
        update: Box<v2::SessionUpdate>,
    },
    StateChanged {
        session_id: v2::SessionId,
        snapshot: SessionWorkSnapshot,
    },
    PermissionHandled {
        session_id: v2::SessionId,
        decision: PermissionDecision,
    },
}

enum ClientCommand {
    Login {
        req: v2::LoginAuthRequest,
        reply: oneshot::Sender<acp::Result<v2::LoginAuthResponse>>,
    },
    Logout {
        req: v2::LogoutAuthRequest,
        reply: oneshot::Sender<acp::Result<v2::LogoutAuthResponse>>,
    },
    NewSession {
        req: v2::NewSessionRequest,
        reply: oneshot::Sender<acp::Result<v2::NewSessionResponse>>,
    },
    ListSessions {
        req: v2::ListSessionsRequest,
        reply: oneshot::Sender<acp::Result<Vec<v2::SessionInfo>>>,
    },
    ResumeSession {
        req: v2::ResumeSessionRequest,
        reply: oneshot::Sender<acp::Result<v2::ResumeSessionResponse>>,
    },
    CloseSession {
        req: v2::CloseSessionRequest,
        reply: oneshot::Sender<acp::Result<v2::CloseSessionResponse>>,
    },
    SendPrompt {
        req: v2::PromptRequest,
        reply: oneshot::Sender<acp::Result<v2::PromptResponse>>,
    },
    Cancel {
        notif: v2::CancelSessionNotification,
        reply: oneshot::Sender<acp::Result<()>>,
    },
    SetConfigOption {
        req: v2::SetSessionConfigOptionRequest,
        reply: oneshot::Sender<acp::Result<v2::SetSessionConfigOptionResponse>>,
    },
    ExtRequest {
        msg: UntypedMessage,
        reply: oneshot::Sender<acp::Result<serde_json::Value>>,
    },
    Shutdown,
}

/// High-level async ACP v2 client handle with built-in [`BackgroundWorkTracker`].
pub struct UniverseClient {
    init: v2::InitializeResponse,
    tracker: BackgroundWorkTracker,
    cmd_tx: mpsc::UnboundedSender<ClientCommand>,
    driver_handle: tokio::task::JoinHandle<acp::Result<()>>,
}

impl UniverseClient {
    /// Connect to any ACP v2-capable component (`BackendAgent`, `CodexAgent`,
    /// `ClaudeAgent`, or a v2-native agent), perform `initialize`, and return
    /// `(client, event_stream)`.
    pub async fn connect<A>(
        agent: A,
        options: ClientOptions,
    ) -> acp::Result<(Self, mpsc::UnboundedReceiver<ClientEvent>)>
    where
        A: ConnectTo<Client> + Send + 'static,
    {
        let (event_tx, event_rx) = mpsc::unbounded_channel::<ClientEvent>();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<ClientCommand>();
        let (init_tx, init_rx) = oneshot::channel::<acp::Result<v2::InitializeResponse>>();

        let tracker = BackgroundWorkTracker::new();
        let notif_tracker = tracker.clone();
        let client_name = options.client_name.clone();
        let client_version = options.client_version.clone();
        let handler = options.elicitation_handler;
        let mut client_caps = options.client_capabilities;
        // Only advertise modes this driver can actually answer.
        client_caps.elicitation = handler.as_ref().map(|_| {
            v2::ElicitationCapabilities::new().form(v2::ElicitationFormCapabilities::new())
        });
        let policy = Arc::clone(&options.permission_policy);
        let notif_tx = event_tx.clone();
        let perm_tx = event_tx;

        let init_tx = Arc::new(std::sync::Mutex::new(Some(init_tx)));
        let init_tx_inner = Arc::clone(&init_tx);

        let driver_handle = tokio::spawn(async move {
            // connect_with may drop an opaque transport as soon as its foreground
            // returns. Drive both endpoints to completion so close joins the agent.
            let (client_end, agent_end) = acp::Channel::duplex();
            let client = Client
                .v2()
                .name(client_name.clone())
                .on_receive_notification(
                    async move |notif: v2::UpdateSessionNotification, _cx: ConnectionTo<Agent>| {
                        if let v2::SessionUpdate::StateUpdate(ref state) = notif.update {
                            notif_tracker.apply_state_update(notif.session_id.0.as_ref(), state);
                            if let Some(snapshot) =
                                notif_tracker.snapshot(notif.session_id.0.as_ref())
                            {
                                let _ = notif_tx.send(ClientEvent::StateChanged {
                                    session_id: notif.session_id.clone(),
                                    snapshot,
                                });
                            }
                        }
                        let _ = notif_tx.send(ClientEvent::SessionUpdate {
                            session_id: notif.session_id,
                            update: Box::new(notif.update),
                        });
                        Ok(())
                    },
                    acp::on_receive_notification!(),
                )
                .on_receive_request(
                    async move |req: v2::RequestPermissionRequest,
                                responder: Responder<v2::RequestPermissionResponse>,
                                cx: ConnectionTo<Agent>| {
                        let policy = Arc::clone(&policy);
                        let perm_tx = perm_tx.clone();
                        cx.spawn(async move {
                            let resp = policy.decide(&req).await;
                            let decision = interpret_permission_response(&resp, &req.options);
                            let _ = perm_tx.send(ClientEvent::PermissionHandled {
                                session_id: req.session_id.clone(),
                                decision,
                            });
                            let _ = responder.respond(resp);
                            Ok(())
                        })
                    },
                    acp::on_receive_request!(),
                )
                .on_receive_request(
                    async move |req: v2::CreateElicitationRequest,
                                responder: Responder<v2::CreateElicitationResponse>,
                                cx: ConnectionTo<Agent>| {
                        let Some(handler) = handler.clone() else {
                            return responder.respond_with_error(acp::Error::method_not_found());
                        };
                        if !matches!(req.mode, v2::ElicitationMode::Form(_)) ||
                            !matches!(req.scope(), v2::ElicitationScope::Session(_)) {
                            return responder.respond_with_error(acp::Error::invalid_params());
                        }
                        cx.spawn(async move {
                            let cancellation = responder.cancellation();
                            tokio::select! {
                                biased;
                                _ = cancellation.cancelled() => responder.respond_with_error(acp::Error::request_cancelled()),
                                resp = handler.respond(&req) => responder.respond(resp),
                            }
                        })
                    },
                    acp::on_receive_request!(),
                )
                .connect_with(client_end, |cx: ConnectionTo<Agent>| async move {
                    let init_req = v2::InitializeRequest::new(
                        ProtocolVersion::V2,
                        v2::Implementation::new(client_name, client_version),
                    )
                    .capabilities(client_caps);
                    let init_outcome = match cx.send_initialize(init_req).block_task().await {
                        Ok(outcome) => outcome,
                        Err(err) => {
                            if let Ok(mut guard) = init_tx_inner.lock()
                                && let Some(tx) = guard.take()
                            {
                                let _ = tx.send(Err(err.clone()));
                            }
                            return Err(err);
                        }
                    };

                    match init_outcome {
                        InitializeOutcome::Initialized(resp) => {
                            debug!(agent_info = ?resp.info, "ACP v2 initialize completed");
                            if let Ok(mut guard) = init_tx_inner.lock()
                                && let Some(tx) = guard.take()
                            {
                                let _ = tx.send(Ok(*resp));
                            }
                        }
                        InitializeOutcome::LowerVersion(lower) => {
                            let err = acp::Error::invalid_params().data(format!(
                                "agent negotiated lower ACP protocol version (requested {:?}, got {:?}); this build only serves ACP v2",
                                lower.requested, lower.response
                            ));
                            if let Ok(mut guard) = init_tx_inner.lock()
                                && let Some(tx) = guard.take()
                            {
                                let _ = tx.send(Err(err.clone()));
                            }
                            return Err(err);
                        }
                        _ => {
                            let err = acp::Error::internal_error()
                                .data("unexpected ACP v2 initialize outcome");
                            if let Ok(mut guard) = init_tx_inner.lock()
                                && let Some(tx) = guard.take()
                            {
                                let _ = tx.send(Err(err.clone()));
                            }
                            return Err(err);
                        }
                    }

                    loop {
                        let cmd = tokio::select! {
                            cmd = cmd_rx.recv() => match cmd {
                                Some(cmd) => cmd,
                                None => break,
                            },
                            _ = cx.incoming_closed() => break,
                        };
                        match cmd {
                            ClientCommand::Login { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::Logout { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::NewSession { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::ListSessions { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone
                                        .send_request(req)
                                        .block_task()
                                        .await
                                        .map(|r| r.sessions);
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::ResumeSession { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::CloseSession { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::SendPrompt { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::Cancel { notif, reply } => {
                                let res = cx.send_notification(notif);
                                let _ = reply.send(res);
                            }
                            ClientCommand::SetConfigOption { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::ExtRequest { msg, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(msg).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::Shutdown => break,
                        }
                    }

                    Ok(())
                });
            let (client_result, agent_result) = tokio::join!(client, agent.connect_to(agent_end));
            let run_result = agent_result.and(client_result);

            if let Err(err) = &run_result {
                warn!(%err, "ACP v2 client connection ended with error");
                if let Ok(mut guard) = init_tx.lock()
                    && let Some(tx) = guard.take()
                {
                    let _ = tx.send(Err(err.clone()));
                }
            }
            run_result
        });

        let init = match init_rx.await {
            Ok(Ok(init)) => init,
            failed => {
                drop(cmd_tx);
                let result = driver_handle.await;
                if let Ok(Err(error)) = result {
                    return Err(error);
                }
                return Err(failed.ok().and_then(Result::err).unwrap_or_else(|| {
                    acp::Error::internal_error().data("ACP v2 client failed during initialize")
                }));
            }
        };

        Ok((
            Self {
                init,
                tracker,
                cmd_tx,
                driver_handle,
            },
            event_rx,
        ))
    }

    #[must_use]
    pub fn initialize_response(&self) -> &v2::InitializeResponse {
        &self.init
    }

    #[must_use]
    pub fn tracker(&self) -> &BackgroundWorkTracker {
        &self.tracker
    }

    #[must_use]
    pub fn session_snapshot(&self, session_id: &str) -> Option<SessionWorkSnapshot> {
        self.tracker.snapshot(session_id)
    }

    /// Authenticate with an agent-driven method from the initialize response.
    pub async fn login(
        &self,
        method_id: impl Into<v2::AuthMethodId>,
    ) -> acp::Result<v2::LoginAuthResponse> {
        let (tx, rx) = oneshot::channel();
        let req = v2::LoginAuthRequest::new(method_id);
        self.cmd_tx
            .send(ClientCommand::Login { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("login dropped"))?
    }

    /// Sign out of an agent that advertises ACP authentication.
    pub async fn logout(&self) -> acp::Result<v2::LogoutAuthResponse> {
        let (tx, rx) = oneshot::channel();
        let req = v2::LogoutAuthRequest::new();
        self.cmd_tx
            .send(ClientCommand::Logout { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("logout dropped"))?
    }

    pub async fn new_session(
        &self,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<v2::McpServer>,
    ) -> acp::Result<v2::SessionId> {
        Ok(self
            .new_session_with_response(cwd, mcp_servers)
            .await?
            .session_id)
    }

    /// Create a session and keep the initial config options and metadata.
    pub async fn new_session_with_response(
        &self,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<v2::McpServer>,
    ) -> acp::Result<v2::NewSessionResponse> {
        let (tx, rx) = oneshot::channel();
        let req =
            v2::NewSessionRequest::new(v2::AbsolutePath::new(cwd.into())).mcp_servers(mcp_servers);
        self.cmd_tx
            .send(ClientCommand::NewSession { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("new_session dropped"))?
    }

    pub async fn list_sessions(&self, cwd: Option<PathBuf>) -> acp::Result<Vec<v2::SessionInfo>> {
        let (tx, rx) = oneshot::channel();
        let mut req = v2::ListSessionsRequest::new();
        if let Some(dir) = cwd {
            req = req.cwd(v2::AbsolutePath::new(dir));
        }
        self.cmd_tx
            .send(ClientCommand::ListSessions { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("list_sessions dropped"))?
    }

    pub async fn resume_session(
        &self,
        session_id: impl Into<v2::SessionId>,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<v2::McpServer>,
    ) -> acp::Result<v2::ResumeSessionResponse> {
        let req = v2::ResumeSessionRequest::new(session_id, v2::AbsolutePath::new(cwd.into()))
            .mcp_servers(mcp_servers);
        self.resume_session_with_request(req).await
    }

    /// Resume with optional history replay via `replay_from`.
    pub async fn resume_session_with_request(
        &self,
        req: v2::ResumeSessionRequest,
    ) -> acp::Result<v2::ResumeSessionResponse> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::ResumeSession { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("resume_session dropped"))?
    }

    pub async fn close_session(
        &self,
        session_id: impl Into<v2::SessionId>,
    ) -> acp::Result<v2::CloseSessionResponse> {
        let (tx, rx) = oneshot::channel();
        let session_id = session_id.into();
        let req = v2::CloseSessionRequest::new(session_id.clone());
        self.cmd_tx
            .send(ClientCommand::CloseSession { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        let resp = rx
            .await
            .map_err(|_| acp::Error::internal_error().data("close_session dropped"))??;
        self.tracker.remove_session(&session_id.0);
        Ok(resp)
    }

    /// Submit a text prompt (ACP v2 non-blocking acceptance: returns `PromptResponse`
    /// carrying the inserted user `message_id` while updates arrive asynchronously).
    pub async fn send_prompt_text(
        &self,
        session_id: impl Into<v2::SessionId>,
        text: impl Into<String>,
    ) -> acp::Result<v2::PromptResponse> {
        self.send_prompt(v2::PromptRequest::new(
            session_id,
            vec![v2::ContentBlock::Text(v2::TextContent::new(text))],
        ))
        .await
    }

    /// Submit a structured prompt, including an optional idempotency key.
    pub async fn send_prompt(&self, req: v2::PromptRequest) -> acp::Result<v2::PromptResponse> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::SendPrompt { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("send_prompt dropped"))?
    }

    pub async fn cancel_session(&self, session_id: impl Into<v2::SessionId>) -> acp::Result<()> {
        let (tx, rx) = oneshot::channel();
        let notif = v2::CancelSessionNotification::new(session_id);
        self.cmd_tx
            .send(ClientCommand::Cancel { notif, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("cancel dropped"))?
    }

    /// Update a session configuration option (`session/set_config_option`).
    pub async fn set_config_option(
        &self,
        session_id: impl Into<v2::SessionId>,
        config_id: impl Into<v2::SessionConfigId>,
        value: impl Into<v2::SessionConfigOptionValue>,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        let (tx, rx) = oneshot::channel();
        let req = v2::SetSessionConfigOptionRequest::new(session_id, config_id, value);
        self.cmd_tx
            .send(ClientCommand::SetConfigOption { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("set_config_option dropped"))?
    }

    /// Convenience: set standard `thought_level`.
    pub async fn set_thought_level(
        &self,
        session_id: impl Into<v2::SessionId>,
        level: &str,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        self.set_config_option(session_id, "thought_level", level)
            .await
    }

    /// Convenience: toggle Claude-only `ultracode` (Dynamic Workflows).
    pub async fn set_claude_ultracode(
        &self,
        session_id: impl Into<v2::SessionId>,
        enabled: bool,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        self.set_config_option(session_id, "ultracode", enabled)
            .await
    }

    /// Send a spec-compliant `_`-prefixed extension request.
    pub async fn ext_request(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> acp::Result<serde_json::Value> {
        if !method.starts_with('_') {
            return Err(acp::Error::invalid_params()
                .data("ACP extension request methods MUST start with `_`"));
        }
        let msg = UntypedMessage::new(method, params)?;
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::ExtRequest { msg, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("ext_request dropped"))?
    }

    /// Convenience: set a Codex Persistent Goal via `_codex/goal/set`.
    pub async fn set_codex_goal(
        &self,
        session_id: &v2::SessionId,
        objective: &str,
        token_budget: Option<i64>,
    ) -> acp::Result<serde_json::Value> {
        let mut params = serde_json::json!({
            "sessionId": session_id.0.as_ref(),
            "objective": objective,
            "status": "active",
        });
        if let Some(budget) = token_budget {
            params["tokenBudget"] = serde_json::json!(budget);
        }
        self.ext_request("_codex/goal/set", params).await
    }

    pub async fn get_codex_goal(
        &self,
        session_id: &v2::SessionId,
    ) -> acp::Result<serde_json::Value> {
        self.ext_request(
            "_codex/goal/get",
            serde_json::json!({ "sessionId": session_id.0.as_ref() }),
        )
        .await
    }

    pub async fn clear_codex_goal(
        &self,
        session_id: &v2::SessionId,
    ) -> acp::Result<serde_json::Value> {
        self.ext_request(
            "_codex/goal/clear",
            serde_json::json!({ "sessionId": session_id.0.as_ref() }),
        )
        .await
    }

    /// Convenience: stop one Claude Dynamic Workflow task.
    pub async fn stop_claude_workflow_task(
        &self,
        session_id: &v2::SessionId,
        task_id: &str,
    ) -> acp::Result<serde_json::Value> {
        self.ext_request(
            "_anthropic/workflow/stop_task",
            serde_json::json!({
                "sessionId": session_id.0.as_ref(),
                "taskId": task_id,
            }),
        )
        .await
    }

    pub async fn close(self) -> acp::Result<()> {
        let _ = self.cmd_tx.send(ClientCommand::Shutdown);
        match self.driver_handle.await {
            Ok(res) => res,
            Err(join_err) => Err(acp::Error::internal_error().data(join_err.to_string())),
        }
    }
}

/// Aggregated result from [`one_shot_prompt`].
#[derive(Debug, Clone)]
pub struct OneShotResult {
    pub init: v2::InitializeResponse,
    pub session_id: v2::SessionId,
    pub user_message_id: v2::MessageId,
    pub text: String,
    pub thoughts: String,
    pub stop_reason: Option<v2::StopReason>,
    pub background_work: Vec<v2::BackgroundWork>,
    /// Every tool-call upsert observed during the turn, in order.
    pub tool_calls: Vec<v2::ToolCallUpdate>,
}

/// Convenience helper: connect, initialize, create session, submit prompt,
/// wait for `Running -> Idle`, and return streamed content + remaining background work.
pub async fn one_shot_prompt<A>(
    agent: A,
    cwd: impl Into<PathBuf>,
    prompt: impl Into<String>,
    options: ClientOptions,
) -> acp::Result<OneShotResult>
where
    A: ConnectTo<Client> + Send + 'static,
{
    let (client, mut events) = UniverseClient::connect(agent, options).await?;
    let init = client.initialize_response().clone();
    let session_id = client.new_session(cwd, Vec::new()).await?;
    let accepted = client.send_prompt_text(session_id.clone(), prompt).await?;

    let mut observed_active = false;
    let mut text = String::new();
    let mut thoughts = String::new();
    let mut stop_reason = None;
    let mut background_work = Vec::new();
    let mut tool_calls = Vec::new();
    let mut completed = false;

    while let Some(ev) = events.recv().await {
        if let ClientEvent::SessionUpdate {
            session_id: sid,
            update,
        } = ev
        {
            if sid != session_id {
                continue;
            }
            match *update {
                v2::SessionUpdate::StateUpdate(v2::StateUpdate::Idle(idle)) => {
                    if observed_active {
                        completed = true;
                        stop_reason = idle.stop_reason;
                        background_work = idle.background.unwrap_or_default();
                        break;
                    }
                }
                v2::SessionUpdate::StateUpdate(_) => {
                    observed_active = true;
                }
                v2::SessionUpdate::AgentMessageChunk(chunk) if observed_active => {
                    if let v2::ContentBlock::Text(t) = chunk.content {
                        text.push_str(&t.text);
                    }
                }
                v2::SessionUpdate::AgentThoughtChunk(chunk) if observed_active => {
                    if let v2::ContentBlock::Text(t) = chunk.content {
                        thoughts.push_str(&t.text);
                    }
                }
                v2::SessionUpdate::ToolCallUpdate(tc) if observed_active => tool_calls.push(tc),
                _ => {}
            }
        }
    }

    if !completed {
        return Err(acp::Error::internal_error().data("connection lost before terminal idle"));
    }
    let _ = client.close_session(session_id.clone()).await;
    let _ = client.close().await;

    Ok(OneShotResult {
        init,
        session_id,
        user_message_id: accepted.message_id,
        text,
        thoughts,
        stop_reason,
        background_work,
        tool_calls,
    })
}
