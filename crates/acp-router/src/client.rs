//! High-level Rust ACP Client SDK for driving any `ConnectTo<Client>` agent
//! (in-process translated adapters, native ACP bridges, or external ACP processes).

use std::path::PathBuf;
use std::sync::Arc;

use acp_core::acp::{self, Agent, Client, ConnectTo, UntypedMessage, schema::ProtocolVersion};
use acp_core::schema::{
    CancelNotification, ClientCapabilities, ContentBlock, Implementation, InitializeRequest,
    InitializeResponse, LoadSessionRequest, LoadSessionResponse, NewSessionRequest, PromptRequest,
    PromptResponse, RequestPermissionRequest, SessionConfigId, SessionConfigOptionValue, SessionId,
    SessionModeId, SessionNotification, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, SetSessionModeRequest, SetSessionModeResponse, StopReason,
    TextContent, ToolCall,
};
use acp_core::{
    AutoApprovePolicy, PermissionDecision, PermissionPolicy, interpret_permission_response,
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};

/// Options configuring a [`UniverseClient`] connection.
#[derive(Clone)]
pub struct ClientOptions {
    pub client_name: String,
    pub client_version: String,
    pub client_capabilities: ClientCapabilities,
    pub permission_policy: Arc<dyn PermissionPolicy>,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            client_name: "acp-universe-client".to_owned(),
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            client_capabilities: ClientCapabilities::new(),
            permission_policy: Arc::new(AutoApprovePolicy),
        }
    }
}

impl ClientOptions {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_permission_policy(mut self, policy: Arc<dyn PermissionPolicy>) -> Self {
        self.permission_policy = policy;
        self
    }

    #[must_use]
    pub fn with_client_info(
        mut self,
        name: impl Into<String>,
        version: impl Into<String>,
    ) -> Self {
        self.client_name = name.into();
        self.client_version = version.into();
        self
    }
}

/// Streaming events emitted by an active [`UniverseClient`] connection.
#[derive(Debug, Clone)]
pub enum ClientEvent {
    SessionUpdate {
        session_id: SessionId,
        update: Box<SessionUpdate>,
    },
    PermissionHandled {
        session_id: SessionId,
        title: Option<String>,
        tool_name: Option<String>,
        decision: PermissionDecision,
    },
}

enum ClientCommand {
    NewSession {
        req: NewSessionRequest,
        reply: oneshot::Sender<acp::Result<SessionId>>,
    },
    LoadSession {
        req: LoadSessionRequest,
        reply: oneshot::Sender<acp::Result<LoadSessionResponse>>,
    },
    Prompt {
        req: PromptRequest,
        reply: oneshot::Sender<acp::Result<PromptResponse>>,
    },
    Cancel {
        notif: CancelNotification,
        reply: oneshot::Sender<acp::Result<()>>,
    },
    SetMode {
        req: SetSessionModeRequest,
        reply: oneshot::Sender<acp::Result<SetSessionModeResponse>>,
    },
    SetConfigOption {
        req: SetSessionConfigOptionRequest,
        reply: oneshot::Sender<acp::Result<SetSessionConfigOptionResponse>>,
    },
    ExtRequest {
        msg: UntypedMessage,
        reply: oneshot::Sender<acp::Result<serde_json::Value>>,
    },
    Shutdown,
}

/// High-level async ACP v1 client handle that works identically across all four harnesses.
pub struct UniverseClient {
    init: InitializeResponse,
    cmd_tx: mpsc::UnboundedSender<ClientCommand>,
    driver_handle: tokio::task::JoinHandle<acp::Result<()>>,
}

impl UniverseClient {
    /// Connect to any ACP component (`UniverseAgent`, `CodexAgent`, `ClaudeAgent`,
    /// `AntigravityBridge`, `GrokBridge`, or `AcpAgent`), perform `initialize`, and
    /// return `(client, event_stream)`.
    pub async fn connect<A>(
        agent: A,
        options: ClientOptions,
    ) -> acp::Result<(Self, mpsc::UnboundedReceiver<ClientEvent>)>
    where
        A: ConnectTo<Client> + Send + 'static,
    {
        let (event_tx, event_rx) = mpsc::unbounded_channel::<ClientEvent>();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<ClientCommand>();
        let (init_tx, init_rx) = oneshot::channel::<acp::Result<InitializeResponse>>();

        let client_name = options.client_name.clone();
        let client_version = options.client_version.clone();
        let client_caps = options.client_capabilities.clone();
        let policy = Arc::clone(&options.permission_policy);
        let notif_tx = event_tx.clone();
        let perm_tx = event_tx;

        let init_tx = Arc::new(std::sync::Mutex::new(Some(init_tx)));
        let init_tx_inner = Arc::clone(&init_tx);

        let driver_handle = tokio::spawn(async move {
            let run_result = Client
                .v1()
                .name(client_name.clone())
                .on_receive_notification(
                    async move |notif: SessionNotification, _cx| {
                        let _ = notif_tx.send(ClientEvent::SessionUpdate {
                            session_id: notif.session_id,
                            update: Box::new(notif.update),
                        });
                        Ok(())
                    },
                    acp::on_receive_notification!(),
                )
                .on_receive_request(
                    async move |req: RequestPermissionRequest, responder, cx| {
                        let policy = Arc::clone(&policy);
                        let perm_tx = perm_tx.clone();
                        cx.spawn(async move {
                            let resp = policy.decide(&req).await;
                            let decision = interpret_permission_response(&resp, &req.options);
                            let _ = perm_tx.send(ClientEvent::PermissionHandled {
                                session_id: req.session_id,
                                title: req.tool_call.fields.title,
                                tool_name: req.tool_call.fields.name,
                                decision,
                            });
                            let _ = responder.respond(resp);
                            Ok(())
                        })
                    },
                    acp::on_receive_request!(),
                )
                .connect_with(agent, |cx: acp::v1::ConnectionTo<Agent>| async move {
                    let init_req = InitializeRequest::new(ProtocolVersion::V1)
                        .client_capabilities(client_caps)
                        .client_info(Implementation::new(client_name, client_version));

                    let init_resp = match cx.send_request(init_req).block_task().await {
                        Ok(resp) => {
                            debug!(agent_info = ?resp.agent_info, "ACP initialize completed");
                            if let Ok(mut guard) = init_tx_inner.lock()
                                && let Some(tx) = guard.take()
                            {
                                let _ = tx.send(Ok(resp.clone()));
                            }
                            resp
                        }
                        Err(err) => {
                            if let Ok(mut guard) = init_tx_inner.lock()
                                && let Some(tx) = guard.take()
                            {
                                let _ = tx.send(Err(err.clone()));
                            }
                            return Err(err);
                        }
                    };
                    let _ = init_resp;

                    while let Some(cmd) = cmd_rx.recv().await {
                        match cmd {
                            ClientCommand::NewSession { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone
                                        .send_request(req)
                                        .block_task()
                                        .await
                                        .map(|r| r.session_id);
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::LoadSession { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            ClientCommand::Prompt { req, reply } => {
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
                            ClientCommand::SetMode { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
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
                })
                .await;

            if let Err(err) = &run_result {
                warn!(%err, "ACP client connection ended with error");
                if let Ok(mut guard) = init_tx.lock()
                    && let Some(tx) = guard.take()
                {
                    let _ = tx.send(Err(err.clone()));
                }
            }
            run_result
        });

        let init = init_rx
            .await
            .map_err(|_| acp::Error::internal_error().data("ACP client failed during initialize"))??;

        Ok((
            Self {
                init,
                cmd_tx,
                driver_handle,
            },
            event_rx,
        ))
    }

    /// Negotiated `InitializeResponse` returned by the agent.
    #[must_use]
    pub fn initialize_response(&self) -> &InitializeResponse {
        &self.init
    }

    /// Create a new ACP session rooted at `cwd`.
    pub async fn new_session(&self, cwd: impl Into<PathBuf>) -> acp::Result<SessionId> {
        self.new_session_with_mcp(cwd, Vec::new()).await
    }

    /// Create a new ACP session rooted at `cwd` with explicit `mcpServers`.
    pub async fn new_session_with_mcp(
        &self,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<acp_core::schema::McpServer>,
    ) -> acp::Result<SessionId> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::NewSession {
                req: NewSessionRequest::new(cwd.into()).mcp_servers(mcp_servers),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("new_session response dropped"))?
    }

    /// Load/resume an existing session by ID.
    pub async fn load_session(
        &self,
        session_id: impl Into<SessionId>,
        cwd: impl Into<PathBuf>,
    ) -> acp::Result<LoadSessionResponse> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::LoadSession {
                req: LoadSessionRequest::new(session_id, cwd.into()),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("load_session response dropped"))?
    }

    /// Send a structured prompt (`Vec<ContentBlock>`) and await turn completion.
    pub async fn prompt(
        &self,
        session_id: impl Into<SessionId>,
        blocks: Vec<ContentBlock>,
    ) -> acp::Result<PromptResponse> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::Prompt {
                req: PromptRequest::new(session_id, blocks),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("prompt response dropped"))?
    }

    /// Send a plain-text prompt and await turn completion.
    pub async fn prompt_text(
        &self,
        session_id: impl Into<SessionId>,
        text: impl Into<String>,
    ) -> acp::Result<PromptResponse> {
        self.prompt(session_id, vec![ContentBlock::Text(TextContent::new(text))])
            .await
    }

    /// Cancel an in-flight turn (`session/cancel` notification).
    pub async fn cancel(&self, session_id: impl Into<SessionId>) -> acp::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::Cancel {
                notif: CancelNotification::new(session_id),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("cancel response dropped"))?
    }

    /// Switch session permission/execution mode (`session/set_mode`).
    pub async fn set_mode(
        &self,
        session_id: impl Into<SessionId>,
        mode_id: impl Into<SessionModeId>,
    ) -> acp::Result<SetSessionModeResponse> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::SetMode {
                req: SetSessionModeRequest::new(session_id, mode_id),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("set_mode response dropped"))?
    }

    /// Update a session configuration option (`session/set_config_option`), such as
    /// `thought_level` or Claude-only `ultracode`.
    pub async fn set_config_option(
        &self,
        session_id: impl Into<SessionId>,
        config_id: impl Into<SessionConfigId>,
        value: impl Into<SessionConfigOptionValue>,
    ) -> acp::Result<SetSessionConfigOptionResponse> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::SetConfigOption {
                req: SetSessionConfigOptionRequest::new(session_id, config_id, value),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("set_config_option response dropped"))?
    }

    /// Send a spec-compliant `_`-prefixed extension request (`ExtRequest`).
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
            .map_err(|_| acp::Error::internal_error().data("client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("ext_request response dropped"))?
    }

    /// Gracefully close the ACP connection and wait for the background driver.
    pub async fn close(self) -> acp::Result<()> {
        let _ = self.cmd_tx.send(ClientCommand::Shutdown);
        match self.driver_handle.await {
            Ok(res) => res,
            Err(join_err) => Err(acp::Error::internal_error().data(join_err.to_string())),
        }
    }
}

/// Aggregated output of [`one_shot_prompt`].
#[derive(Debug, Clone)]
pub struct OneShotResult {
    pub init: InitializeResponse,
    pub session_id: SessionId,
    pub text: String,
    pub thoughts: String,
    pub tool_calls: Vec<ToolCall>,
    pub stop_reason: StopReason,
}

/// Convenience helper: connect, initialize, create a session, run one prompt, collect
/// all streamed text/thoughts/tool calls, and close cleanly.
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
    let session_id = client.new_session(cwd).await?;

    let collector = tokio::spawn(async move {
        let mut text = String::new();
        let mut thoughts = String::new();
        let mut tool_calls = Vec::new();
        while let Some(ev) = events.recv().await {
            if let ClientEvent::SessionUpdate { update, .. } = ev {
                match *update {
                    SessionUpdate::AgentMessageChunk(chunk) => {
                        if let ContentBlock::Text(t) = chunk.content {
                            text.push_str(&t.text);
                        }
                    }
                    SessionUpdate::AgentThoughtChunk(chunk) => {
                        if let ContentBlock::Text(t) = chunk.content {
                            thoughts.push_str(&t.text);
                        }
                    }
                    SessionUpdate::ToolCall(tc) => {
                        tool_calls.push(tc);
                    }
                    _ => {}
                }
            }
        }
        (text, thoughts, tool_calls)
    });

    let prompt_resp = client.prompt_text(session_id.clone(), prompt).await?;
    let _ = client.close().await;
    let (text, thoughts, tool_calls) = collector
        .await
        .map_err(|e| acp::Error::internal_error().data(e.to_string()))?;

    Ok(OneShotResult {
        init,
        session_id,
        text,
        thoughts,
        tool_calls,
        stop_reason: prompt_resp.stop_reason,
    })
}
