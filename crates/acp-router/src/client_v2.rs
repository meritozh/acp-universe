//! High-level Rust ACP v2 (`unstable_protocol_v2`) Client SDK with live
//! foreground state and independent background-work tracking.

use std::path::PathBuf;
use std::sync::Arc;

use acp_core::acp::{self, Agent, Client, ConnectTo, UntypedMessage, schema::ProtocolVersion};
use acp_core::acp_v2::{ConnectionTo, InitializeOutcome, Responder};
use acp_core::schema_v2 as v2;
use acp_core::{
    BackgroundWorkTracker, PermissionDecision, SessionWorkSnapshot, interpret_permission_response,
    permission_req_v2_to_v1, permission_resp_v1_to_v2,
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};

use crate::client::ClientOptions;

/// Streaming events emitted by an active [`UniverseClientV2`] connection.
#[derive(Debug, Clone)]
pub enum ClientEventV2 {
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

enum V2Command {
    NewSession {
        req: v2::NewSessionRequest,
        reply: oneshot::Sender<acp::Result<v2::SessionId>>,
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
pub struct UniverseClientV2 {
    init: v2::InitializeResponse,
    tracker: BackgroundWorkTracker,
    cmd_tx: mpsc::UnboundedSender<V2Command>,
    driver_handle: tokio::task::JoinHandle<acp::Result<()>>,
}

impl UniverseClientV2 {
    /// Connect to any ACP v2-capable component (`DualProtocolAgent`, `CodexAgent`,
    /// `ClaudeAgent`, `BackendAgentV2`, or native v2 agents), perform `initialize`,
    /// and return `(client, event_stream)`.
    pub async fn connect<A>(
        agent: A,
        options: ClientOptions,
    ) -> acp::Result<(Self, mpsc::UnboundedReceiver<ClientEventV2>)>
    where
        A: ConnectTo<Client> + Send + 'static,
    {
        let (event_tx, event_rx) = mpsc::unbounded_channel::<ClientEventV2>();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<V2Command>();
        let (init_tx, init_rx) = oneshot::channel::<acp::Result<v2::InitializeResponse>>();

        let tracker = BackgroundWorkTracker::new();
        let notif_tracker = tracker.clone();
        let client_name = options.client_name.clone();
        let client_version = options.client_version.clone();
        let policy = Arc::clone(&options.permission_policy);
        let notif_tx = event_tx.clone();
        let perm_tx = event_tx;

        let init_tx = Arc::new(std::sync::Mutex::new(Some(init_tx)));
        let init_tx_inner = Arc::clone(&init_tx);

        let driver_handle = tokio::spawn(async move {
            let run_result = Client
                .v2()
                .name(client_name.clone())
                .on_receive_notification(
                    async move |notif: v2::UpdateSessionNotification, _cx: ConnectionTo<Agent>| {
                        if let v2::SessionUpdate::StateUpdate(ref state) = notif.update {
                            notif_tracker.apply_state_update(notif.session_id.0.as_ref(), state);
                            if let Some(snapshot) =
                                notif_tracker.snapshot(notif.session_id.0.as_ref())
                            {
                                let _ = notif_tx.send(ClientEventV2::StateChanged {
                                    session_id: notif.session_id.clone(),
                                    snapshot,
                                });
                            }
                        }
                        let _ = notif_tx.send(ClientEventV2::SessionUpdate {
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
                            let v1_req = permission_req_v2_to_v1(&req)?;
                            let v1_resp = policy.decide(&v1_req).await;
                            let decision =
                                interpret_permission_response(&v1_resp, &v1_req.options);
                            let _ = perm_tx.send(ClientEventV2::PermissionHandled {
                                session_id: req.session_id,
                                decision,
                            });

                            let v2_resp = permission_resp_v1_to_v2(&v1_resp);
                            let _ = responder.respond(v2_resp);
                            Ok(())
                        })
                    },
                    acp::on_receive_request!(),
                )
                .connect_with(agent, |cx: ConnectionTo<Agent>| async move {
                    let init_req = v2::InitializeRequest::new(
                        ProtocolVersion::V2,
                        v2::Implementation::new(client_name, client_version),
                    );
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
                                "agent negotiated lower ACP protocol version (requested {:?}, got {:?}); use UniverseClient (v1)",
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

                    while let Some(cmd) = cmd_rx.recv().await {
                        match cmd {
                            V2Command::NewSession { req, reply } => {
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
                            V2Command::ListSessions { req, reply } => {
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
                            V2Command::ResumeSession { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            V2Command::CloseSession { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            V2Command::SendPrompt { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            V2Command::Cancel { notif, reply } => {
                                let res = cx.send_notification(notif);
                                let _ = reply.send(res);
                            }
                            V2Command::SetConfigOption { req, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(req).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            V2Command::ExtRequest { msg, reply } => {
                                let cx_clone = cx.clone();
                                let _ = cx.spawn(async move {
                                    let res = cx_clone.send_request(msg).block_task().await;
                                    let _ = reply.send(res);
                                    Ok(())
                                });
                            }
                            V2Command::Shutdown => break,
                        }
                    }

                    Ok(())
                })
                .await;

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

        let init = init_rx.await.map_err(|_| {
            acp::Error::internal_error().data("ACP v2 client failed during initialize")
        })??;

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

    pub async fn new_session(
        &self,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<v2::McpServer>,
    ) -> acp::Result<v2::SessionId> {
        let (tx, rx) = oneshot::channel();
        let req = v2::NewSessionRequest::new(v2::AbsolutePath::new(cwd.into()))
            .mcp_servers(mcp_servers);
        self.cmd_tx
            .send(V2Command::NewSession { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("v2 new_session dropped"))?
    }

    pub async fn list_sessions(&self, cwd: Option<PathBuf>) -> acp::Result<Vec<v2::SessionInfo>> {
        let (tx, rx) = oneshot::channel();
        let mut req = v2::ListSessionsRequest::new();
        if let Some(dir) = cwd {
            req = req.cwd(v2::AbsolutePath::new(dir));
        }
        self.cmd_tx
            .send(V2Command::ListSessions { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("v2 list_sessions dropped"))?
    }

    pub async fn resume_session(
        &self,
        session_id: impl Into<v2::SessionId>,
        cwd: impl Into<PathBuf>,
        mcp_servers: Vec<v2::McpServer>,
    ) -> acp::Result<v2::ResumeSessionResponse> {
        let (tx, rx) = oneshot::channel();
        let req = v2::ResumeSessionRequest::new(session_id, v2::AbsolutePath::new(cwd.into()))
            .mcp_servers(mcp_servers);
        self.cmd_tx
            .send(V2Command::ResumeSession { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("v2 resume_session dropped"))?
    }

    pub async fn close_session(
        &self,
        session_id: impl Into<v2::SessionId>,
    ) -> acp::Result<v2::CloseSessionResponse> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(V2Command::CloseSession {
                req: v2::CloseSessionRequest::new(session_id),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("v2 close_session dropped"))?
    }

    /// Submit a text prompt (ACP v2 non-blocking acceptance: returns `PromptResponse`
    /// carrying the inserted user `message_id` while updates arrive asynchronously).
    pub async fn send_prompt_text(
        &self,
        session_id: impl Into<v2::SessionId>,
        text: impl Into<String>,
    ) -> acp::Result<v2::PromptResponse> {
        let (tx, rx) = oneshot::channel();
        let req = v2::PromptRequest::new(
            session_id,
            vec![v2::ContentBlock::Text(v2::TextContent::new(text))],
        );
        self.cmd_tx
            .send(V2Command::SendPrompt { req, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("v2 send_prompt dropped"))?
    }

    pub async fn cancel_session(&self, session_id: impl Into<v2::SessionId>) -> acp::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(V2Command::Cancel {
                notif: v2::CancelSessionNotification::new(session_id),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("v2 cancel dropped"))?
    }

    /// Update a session configuration option (`session/set_config_option`).
    pub async fn set_config_option(
        &self,
        session_id: impl Into<v2::SessionId>,
        config_id: impl Into<v2::SessionConfigId>,
        value: impl Into<v2::SessionConfigOptionValue>,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(V2Command::SetConfigOption {
                req: v2::SetSessionConfigOptionRequest::new(session_id, config_id, value),
                reply: tx,
            })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("v2 set_config_option dropped"))?
    }

    /// Convenience helper: set standard `thought_level` (`low`|`medium`|`high`|`xhigh`|`max`|`persistent`).
    pub async fn set_thought_level(
        &self,
        session_id: impl Into<v2::SessionId>,
        level: &str,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        self.set_config_option(session_id, "thought_level", level)
            .await
    }

    /// Convenience helper: toggle Claude-only `ultracode` (Dynamic Workflows).
    pub async fn set_claude_ultracode(
        &self,
        session_id: impl Into<v2::SessionId>,
        enabled: bool,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        self.set_config_option(session_id, "ultracode", enabled)
            .await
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
            .send(V2Command::ExtRequest { msg, reply: tx })
            .map_err(|_| acp::Error::internal_error().data("v2 client connection closed"))?;
        rx.await
            .map_err(|_| acp::Error::internal_error().data("v2 ext_request dropped"))?
    }

    /// Convenience helper: set a Codex GPT-6.3 Astra Persistent Goal via `_codex/goal/set`.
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

    /// Convenience helper: fetch current Codex Persistent Goal via `_codex/goal/get`.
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

    /// Convenience helper: clear a Codex Persistent Goal via `_codex/goal/clear`.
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

    /// Convenience helper: stop one Claude Dynamic Workflow task via `_anthropic/workflow/stop_task`.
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
        let _ = self.cmd_tx.send(V2Command::Shutdown);
        match self.driver_handle.await {
            Ok(res) => res,
            Err(join_err) => Err(acp::Error::internal_error().data(join_err.to_string())),
        }
    }
}

/// Aggregated result from [`one_shot_prompt_v2`].
#[derive(Debug, Clone)]
pub struct OneShotResultV2 {
    pub init: v2::InitializeResponse,
    pub session_id: v2::SessionId,
    pub user_message_id: v2::MessageId,
    pub text: String,
    pub thoughts: String,
    pub stop_reason: Option<v2::StopReason>,
    pub background_work: Vec<v2::BackgroundWork>,
}

/// Convenience ACP v2 helper: connect, initialize, create session, submit prompt,
/// wait for `Running -> Idle`, and return streamed content + any remaining background work.
pub async fn one_shot_prompt_v2<A>(
    agent: A,
    cwd: impl Into<PathBuf>,
    prompt: impl Into<String>,
    options: ClientOptions,
) -> acp::Result<OneShotResultV2>
where
    A: ConnectTo<Client> + Send + 'static,
{
    let (client, mut events) = UniverseClientV2::connect(agent, options).await?;
    let init = client.initialize_response().clone();
    let session_id = client.new_session(cwd, Vec::new()).await?;
    let accepted = client.send_prompt_text(session_id.clone(), prompt).await?;

    let mut observed_active = false;
    let mut text = String::new();
    let mut thoughts = String::new();
    let mut stop_reason = None;
    let mut background_work = Vec::new();

    while let Some(ev) = events.recv().await {
        if let ClientEventV2::SessionUpdate {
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
                _ => {}
            }
        }
    }

    let _ = client.close_session(session_id.clone()).await;
    let _ = client.close().await;

    Ok(OneShotResultV2 {
        init,
        session_id,
        user_message_id: accepted.message_id,
        text,
        thoughts,
        stop_reason,
        background_work,
    })
}
