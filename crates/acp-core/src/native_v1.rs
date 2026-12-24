//! Internal ACP **v1 client** adapter for upstream harnesses that only speak
//! ACP v1 today (notably xAI Grok Build and Google Antigravity).
//!
//! [`V1RemoteBackend`] implements the canonical ACP v2 [`AgentBackend`] trait by
//! spawning the native v1 CLI, driving a v1 client connection to it, and
//! translating requests/notifications/permissions between the two wire shapes.
//! ACP v1 types are confined to this module; the rest of `acp-universe` only
//! sees ACP v2.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tracing::{debug, warn};

use crate::LineObserver;
use crate::acp::{
    self, AcpAgent, AcpAgentConfig, Agent, Client, LineDirection,
    v1::{ConnectionTo as V1Connection, Responder as V1Responder, schema as v1},
};
use crate::schema as v2;
use crate::server::{AgentBackend, SessionContext};

type V1Handle = V1Connection<Agent>;

#[derive(Clone)]
struct ActiveSession {
    ctx: SessionContext,
    agent_msg_id: v2::MessageId,
    thought_msg_id: v2::MessageId,
}

type Registry = Arc<Mutex<HashMap<String, ActiveSession>>>;

/// An [`AgentBackend`] backed by a native ACP v1 subprocess.
pub struct V1RemoteBackend {
    name: String,
    config: AcpAgentConfig,
    observer: Option<LineObserver>,
    registry: Registry,
    inner: tokio::sync::OnceCell<V1Handle>,
    driver: Mutex<Option<tokio::task::JoinHandle<()>>>,
    seq: Arc<std::sync::atomic::AtomicU64>,
}

impl V1RemoteBackend {
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        config: AcpAgentConfig,
        observer: Option<LineObserver>,
    ) -> Self {
        Self {
            name: name.into(),
            config,
            observer,
            registry: Arc::new(Mutex::new(HashMap::new())),
            inner: tokio::sync::OnceCell::new(),
            driver: Mutex::new(None),
            seq: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        }
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    async fn ensure_inner(&self) -> acp::Result<V1Handle> {
        if let Some(handle) = self.inner.get() {
            return Ok(handle.clone());
        }

        let agent = AcpAgent::new(self.config.clone());
        let agent = if let Some(observer) = &self.observer {
            let observer = observer.clone();
            agent.with_debug(move |line, dir| {
                tracing::trace!(target: "acp_core::native_v1", %line, ?dir, "v1 upstream line");
                observer(line, dir);
            })
        } else {
            agent.with_debug(|line, dir| {
                tracing::trace!(target: "acp_core::native_v1", %line, ?dir, "v1 upstream line");
            })
        };

        let registry_notif = self.registry.clone();
        let registry_perm = self.registry.clone();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<Result<V1Handle, String>>();

        let driver = tokio::spawn(async move {
            let result = Client
                .v1()
                .on_receive_notification(
                    async move |notif: v1::SessionNotification, _cx| {
                        handle_v1_notification(notif, &registry_notif);
                        Ok(())
                    },
                    acp::on_receive_notification!(),
                )
                .on_receive_request(
                    async move |req: v1::RequestPermissionRequest, responder, _cx| {
                        handle_v1_permission(req, responder, &registry_perm).await
                    },
                    acp::on_receive_request!(),
                )
                .connect_with(agent, move |cx: V1Handle| async move {
                    let init = v1::InitializeRequest::new(acp::schema::ProtocolVersion::V1)
                        .client_info(v1::Implementation::new(
                            "acp-universe-v1-bridge",
                            env!("CARGO_PKG_VERSION"),
                        ));
                    match cx.send_request(init).block_task().await {
                        Ok(_) => {
                            let _ = ready_tx.send(Ok(cx.clone()));
                        }
                        Err(err) => {
                            let _ = ready_tx.send(Err(err.to_string()));
                            return Err(err);
                        }
                    }
                    // Keep the v1 connection (and subprocess) alive until aborted.
                    std::future::pending::<()>().await;
                    #[allow(unreachable_code)]
                    Ok(())
                })
                .await;
            if let Err(err) = result {
                warn!(%err, "v1 native bridge driver ended");
            }
        });

        *self.driver.lock().expect("driver lock poisoned") = Some(driver);

        let handle = ready_rx
            .await
            .map_err(|_| {
                acp::Error::internal_error().data("v1 upstream driver exited during init")
            })?
            .map_err(|e| acp::Error::internal_error().data(format!("v1 initialize failed: {e}")))?;
        let _ = self.inner.set(handle.clone());
        Ok(handle)
    }
}

impl Drop for V1RemoteBackend {
    fn drop(&mut self) {
        if let Some(handle) = self.driver.lock().expect("driver lock poisoned").take() {
            handle.abort();
        }
    }
}

fn handle_v1_notification(notif: v1::SessionNotification, registry: &Registry) {
    let sid = notif.session_id.0.to_string();
    let Some(active) = registry
        .lock()
        .expect("registry poisoned")
        .get(&sid)
        .cloned()
    else {
        debug!(%sid, "dropping v1 notification for unknown session");
        return;
    };
    let update = match convert_update(&notif.update, &active) {
        Ok(update) => update,
        Err(err) => {
            warn!(%err, "failed converting v1 session update");
            return;
        }
    };
    if let Err(err) = active.ctx.send_update(&v2::SessionId::new(sid), update) {
        warn!(%err, "failed forwarding converted update to v2 client");
    }
}

async fn handle_v1_permission(
    req: v1::RequestPermissionRequest,
    responder: V1Responder<v1::RequestPermissionResponse>,
    registry: &Registry,
) -> acp::Result<()> {
    let sid = req.session_id.0.to_string();
    let v2_req = permission_req_v1_to_v2(&req)?;
    let v2_resp = {
        let active = registry
            .lock()
            .expect("registry poisoned")
            .get(&sid)
            .cloned();
        match active {
            Some(active) => active.ctx.request_permission(v2_req).await?,
            None => v2::RequestPermissionResponse::new(v2::RequestPermissionOutcome::Cancelled(
                v2::CancelledPermissionOutcome::new(),
            )),
        }
    };
    let v1_resp = permission_resp_v2_to_v1(&v2_resp);
    let _ = responder.respond(v1_resp);
    Ok(())
}

#[async_trait]
impl AgentBackend for V1RemoteBackend {
    fn info(&self) -> v2::Implementation {
        v2::Implementation::new(self.name.clone(), env!("CARGO_PKG_VERSION"))
            .title(format!("{} (ACP v1 upstream)", self.name))
    }

    fn capabilities(&self) -> v2::AgentCapabilities {
        v2::AgentCapabilities::new().session(
            v2::SessionCapabilities::new()
                .prompt(
                    v2::PromptCapabilities::new()
                        .image(v2::PromptImageCapabilities::new())
                        .embedded_context(v2::PromptEmbeddedContextCapabilities::new()),
                )
                .mcp(
                    v2::McpCapabilities::new()
                        .stdio(v2::McpStdioCapabilities::new())
                        .http(v2::McpHttpCapabilities::new()),
                ),
        )
    }

    async fn initialize(&self) -> acp::Result<()> {
        self.ensure_inner().await.map(|_| ())
    }

    async fn new_session(
        &self,
        req: v2::NewSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::NewSessionResponse> {
        let conn = self.ensure_inner().await?;
        let cwd = req.cwd.0.clone();
        let mcp: Vec<v1::McpServer> = req
            .mcp_servers
            .iter()
            .filter_map(|s| convert_json(s).ok())
            .collect();
        let v1_req = v1::NewSessionRequest::new(cwd).mcp_servers(mcp);
        let v1_resp = conn.send_request(v1_req).block_task().await?;
        let sid = v1_resp.session_id.0.to_string();

        self.registry.lock().unwrap().insert(
            sid.clone(),
            ActiveSession {
                ctx: cx,
                agent_msg_id: v2::MessageId::new(format!("v1-agent-{}-{}", sid, self.next_seq())),
                thought_msg_id: v2::MessageId::new(format!(
                    "v1-thought-{}-{}",
                    sid,
                    self.next_seq()
                )),
            },
        );

        let mut resp = v2::NewSessionResponse::new(v2::SessionId::new(sid));
        if let Some(opts) = v1_resp.config_options.as_deref()
            && let Ok(opts) = convert_config_options(opts)
        {
            resp = resp.config_options(opts);
        }
        Ok(resp)
    }

    async fn resume_session(
        &self,
        req: v2::ResumeSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::ResumeSessionResponse> {
        let conn = self.ensure_inner().await?;
        let sid = req.session_id.0.to_string();
        let cwd = req.cwd.0.clone();
        let mcp: Vec<v1::McpServer> = req
            .mcp_servers
            .iter()
            .filter_map(|s| convert_json(s).ok())
            .collect();
        let v1_req =
            v1::LoadSessionRequest::new(v1::SessionId::new(sid.clone()), cwd).mcp_servers(mcp);
        let _ = conn.send_request(v1_req).block_task().await?;

        self.registry.lock().unwrap().insert(
            sid.clone(),
            ActiveSession {
                ctx: cx,
                agent_msg_id: v2::MessageId::new(format!("v1-agent-{}-{}", sid, self.next_seq())),
                thought_msg_id: v2::MessageId::new(format!(
                    "v1-thought-{}-{}",
                    sid,
                    self.next_seq()
                )),
            },
        );
        Ok(v2::ResumeSessionResponse::new())
    }

    async fn prompt(
        &self,
        req: v2::PromptRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::StopReason> {
        let conn = self.ensure_inner().await?;
        let sid = req.session_id.0.to_string();

        // Re-register with turn-scoped message ids so streamed chunks share one id.
        self.registry.lock().unwrap().insert(
            sid.clone(),
            ActiveSession {
                ctx: cx,
                agent_msg_id: v2::MessageId::new(format!("v1-agent-{}-{}", sid, self.next_seq())),
                thought_msg_id: v2::MessageId::new(format!(
                    "v1-thought-{}-{}",
                    sid,
                    self.next_seq()
                )),
            },
        );

        let blocks: Vec<v1::ContentBlock> = req
            .prompt
            .iter()
            .filter_map(|b| convert_json(b).ok())
            .collect();
        let v1_req = v1::PromptRequest::new(v1::SessionId::new(sid), blocks);
        let v1_resp = conn.send_request(v1_req).block_task().await?;
        Ok(
            convert_json::<v1::StopReason, v2::StopReason>(&v1_resp.stop_reason)
                .unwrap_or(v2::StopReason::EndTurn),
        )
    }

    async fn cancel(&self, notif: v2::CancelSessionNotification) -> acp::Result<()> {
        let conn = self.ensure_inner().await?;
        let v1_notif =
            v1::CancelNotification::new(v1::SessionId::new(notif.session_id.0.to_string()));
        conn.send_notification(v1_notif)
    }

    async fn set_config_option(
        &self,
        req: v2::SetSessionConfigOptionRequest,
        _cx: SessionContext,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        let conn = self.ensure_inner().await?;
        let sid = req.session_id.0.to_string();
        let config_id = req.config_id.0.to_string();
        let value: v1::SessionConfigOptionValue = convert_json(&req.value)?;
        let v1_req = v1::SetSessionConfigOptionRequest::new(
            v1::SessionId::new(sid),
            v1::SessionConfigId::new(config_id),
            value,
        );
        let v1_resp = conn.send_request(v1_req).block_task().await?;
        let options = convert_config_options(&v1_resp.config_options).unwrap_or_default();
        Ok(v2::SetSessionConfigOptionResponse::new(options))
    }

    async fn ext_request(
        &self,
        method: &str,
        params: serde_json::Value,
        _cx: SessionContext,
    ) -> acp::Result<serde_json::Value> {
        let conn = self.ensure_inner().await?;
        let msg = acp::UntypedMessage::new(method, params)?;
        conn.send_request(msg).block_task().await
    }
}

fn convert_json<S: serde::Serialize, D: serde::de::DeserializeOwned>(src: &S) -> acp::Result<D> {
    let value = serde_json::to_value(src)
        .map_err(|e| acp::Error::internal_error().data(format!("v1/v2 serialize: {e}")))?;
    serde_json::from_value(value)
        .map_err(|e| acp::Error::internal_error().data(format!("v1/v2 deserialize: {e}")))
}

fn convert_config_options(
    v1_opts: &[v1::SessionConfigOption],
) -> acp::Result<Vec<v2::SessionConfigOption>> {
    v1_opts
        .iter()
        .map(convert_json)
        .collect::<acp::Result<Vec<_>>>()
}

fn convert_update(
    update: &v1::SessionUpdate,
    active: &ActiveSession,
) -> acp::Result<v2::SessionUpdate> {
    Ok(match update {
        v1::SessionUpdate::AgentMessageChunk(chunk) => {
            let block: v2::ContentBlock = convert_json(&chunk.content)?;
            v2::SessionUpdate::AgentMessageChunk(v2::ContentChunk::new(
                block,
                active.agent_msg_id.clone(),
            ))
        }
        v1::SessionUpdate::AgentThoughtChunk(chunk) => {
            let block: v2::ContentBlock = convert_json(&chunk.content)?;
            v2::SessionUpdate::AgentThoughtChunk(v2::ContentChunk::new(
                block,
                active.thought_msg_id.clone(),
            ))
        }
        v1::SessionUpdate::ToolCall(tc) => {
            let upd: v2::ToolCallUpdate = convert_json(tc)?;
            v2::SessionUpdate::ToolCallUpdate(upd)
        }
        v1::SessionUpdate::ToolCallUpdate(tc) => {
            let upd: v2::ToolCallUpdate = convert_json(tc)?;
            v2::SessionUpdate::ToolCallUpdate(upd)
        }
        v1::SessionUpdate::Plan(plan) => {
            let entries: Vec<v2::PlanEntry> = plan
                .entries
                .iter()
                .filter_map(|e| convert_json(e).ok())
                .collect();
            v2::SessionUpdate::PlanUpdate(v2::PlanUpdate::new(v2::PlanUpdateContent::Items(
                v2::PlanItems::new(v2::PlanId::new("default"), entries),
            )))
        }
        v1::SessionUpdate::ConfigOptionUpdate(cfg) => {
            let opts: Vec<v2::SessionConfigOption> = cfg
                .config_options
                .iter()
                .filter_map(|o| convert_json(o).ok())
                .collect();
            v2::SessionUpdate::ConfigOptionUpdate(v2::ConfigOptionUpdate::new(opts))
        }
        other => convert_json(other)?,
    })
}

fn permission_req_v1_to_v2(
    req: &v1::RequestPermissionRequest,
) -> acp::Result<v2::RequestPermissionRequest> {
    let title = req
        .tool_call
        .fields
        .title
        .clone()
        .or_else(|| req.tool_call.fields.name.clone())
        .unwrap_or_else(|| "Permission requested".to_owned());
    let options: Vec<v2::PermissionOption> = req
        .options
        .iter()
        .filter_map(|o| convert_json(o).ok())
        .collect();
    let mut out = v2::RequestPermissionRequest::new(
        v2::SessionId::new(req.session_id.0.to_string()),
        title,
        options,
    );
    if let Ok(tc) = convert_json::<v1::ToolCallUpdate, v2::ToolCallUpdate>(&req.tool_call) {
        out = out.subject(v2::RequestPermissionSubject::from(tc));
    }
    Ok(out)
}

fn permission_resp_v2_to_v1(resp: &v2::RequestPermissionResponse) -> v1::RequestPermissionResponse {
    match &resp.outcome {
        v2::RequestPermissionOutcome::Selected(sel) => v1::RequestPermissionResponse::new(
            v1::RequestPermissionOutcome::Selected(v1::SelectedPermissionOutcome::new(
                v1::PermissionOptionId::new(sel.option_id.0.to_string()),
            )),
        ),
        _ => v1::RequestPermissionResponse::new(v1::RequestPermissionOutcome::Cancelled),
    }
}

// Keep LineDirection import used for the observer closure signature clarity.
#[allow(dead_code)]
fn _assert_dir(_: LineDirection) {}
