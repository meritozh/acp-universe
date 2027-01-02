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
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
use tokio_util::io::{InspectReader, InspectWriter};
use tracing::{debug, warn};

use crate::acp::{
    self, Agent, Client, LineDirection,
    v1::{ConnectionTo as V1Connection, Responder as V1Responder, schema as v1},
};
use crate::process::{ManagedProcess, observe_lines};
use crate::schema as v2;
use crate::server::{AgentBackend, SessionContext};
use crate::{HarnessKind, NativeAcpBridge};

type V1Handle = V1Connection<Agent>;

/// v1 agents may expose a mode selector separately from the config list.
/// Keep it across full config replacements, but prefer a native Mode category.
#[derive(Default)]
struct SessionConfig {
    native: Vec<v2::SessionConfigOption>,
    legacy: Option<v1::SessionModeState>,
}

impl SessionConfig {
    fn new(
        options: Option<Vec<v1::SessionConfigOption>>,
        modes: Option<v1::SessionModeState>,
    ) -> acp::Result<Self> {
        Ok(Self {
            native: convert_config_options(options.as_deref().unwrap_or_default())?,
            legacy: modes,
        })
    }

    fn is_mode(option: &v2::SessionConfigOption) -> bool {
        option.category == Some(v2::SessionConfigOptionCategory::Mode)
    }

    fn legacy_mode(&self) -> Option<&v1::SessionModeState> {
        self.legacy
            .as_ref()
            .filter(|_| !self.native.iter().any(Self::is_mode))
    }

    fn set_mode(&mut self, mode: &str) {
        if let Some(legacy) = &mut self.legacy {
            legacy.current_mode_id = v1::SessionModeId::new(mode.to_owned());
        }
        if let Some(option) = self.native.iter_mut().find(|opt| Self::is_mode(opt))
            && let v2::SessionConfigKind::Select(select) = &mut option.kind
        {
            select.current_value = v2::SessionConfigValueId::new(mode.to_owned());
        }
    }

    fn options(&self) -> Vec<v2::SessionConfigOption> {
        let mut options = self.native.clone();
        let Some(modes) = self.legacy_mode() else {
            return options;
        };
        // A legacy agent may also send an uncategorized option with this id.
        options.retain(|opt| opt.config_id.0.as_ref() != "mode");
        let choices = modes
            .available_modes
            .iter()
            .map(|mode| {
                v2::SessionConfigSelectOption::new(mode.id.0.to_string(), mode.name.clone())
                    .description(mode.description.clone())
                    .meta(mode.meta.clone())
            })
            .collect();
        let select = v2::SessionConfigSelect::new(
            modes.current_mode_id.0.to_string(),
            v2::SessionConfigSelectOptions::Ungrouped(choices),
        );
        options.push(
            v2::SessionConfigOption::new("mode", "Mode", v2::SessionConfigKind::Select(select))
                .category(v2::SessionConfigOptionCategory::Mode)
                .meta(modes.meta.clone()),
        );
        options
    }
}

struct ActiveSession {
    config: SessionConfig,
    ctx: SessionContext,
    // session/load always streams history, even for a no-replay v2 resume.
    replay: Option<bool>,
    prefix: String,
    ordinal: u64,
    last_role: &'static str,
}

impl ActiveSession {
    fn new(ctx: SessionContext, prefix: String, replay: Option<bool>) -> Self {
        Self {
            config: SessionConfig::default(),
            ctx,
            prefix,
            replay,
            ordinal: 0,
            last_role: "",
        }
    }

    fn chunk(
        &mut self,
        role: &'static str,
        chunk: &v1::ContentChunk,
    ) -> acp::Result<v2::ContentChunk> {
        // Keep upstream message boundaries. Legacy agents without message ids
        // can only distinguish contiguous messages by role.
        if self.last_role != role {
            self.ordinal += 1;
            self.last_role = role;
        }
        let id = chunk
            .message_id
            .as_ref()
            .map(|id| id.0.to_string())
            .unwrap_or_else(|| format!("{}-{role}-{}", self.prefix, self.ordinal));
        Ok(
            v2::ContentChunk::new(convert_json(&chunk.content)?, v2::MessageId::new(id))
                .meta(chunk.meta.clone()),
        )
    }
}

struct Upstream {
    conn: V1Handle,
    init: v1::InitializeResponse,
    transport: NativeTransport,
}

impl Upstream {
    async fn request<R: acp::JsonRpcRequest>(&self, req: R) -> acp::Result<R::Response> {
        match self.conn.send_request(req).block_task().await {
            Err(err)
                if acp::is_incoming_transport_closed(&err)
                    || acp::is_connection_terminated(&err)
                    || self.conn.is_incoming_closed() =>
            {
                self.transport.shutdown().await;
                Err(self.transport.diagnostic(err))
            }
            result => result,
        }
    }
}

struct NativeTransport {
    process: Arc<ManagedProcess>,
    driver: tokio::sync::Mutex<tokio::task::JoinSet<acp::Result<()>>>,
}

impl NativeTransport {
    async fn shutdown(&self) {
        self.process.shutdown().await;
        let mut driver = self.driver.lock().await;
        while let Some(result) = driver.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(err)) => warn!(code = ?err.code, "v1 native bridge driver ended"),
                Err(err) => warn!(%err, "v1 native bridge task failed"),
            }
        }
    }

    fn diagnostic(&self, err: acp::Error) -> acp::Error {
        let tail = self.process.stderr_snapshot();
        if tail.trim().is_empty() {
            return err;
        }
        let detail = err
            .data
            .as_ref()
            .and_then(|data| data.as_str())
            .unwrap_or(&err.message);
        let message = format!("{detail}: {}", tail.trim());
        err.data(message)
    }
}

type Registry = Arc<Mutex<HashMap<String, ActiveSession>>>;

/// An [`AgentBackend`] backed by a native ACP v1 subprocess.
pub(crate) struct V1RemoteBackend {
    bridge: NativeAcpBridge,
    registry: Registry,
    inner: tokio::sync::OnceCell<Upstream>,
    seq: std::sync::atomic::AtomicU64,
}

impl V1RemoteBackend {
    #[must_use]
    pub(crate) fn new(bridge: NativeAcpBridge) -> Self {
        Self {
            bridge,
            registry: Arc::new(Mutex::new(HashMap::new())),
            inner: tokio::sync::OnceCell::new(),
            seq: std::sync::atomic::AtomicU64::new(1),
        }
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    fn upstream(&self) -> acp::Result<&Upstream> {
        self.inner.get().ok_or_else(acp::Error::invalid_request)
    }

    async fn start(&self, form: bool) -> acp::Result<Upstream> {
        let config = self.bridge.agent_config();
        let observer = self.bridge.observer.clone();
        let (process, stdin, stdout) = ManagedProcess::spawn(
            config.command(),
            config.arguments(),
            self.bridge.launch_options(),
            observer.clone(),
        )?;
        let process = Arc::new(process);
        let agent = acp::ByteStreams::new(
            InspectWriter::new(stdin, observe_lines(observer.clone(), LineDirection::Stdin))
                .compat_write(),
            InspectReader::new(stdout, observe_lines(observer, LineDirection::Stdout)).compat(),
        );

        let registry_notif = self.registry.clone();
        let registry_perm = self.registry.clone();
        let registry_form = self.registry.clone();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();

        let mut driver = tokio::task::JoinSet::new();
        let on_exit = Arc::downgrade(&process);
        driver.spawn(async move {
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
                    async move |req: v1::RequestPermissionRequest, responder, cx: V1Handle| {
                        let registry = registry_perm.clone();
                        cx.spawn(
                            async move { handle_v1_permission(req, responder, &registry).await },
                        )
                    },
                    acp::on_receive_request!(),
                )
                .on_receive_request(
                    async move |req: v1::CreateElicitationRequest, responder, cx: V1Handle| {
                        let registry = registry_form.clone();
                        cx.spawn(
                            async move { handle_v1_elicitation(req, responder, &registry).await },
                        )
                    },
                    acp::on_receive_request!(),
                )
                .connect_with(agent, move |cx: V1Handle| async move {
                    let init = v1::InitializeRequest::new(acp::schema::ProtocolVersion::V1)
                        .client_capabilities(
                            v1::ClientCapabilities::new()
                                .elicitation(form.then(|| {
                                    v1::ElicitationCapabilities::new()
                                        .form(v1::ElicitationFormCapabilities::new())
                                }))
                                .session(
                                    v1::ClientSessionCapabilities::new().config_options(
                                        v1::SessionConfigOptionsCapabilities::new()
                                            .boolean(v1::BooleanConfigOptionCapabilities::new()),
                                    ),
                                ),
                        )
                        .client_info(v1::Implementation::new(
                            "acp-universe-v1-bridge",
                            env!("CARGO_PKG_VERSION"),
                        ));
                    let result = cx.send_request(init).block_task().await.and_then(|init| {
                        if init.protocol_version != acp::schema::ProtocolVersion::V1 {
                            return Err(
                                acp::Error::invalid_params().data("upstream did not select ACP v1")
                            );
                        }
                        Ok((cx.clone(), init))
                    });
                    let ready = result.is_ok();
                    if ready_tx.send(result).is_ok() && ready {
                        cx.incoming_closed().await;
                    }
                    Ok(())
                })
                .await;
            // EOF can arrive while the group leader or a descendant is still alive.
            if let Some(process) = on_exit.upgrade() {
                process.shutdown().await;
            }
            result
        });

        let transport = NativeTransport {
            process,
            driver: tokio::sync::Mutex::new(driver),
        };
        match ready_rx.await.unwrap_or_else(|_| {
            Err(acp::Error::internal_error().data("v1 upstream exited during init"))
        }) {
            Ok((conn, init)) => Ok(Upstream {
                conn,
                init,
                transport,
            }),
            Err(err) => {
                transport.shutdown().await;
                Err(transport.diagnostic(err))
            }
        }
    }
}

fn handle_v1_notification(notif: v1::SessionNotification, registry: &Registry) {
    let sid = notif.session_id.0.to_string();
    let mut sessions = registry.lock().expect("registry poisoned");
    let Some(active) = sessions.get_mut(&sid) else {
        debug!(%sid, "dropping v1 notification for unknown session");
        return;
    };
    if active.replay == Some(false) {
        return;
    }
    let update = match convert_update(&notif.update, active) {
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

fn live_context(registry: &Registry, sid: &str) -> Option<SessionContext> {
    registry
        .lock()
        .expect("registry poisoned")
        .get(sid)
        .filter(|s| s.replay.is_none())
        .map(|s| s.ctx.clone())
}

async fn handle_v1_elicitation(
    req: v1::CreateElicitationRequest,
    responder: V1Responder<v1::CreateElicitationResponse>,
    registry: &Registry,
) -> acp::Result<()> {
    let cancellation = responder.cancellation();
    let response = tokio::select! {
        _ = cancellation.cancelled() => None,
        response = forward_form(req, registry) => response,
    };
    responder.respond(
        response
            .unwrap_or_else(|| v1::CreateElicitationResponse::new(v1::ElicitationAction::Cancel)),
    )
}

async fn forward_form(
    req: v1::CreateElicitationRequest,
    registry: &Registry,
) -> Option<v1::CreateElicitationResponse> {
    let req: v2::CreateElicitationRequest = convert_json(&req).ok()?;
    let (v2::ElicitationMode::Form(_), v2::ElicitationScope::Session(scope)) =
        (&req.mode, req.scope())
    else {
        return None;
    };
    let ctx = live_context(registry, &scope.session_id.0)?;
    let response = ctx.create_elicitation(req).await.ok()?;
    Some(elicitation_response(&response))
}

fn elicitation_response(response: &v2::CreateElicitationResponse) -> v1::CreateElicitationResponse {
    // v1 can deserialize an unknown action (including a malformed accept)
    // as Other. Never forward it as a decision.
    if let Ok(converted) = convert_json::<_, v1::CreateElicitationResponse>(response)
        && matches!(
            converted.action,
            v1::ElicitationAction::Accept(_)
                | v1::ElicitationAction::Decline
                | v1::ElicitationAction::Cancel
        )
    {
        return converted;
    }
    v1::CreateElicitationResponse::new(v1::ElicitationAction::Cancel)
}

async fn handle_v1_permission(
    req: v1::RequestPermissionRequest,
    responder: V1Responder<v1::RequestPermissionResponse>,
    registry: &Registry,
) -> acp::Result<()> {
    let sid = req.session_id.0.to_string();
    let v2_req = permission_req_v1_to_v2(&req)?;
    let v2_resp = {
        match live_context(registry, &sid) {
            Some(ctx) => match ctx.request_permission(v2_req).await {
                Ok(resp) => resp,
                Err(_) => {
                    return responder.respond(v1::RequestPermissionResponse::new(
                        v1::RequestPermissionOutcome::Cancelled,
                    ));
                }
            },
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
        if let Some(info) = self.inner.get().and_then(|up| up.init.agent_info.as_ref()) {
            return v2::Implementation::new(info.name.clone(), info.version.clone())
                .title(info.title.clone())
                .meta(info.meta.clone());
        }
        v2::Implementation::new(self.bridge.name.clone(), env!("CARGO_PKG_VERSION"))
    }

    fn capabilities(&self) -> v2::AgentCapabilities {
        let Some(up) = self.inner.get() else {
            return v2::AgentCapabilities::new();
        };
        let caps = &up.init.agent_capabilities;
        let prompt = &caps.prompt_capabilities;
        let mut meta = caps.meta.clone().unwrap_or_default();
        // v2 requires both login and logout when authMethods is nonempty.
        // Keep login-only upstream descriptors discoverable without claiming logout.
        if !up.init.auth_methods.is_empty() && caps.auth.logout.is_none() {
            meta.insert(
                "acpUniverse/upstreamAuthMethods".into(),
                serde_json::json!(up.init.auth_methods),
            );
        }
        let session = v2::SessionCapabilities::new()
            .prompt(
                v2::PromptCapabilities::new()
                    .image(prompt.image.then(v2::PromptImageCapabilities::new))
                    .audio(prompt.audio.then(v2::PromptAudioCapabilities::new))
                    .embedded_context(
                        prompt
                            .embedded_context
                            .then(v2::PromptEmbeddedContextCapabilities::new),
                    )
                    .meta(prompt.meta.clone()),
            )
            .mcp(
                v2::McpCapabilities::new()
                    .stdio(v2::McpStdioCapabilities::new())
                    .http(
                        caps.mcp_capabilities
                            .http
                            .then(v2::McpHttpCapabilities::new),
                    )
                    .meta(caps.mcp_capabilities.meta.clone()),
            )
            .meta(caps.session_capabilities.meta.clone());
        v2::AgentCapabilities::new()
            .session(session)
            .meta((!meta.is_empty()).then_some(meta))
    }

    fn auth_methods(&self) -> Vec<v2::AuthMethod> {
        let Some(up) = self.inner.get() else {
            return vec![];
        };
        if up.init.agent_capabilities.auth.logout.is_none() {
            return vec![];
        }
        up.init
            .auth_methods
            .iter()
            .filter_map(|method| match method {
                v1::AuthMethod::Agent(m) => Some(v2::AuthMethod::Agent(
                    v2::AuthMethodAgent::new(m.id.0.to_string(), m.name.clone())
                        .description(m.description.clone())
                        .meta(m.meta.clone()),
                )),
                v1::AuthMethod::Terminal(m) => Some(v2::AuthMethod::Terminal(
                    v2::AuthMethodTerminal::new(m.id.0.to_string(), m.name.clone())
                        .description(m.description.clone())
                        .args(m.args.clone())
                        .env(
                            m.env
                                .iter()
                                .map(|(k, v)| v2::EnvVariable::new(k.clone(), v.clone()))
                                .collect(),
                        )
                        .meta(m.meta.clone()),
                )),
                _ => None,
            })
            .collect()
    }

    async fn login(&self, req: v2::LoginAuthRequest) -> acp::Result<v2::LoginAuthResponse> {
        let up = self.upstream()?;
        let methods = self.auth_methods();
        if methods.is_empty() {
            return Err(acp::Error::method_not_found());
        }
        if !methods
            .iter()
            .any(|m| matches!(m, v2::AuthMethod::Agent(a) if a.method_id == req.method_id))
        {
            return Err(acp::Error::invalid_params().data("unknown login method"));
        }
        let resp = up
            .request(v1::AuthenticateRequest::new(req.method_id.0.to_string()).meta(req.meta))
            .await?;
        Ok(v2::LoginAuthResponse::new().meta(resp.meta))
    }

    async fn logout(&self, req: v2::LogoutAuthRequest) -> acp::Result<v2::LogoutAuthResponse> {
        let up = self.upstream()?;
        if self.auth_methods().is_empty() {
            return Err(acp::Error::method_not_found());
        }
        let resp = up.request(v1::LogoutRequest::new().meta(req.meta)).await?;
        Ok(v2::LogoutAuthResponse::new().meta(resp.meta))
    }

    async fn initialize(&self, client: &v2::ClientCapabilities) -> acp::Result<()> {
        let form = client
            .elicitation
            .as_ref()
            .is_some_and(|e| e.supports_form());
        self.inner
            .get_or_try_init(|| self.start(form))
            .await
            .map(|_| ())
    }

    async fn shutdown(&self) {
        self.registry.lock().unwrap().clear();
        if let Some(up) = self.inner.get() {
            up.transport.shutdown().await;
        }
    }

    fn supports_replay(&self) -> bool {
        self.inner
            .get()
            .is_some_and(|up| up.init.agent_capabilities.load_session)
    }

    async fn new_session(
        &self,
        req: v2::NewSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::NewSessionResponse> {
        let up = self.upstream()?;
        if !req.mcp_servers.is_empty() {
            up.transport.process.redact();
        }
        let mcp = mcp_servers(req.mcp_servers, &up.init.agent_capabilities)?;
        let request = v1::NewSessionRequest::new(req.cwd.0)
            .mcp_servers(mcp)
            .meta(req.meta);
        let resp = up.request(request).await?;
        let sid = resp.session_id.0.to_string();
        let mut active = ActiveSession::new(cx, format!("new-{}", self.next_seq()), None);
        active.config = SessionConfig::new(resp.config_options, resp.modes)?;
        let options = active.config.options();
        self.registry.lock().unwrap().insert(sid.clone(), active);
        Ok(v2::NewSessionResponse::new(v2::SessionId::new(sid))
            .config_options(options)
            .meta(resp.meta))
    }

    async fn resume_session(
        &self,
        req: v2::ResumeSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::ResumeSessionResponse> {
        let up = self.upstream()?;
        let caps = &up.init.agent_capabilities;
        if !req.mcp_servers.is_empty() {
            up.transport.process.redact();
        }
        let mcp = mcp_servers(req.mcp_servers, caps)?;
        let sid = req.session_id.0.to_string();
        let id = v1::SessionId::new(sid.clone());
        let replay = req.replay_from.is_some();
        let previous = self.registry.lock().unwrap().insert(
            sid.clone(),
            ActiveSession::new(cx, "history".into(), Some(replay)),
        );
        let result = async {
            let (options, modes, meta) = if !replay && caps.session_capabilities.resume.is_some() {
                let request = v1::ResumeSessionRequest::new(id, req.cwd.0)
                    .mcp_servers(mcp)
                    .meta(req.meta);
                let resp = up.request(request).await?;
                (resp.config_options, resp.modes, resp.meta)
            } else if caps.load_session {
                let request = v1::LoadSessionRequest::new(id, req.cwd.0)
                    .mcp_servers(mcp)
                    .meta(req.meta);
                let resp = up.request(request).await?;
                (resp.config_options, resp.modes, resp.meta)
            } else {
                return Err(acp::Error::invalid_params().data("upstream cannot resume sessions"));
            };
            let config = SessionConfig::new(options, modes)?;
            let mut registry = self.registry.lock().unwrap();
            let active = registry
                .get_mut(&sid)
                .ok_or_else(acp::Error::invalid_request)?;
            active.replay = None;
            active.config = config;
            Ok(v2::ResumeSessionResponse::new()
                .config_options(active.config.options())
                .meta(meta))
        }
        .await;
        if result.is_err() {
            let mut registry = self.registry.lock().unwrap();
            if let Some(old) = previous {
                registry.insert(sid, old);
            } else {
                registry.remove(&sid);
            }
        }
        result
    }

    fn validate_prompt(&self, req: &v2::PromptRequest) -> acp::Result<()> {
        let caps = &self.upstream()?.init.agent_capabilities.prompt_capabilities;
        for block in &req.prompt {
            let supported = match block {
                v2::ContentBlock::Text(_) | v2::ContentBlock::ResourceLink(_) => true,
                v2::ContentBlock::Image(_) => caps.image,
                v2::ContentBlock::Audio(_) => caps.audio,
                v2::ContentBlock::Resource(_) => caps.embedded_context,
                _ => false,
            };
            if !supported {
                return Err(
                    acp::Error::invalid_params().data("unsupported upstream prompt content")
                );
            }
        }
        Ok(())
    }

    async fn prompt(
        &self,
        req: v2::PromptRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::StopReason> {
        let up = self.upstream()?;
        let blocks = req
            .prompt
            .iter()
            .map(convert_json)
            .collect::<acp::Result<Vec<v1::ContentBlock>>>()?;
        let sid = req.session_id.0.to_string();
        {
            let mut sessions = self.registry.lock().unwrap();
            let session = sessions
                .get_mut(&sid)
                .ok_or_else(|| v2::Error::session_not_found(req.session_id))?;
            session.ctx = cx;
            session.prefix = format!("turn-{}", self.next_seq());
            session.ordinal = 0;
            session.last_role = "";
        }
        let request = v1::PromptRequest::new(v1::SessionId::new(sid), blocks).meta(req.meta);
        let resp = up.request(request).await?;
        Ok(match resp.stop_reason {
            v1::StopReason::EndTurn => v2::StopReason::EndTurn,
            v1::StopReason::Cancelled => v2::StopReason::Cancelled,
            v1::StopReason::Refusal => v2::StopReason::Refusal,
            v1::StopReason::MaxTokens => v2::StopReason::MaxTokens,
            v1::StopReason::MaxTurnRequests => v2::StopReason::MaxTurnRequests,
            _ => return Err(acp::Error::internal_error().data("unsupported upstream stop reason")),
        })
    }

    async fn cancel(&self, notif: v2::CancelSessionNotification) -> acp::Result<()> {
        self.upstream()?
            .conn
            .send_notification(v1::CancelNotification::new(v1::SessionId::new(
                notif.session_id.0.to_string(),
            )))
    }

    async fn close_session(&self, sid: &v2::SessionId) -> acp::Result<()> {
        self.registry.lock().unwrap().remove(sid.0.as_ref());
        let up = self.upstream()?;
        if up
            .init
            .agent_capabilities
            .session_capabilities
            .close
            .is_some()
        {
            up.request(v1::CloseSessionRequest::new(v1::SessionId::new(
                sid.0.to_string(),
            )))
            .await?;
        }
        Ok(())
    }

    async fn set_config_option(
        &self,
        req: v2::SetSessionConfigOptionRequest,
        _cx: SessionContext,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        let up = self.upstream()?;
        let sid = req.session_id.0.to_string();
        let config_id = req.config_id.0.to_string();
        if config_id == "mode"
            && self
                .registry
                .lock()
                .unwrap()
                .get(&sid)
                .is_some_and(|active| active.config.legacy_mode().is_some())
        {
            let v2::SessionConfigOptionValue::Id { value } = req.value else {
                return Err(acp::Error::invalid_params().data("mode requires an id"));
            };
            let resp = up
                .request(
                    v1::SetSessionModeRequest::new(sid.clone(), value.0.to_string()).meta(req.meta),
                )
                .await?;
            let mut registry = self.registry.lock().unwrap();
            let session = registry
                .get_mut(&sid)
                .ok_or_else(acp::Error::invalid_request)?;
            session.config.set_mode(&value.0);
            return Ok(
                v2::SetSessionConfigOptionResponse::new(session.config.options()).meta(resp.meta),
            );
        }
        let value = match req.value {
            _ if config_id == "ultracode" => {
                return Err(acp::Error::invalid_params().data("ultracode is Claude only"));
            }
            v2::SessionConfigOptionValue::Id { value }
                if config_id == "thought_level" && &*value.0 == "persistent" =>
            {
                return Err(acp::Error::invalid_params().data("persistent is Codex only"));
            }
            v2::SessionConfigOptionValue::Id { value } => {
                v1::SessionConfigOptionValue::value_id(value.0.to_string())
            }
            v2::SessionConfigOptionValue::Boolean { value } => {
                v1::SessionConfigOptionValue::boolean(value)
            }
            _ => return Err(acp::Error::invalid_params().data("unsupported config value")),
        };
        let v1_req = v1::SetSessionConfigOptionRequest::new(
            v1::SessionId::new(sid.clone()),
            v1::SessionConfigId::new(config_id),
            value,
        )
        .meta(req.meta);
        let v1_resp = up.request(v1_req).await?;
        let mut registry = self.registry.lock().unwrap();
        let session = registry
            .get_mut(&sid)
            .ok_or_else(acp::Error::invalid_request)?;
        session.config.native = convert_config_options(&v1_resp.config_options)?;
        Ok(v2::SetSessionConfigOptionResponse::new(session.config.options()).meta(v1_resp.meta))
    }

    async fn ext_request(
        &self,
        method: &str,
        params: serde_json::Value,
        _cx: SessionContext,
    ) -> acp::Result<serde_json::Value> {
        let up = self.upstream()?;
        if method.starts_with("_codex/")
            || method.starts_with("_anthropic/")
            || (method.starts_with("_x.ai/") && self.bridge.kind() != Some(HarnessKind::Grok))
        {
            return Err(acp::Error::method_not_found());
        }
        let msg = acp::UntypedMessage::new(method, params)?;
        up.request(msg).await
    }
}

fn convert_json<S: serde::Serialize, D: serde::de::DeserializeOwned>(src: &S) -> acp::Result<D> {
    let value = serde_json::to_value(src)
        .map_err(|e| acp::Error::internal_error().data(format!("v1/v2 serialize: {e}")))?;
    serde_json::from_value(value)
        .map_err(|e| acp::Error::internal_error().data(format!("v1/v2 deserialize: {e}")))
}

fn mcp_servers(
    servers: Vec<v2::McpServer>,
    caps: &v1::AgentCapabilities,
) -> acp::Result<Vec<v1::McpServer>> {
    // Empty collections are omitted by v2 but required on the v1 wire.
    let mut seen = std::collections::HashSet::new();
    servers
        .into_iter()
        .map(|server| {
            let name = crate::mcp_server_name(&server).ok_or_else(acp::Error::invalid_params)?;
            if !seen.insert(name.to_owned()) {
                return Err(acp::Error::invalid_params().data("duplicate MCP server"));
            }
            match server {
                v2::McpServer::Stdio(s) => Ok(v1::McpServer::Stdio(
                    v1::McpServerStdio::new(s.name, s.command.0)
                        .args(s.args)
                        .env(
                            s.env
                                .into_iter()
                                .map(|e| v1::EnvVariable::new(e.name, e.value).meta(e.meta))
                                .collect(),
                        )
                        .meta(s.meta),
                )),
                v2::McpServer::Http(s) if caps.mcp_capabilities.http => Ok(v1::McpServer::Http(
                    v1::McpServerHttp::new(s.name, s.url)
                        .headers(
                            s.headers
                                .into_iter()
                                .map(|h| v1::HttpHeader::new(h.name, h.value).meta(h.meta))
                                .collect(),
                        )
                        .meta(s.meta),
                )),
                _ => Err(acp::Error::invalid_params().data("unsupported MCP transport")),
            }
        })
        .collect()
}

fn convert_config_options(
    opts: &[v1::SessionConfigOption],
) -> acp::Result<Vec<v2::SessionConfigOption>> {
    opts.iter()
        .filter(|opt| &*opt.id.0 != "ultracode")
        .map(|opt| {
            let kind = match &opt.kind {
                v1::SessionConfigKind::Select(select) => {
                    let options = match &select.options {
                        v1::SessionConfigSelectOptions::Ungrouped(items) => {
                            v2::SessionConfigSelectOptions::Ungrouped(convert_json(items)?)
                        }
                        v1::SessionConfigSelectOptions::Grouped(groups) => {
                            v2::SessionConfigSelectOptions::Grouped(
                                groups
                                    .iter()
                                    .map(|g| {
                                        Ok(v2::SessionConfigSelectGroup::new(
                                            g.group.0.to_string(),
                                            g.name.clone(),
                                            convert_json(&g.options)?,
                                        )
                                        .meta(g.meta.clone()))
                                    })
                                    .collect::<acp::Result<_>>()?,
                            )
                        }
                        _ => return Err(acp::Error::invalid_params()),
                    };
                    v2::SessionConfigKind::Select(v2::SessionConfigSelect::new(
                        select.current_value.0.to_string(),
                        options,
                    ))
                }
                v1::SessionConfigKind::Boolean(b) => {
                    v2::SessionConfigKind::Boolean(v2::SessionConfigBoolean::new(b.current_value))
                }
                _ => return Err(acp::Error::invalid_params()),
            };
            Ok(
                v2::SessionConfigOption::new(opt.id.0.to_string(), opt.name.clone(), kind)
                    .description(opt.description.clone())
                    .category(
                        opt.category
                            .as_ref()
                            .map(convert_json::<_, v2::SessionConfigOptionCategory>)
                            .transpose()?,
                    )
                    .meta(opt.meta.clone()),
            )
        })
        .collect()
}

fn convert_update(
    update: &v1::SessionUpdate,
    active: &mut ActiveSession,
) -> acp::Result<v2::SessionUpdate> {
    Ok(match update {
        v1::SessionUpdate::UserMessageChunk(chunk) => {
            v2::SessionUpdate::UserMessageChunk(active.chunk("user", chunk)?)
        }
        v1::SessionUpdate::AgentMessageChunk(chunk) => {
            v2::SessionUpdate::AgentMessageChunk(active.chunk("agent", chunk)?)
        }
        v1::SessionUpdate::AgentThoughtChunk(chunk) => {
            v2::SessionUpdate::AgentThoughtChunk(active.chunk("thought", chunk)?)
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
                .map(convert_json)
                .collect::<acp::Result<_>>()?;
            v2::SessionUpdate::PlanUpdate(v2::PlanUpdate::new(v2::PlanUpdateContent::Items(
                v2::PlanItems::new(v2::PlanId::new("default"), entries),
            )))
        }
        v1::SessionUpdate::UsageUpdate(usage) => {
            v2::SessionUpdate::UsageUpdate(convert_json(usage)?)
        }
        v1::SessionUpdate::ConfigOptionUpdate(cfg) => {
            active.config.native = convert_config_options(&cfg.config_options)?;
            v2::SessionUpdate::ConfigOptionUpdate(
                v2::ConfigOptionUpdate::new(active.config.options()).meta(cfg.meta.clone()),
            )
        }
        v1::SessionUpdate::CurrentModeUpdate(mode) => {
            active.config.set_mode(&mode.current_mode_id.0);
            v2::SessionUpdate::ConfigOptionUpdate(
                v2::ConfigOptionUpdate::new(active.config.options()).meta(mode.meta.clone()),
            )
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
        .map(convert_json)
        .collect::<acp::Result<_>>()?;
    let out = v2::RequestPermissionRequest::new(
        v2::SessionId::new(req.session_id.0.to_string()),
        title,
        options,
    );
    let tc = convert_json::<_, v2::ToolCallUpdate>(&req.tool_call)?;
    Ok(out
        .subject(v2::RequestPermissionSubject::from(tc))
        .meta(req.meta.clone()))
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unknown_v2_actions_and_content_cancel_v1_elicitation() {
        for value in [
            json!({"action":"_future"}),
            json!({"action":"accept","content":{"name":{"custom":true}}}),
        ] {
            let response: v2::CreateElicitationResponse = serde_json::from_value(value).unwrap();
            assert_eq!(
                elicitation_response(&response).action,
                v1::ElicitationAction::Cancel
            );
        }
    }

    #[test]
    fn known_form_actions_and_metadata_survive_conversion() {
        for value in [
            json!({"action":"accept","content":{"names":["A","B"],"count":2}}),
            json!({"action":"decline","_meta":{"x":true}}),
            json!({"action":"cancel"}),
        ] {
            let response = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(json!(elicitation_response(&response)), value);
        }
    }
}
