//! ACP v2 (`unstable_protocol_v2`) server bridge, dual-protocol router, and
//! independent background-work tracker.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tracing::{debug, warn};

use crate::acp::{
    self, Agent, AgentProtocolRouter, Client, ConnectTo, UntypedMessage,
    v2::{ConnectionTo, Responder, schema as v2},
};
use crate::schema as v1;
use crate::server::{AgentBackend, BackendAgent, SessionContext};

/// High-level foreground execution state reported by an ACP v2 session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForegroundState {
    Idle,
    Running,
    RequiresAction,
    Unknown,
    Other(String),
}

/// Complete work snapshot for an ACP v2 session: foreground state + independent background work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionWorkSnapshot {
    pub foreground: ForegroundState,
    pub stop_reason: Option<v2::StopReason>,
    /// `None` means the agent has not reported background work; `Some(vec)` is the
    /// complete snapshot of currently running background items (`[]` = none running).
    pub background: Option<Vec<v2::BackgroundWork>>,
}

impl Default for SessionWorkSnapshot {
    fn default() -> Self {
        Self {
            foreground: ForegroundState::Idle,
            stop_reason: None,
            background: Some(Vec::new()),
        }
    }
}

impl SessionWorkSnapshot {
    #[must_use]
    pub fn is_idle(&self) -> bool {
        matches!(self.foreground, ForegroundState::Idle)
    }

    #[must_use]
    pub fn active_background_count(&self) -> usize {
        self.background.as_ref().map_or(0, Vec::len)
    }

    #[must_use]
    pub fn has_background_work(&self) -> bool {
        self.active_background_count() > 0
    }
}

/// Thread-safe tracker for ACP v2 foreground state & background work items
/// (`BackgroundWork::Terminal`, `BackgroundWork::ToolCall`, `BackgroundWork::Subagent`).
#[derive(Debug, Default, Clone)]
pub struct BackgroundWorkTracker {
    sessions: Arc<Mutex<HashMap<String, SessionWorkSnapshot>>>,
}

impl BackgroundWorkTracker {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply an incoming ACP v2 [`v2::StateUpdate`] notification for `session_id`.
    pub fn apply_state_update(&self, session_id: &str, update: &v2::StateUpdate) {
        let snapshot = match update {
            v2::StateUpdate::Running(s) => SessionWorkSnapshot {
                foreground: ForegroundState::Running,
                stop_reason: None,
                background: s.background.clone(),
            },
            v2::StateUpdate::Idle(s) => SessionWorkSnapshot {
                foreground: ForegroundState::Idle,
                stop_reason: s.stop_reason.clone(),
                background: s.background.clone(),
            },
            v2::StateUpdate::RequiresAction(s) => SessionWorkSnapshot {
                foreground: ForegroundState::RequiresAction,
                stop_reason: None,
                background: s.background.clone(),
            },
            v2::StateUpdate::Unknown(s) => SessionWorkSnapshot {
                foreground: ForegroundState::Unknown,
                stop_reason: None,
                background: s.background.clone(),
            },
            v2::StateUpdate::Other(o) => SessionWorkSnapshot {
                foreground: ForegroundState::Other(o.state.clone()),
                stop_reason: None,
                background: None,
            },
            _ => SessionWorkSnapshot {
                foreground: ForegroundState::Unknown,
                stop_reason: None,
                background: None,
            },
        };
        if let Ok(mut map) = self.sessions.lock() {
            map.insert(session_id.to_owned(), snapshot);
        }
    }

    /// Add a background work item (agent-side tracking) and return the updated list.
    pub fn register_background(
        &self,
        session_id: &str,
        item: v2::BackgroundWork,
    ) -> Vec<v2::BackgroundWork> {
        let mut map = self.sessions.lock().expect("background tracker poisoned");
        let entry = map.entry(session_id.to_owned()).or_default();
        let list = entry.background.get_or_insert_with(Vec::new);
        if !list.contains(&item) {
            list.push(item);
        }
        list.clone()
    }

    /// Remove a completed background work item (agent-side tracking) and return the updated list.
    pub fn complete_background(
        &self,
        session_id: &str,
        item: &v2::BackgroundWork,
    ) -> Vec<v2::BackgroundWork> {
        let mut map = self.sessions.lock().expect("background tracker poisoned");
        let entry = map.entry(session_id.to_owned()).or_default();
        let list = entry.background.get_or_insert_with(Vec::new);
        list.retain(|existing| existing != item);
        list.clone()
    }

    /// Replace or remove any `BackgroundWork::Other` entry whose `kind` equals `kind`.
    pub fn upsert_other_background(
        &self,
        session_id: &str,
        kind: &str,
        item: Option<v2::BackgroundWork>,
    ) -> Vec<v2::BackgroundWork> {
        let mut map = self.sessions.lock().expect("background tracker poisoned");
        let entry = map.entry(session_id.to_owned()).or_default();
        let list = entry.background.get_or_insert_with(Vec::new);
        list.retain(|existing| !matches!(existing, v2::BackgroundWork::Other(o) if o.kind == kind));
        if let Some(new_item) = item {
            list.push(new_item);
        }
        list.clone()
    }

    /// Return current background work items for `session_id` (empty vec if none).
    #[must_use]
    pub fn background_items(&self, session_id: &str) -> Vec<v2::BackgroundWork> {
        self.sessions
            .lock()
            .ok()
            .and_then(|map| {
                map.get(session_id)
                    .and_then(|snap| snap.background.clone())
            })
            .unwrap_or_default()
    }

    /// Snapshot current foreground + background state for `session_id`.
    #[must_use]
    pub fn snapshot(&self, session_id: &str) -> Option<SessionWorkSnapshot> {
        self.sessions
            .lock()
            .ok()
            .and_then(|map| map.get(session_id).cloned())
    }

    /// Snapshot all tracked sessions.
    #[must_use]
    pub fn all_snapshots(&self) -> HashMap<String, SessionWorkSnapshot> {
        self.sessions
            .lock()
            .map(|map| map.clone())
            .unwrap_or_default()
    }
}

/// Internal per-turn state bridging v1 `SessionContext` emissions onto an ACP v2 connection.
pub(crate) struct V2SessionBridge {
    connection: ConnectionTo<Client>,
    tracker: BackgroundWorkTracker,
    agent_msg_id: v2::MessageId,
    thought_msg_id: v2::MessageId,
}

impl V2SessionBridge {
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

    pub(crate) fn send_v1_update(
        &self,
        session_id: &str,
        update: v1::SessionUpdate,
    ) -> acp::Result<()> {
        let v2_sid = v2::SessionId::new(session_id.to_owned());
        let v2_update = match update {
            v1::SessionUpdate::AgentMessageChunk(chunk) => {
                let block: v2::ContentBlock = convert_via_json(&chunk.content)?;
                v2::SessionUpdate::AgentMessageChunk(v2::ContentChunk::new(
                    block,
                    self.agent_msg_id.clone(),
                ))
            }
            v1::SessionUpdate::AgentThoughtChunk(chunk) => {
                let block: v2::ContentBlock = convert_via_json(&chunk.content)?;
                v2::SessionUpdate::AgentThoughtChunk(v2::ContentChunk::new(
                    block,
                    self.thought_msg_id.clone(),
                ))
            }
            v1::SessionUpdate::ToolCall(tc) => {
                // ACP v2 unifies tool call creation and updates as `ToolCallUpdate` upserts.
                let v2_upd: v2::ToolCallUpdate = convert_via_json(&tc)?;
                v2::SessionUpdate::ToolCallUpdate(v2_upd)
            }
            v1::SessionUpdate::ToolCallUpdate(upd) => {
                let v2_upd: v2::ToolCallUpdate = convert_via_json(&upd)?;
                v2::SessionUpdate::ToolCallUpdate(v2_upd)
            }
            v1::SessionUpdate::Plan(plan) => {
                let entries: Vec<v2::PlanEntry> = plan
                    .entries
                    .iter()
                    .filter_map(|e| convert_via_json(e).ok())
                    .collect();
                let v2_plan = v2::PlanUpdate::new(v2::PlanUpdateContent::Items(
                    v2::PlanItems::new(v2::PlanId::new("default"), entries),
                ));
                v2::SessionUpdate::PlanUpdate(v2_plan)
            }
            v1::SessionUpdate::ConfigOptionUpdate(cfg) => {
                let v2_cfg: v2::ConfigOptionUpdate = convert_via_json(&cfg)?;
                v2::SessionUpdate::ConfigOptionUpdate(v2_cfg)
            }
            other => {
                // Best-effort JSON conversion for any other compatible SessionUpdate variant.
                convert_via_json(&other)?
            }
        };

        self.connection
            .send_notification(v2::UpdateSessionNotification::new(v2_sid, v2_update))
    }

    pub(crate) async fn request_permission_v1(
        &self,
        req: v1::RequestPermissionRequest,
    ) -> acp::Result<v1::RequestPermissionResponse> {
        let session_id = req.session_id.0.to_string();
        let bg = self.tracker.background_items(&session_id);
        let _ = self.emit_state(
            &session_id,
            v2::StateUpdate::RequiresAction(v2::RequiresActionStateUpdate::new().background(bg)),
        );

        let v2_req = permission_req_v1_to_v2(&req)?;
        let v2_resp = self.connection.send_request(v2_req).block_task().await;

        let bg_after = self.tracker.background_items(&session_id);
        let _ = self.emit_state(
            &session_id,
            v2::StateUpdate::Running(v2::RunningStateUpdate::new().background(bg_after)),
        );

        let v2_resp = v2_resp?;
        Ok(permission_resp_v2_to_v1(&v2_resp))
    }

    pub(crate) fn register_background_work(
        &self,
        session_id: &str,
        item: v2::BackgroundWork,
    ) -> acp::Result<()> {
        let bg = self.tracker.register_background(session_id, item);
        let current = self.tracker.snapshot(session_id).unwrap_or_default();
        self.emit_snapshot_state(session_id, &current, bg)
    }

    pub(crate) fn send_v2_subagent_update(
        &self,
        parent_session_id: &str,
        update: v2::SubagentUpdate,
    ) -> acp::Result<()> {
        self.connection
            .send_notification(v2::UpdateSessionNotification::new(
                v2::SessionId::new(parent_session_id.to_owned()),
                v2::SessionUpdate::SubagentUpdate(update),
            ))
    }

    pub(crate) fn upsert_other_background_work(
        &self,
        session_id: &str,
        kind: &str,
        item: Option<v2::BackgroundWork>,
    ) -> acp::Result<()> {
        let bg = self.tracker.upsert_other_background(session_id, kind, item);
        let current = self.tracker.snapshot(session_id).unwrap_or_default();
        self.emit_snapshot_state(session_id, &current, bg)
    }

    pub(crate) fn notify_foreground_running(&self, session_id: &str) -> acp::Result<()> {
        let bg = self.tracker.background_items(session_id);
        self.emit_state(
            session_id,
            v2::StateUpdate::Running(v2::RunningStateUpdate::new().background(bg)),
        )
    }

    pub(crate) fn notify_foreground_idle(
        &self,
        session_id: &str,
        stop_reason: Option<v2::StopReason>,
    ) -> acp::Result<()> {
        let bg = self.tracker.background_items(session_id);
        self.emit_state(
            session_id,
            v2::StateUpdate::Idle(
                v2::IdleStateUpdate::new()
                    .stop_reason(stop_reason)
                    .background(bg),
            ),
        )
    }

    pub(crate) fn complete_background_work(
        &self,
        session_id: &str,
        item: &v2::BackgroundWork,
    ) -> acp::Result<()> {
        let bg = self.tracker.complete_background(session_id, item);
        let current = self.tracker.snapshot(session_id).unwrap_or_default();
        self.emit_snapshot_state(session_id, &current, bg)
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

pub(crate) fn convert_via_json<S: serde::Serialize, D: serde::de::DeserializeOwned>(
    src: &S,
) -> acp::Result<D> {
    let val = serde_json::to_value(src)
        .map_err(|e| acp::Error::internal_error().data(format!("v1/v2 serialize error: {e}")))?;
    serde_json::from_value(val)
        .map_err(|e| acp::Error::internal_error().data(format!("v1/v2 deserialize error: {e}")))
}

/// Convert a v1 `RequestPermissionRequest` to ACP v2 (`title` + `subject`).
pub fn permission_req_v1_to_v2(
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
        .map(convert_via_json)
        .collect::<acp::Result<Vec<_>>>()?;
    let mut out = v2::RequestPermissionRequest::new(
        v2::SessionId::new(req.session_id.0.to_string()),
        title,
        options,
    );
    if let Ok(v2_tc) = convert_via_json::<v1::ToolCallUpdate, v2::ToolCallUpdate>(&req.tool_call) {
        out = out.subject(v2::RequestPermissionSubject::from(v2_tc));
    }
    Ok(out)
}

/// Convert a v2 `RequestPermissionRequest` to v1 so shared [`crate::PermissionPolicy`]
/// implementations work identically across v1 and v2 clients.
pub fn permission_req_v2_to_v1(
    req: &v2::RequestPermissionRequest,
) -> acp::Result<v1::RequestPermissionRequest> {
    let options: Vec<v1::PermissionOption> = req
        .options
        .iter()
        .map(convert_via_json)
        .collect::<acp::Result<Vec<_>>>()?;

    let tool_call = match &req.subject {
        Some(v2::RequestPermissionSubject::ToolCall(subj)) => {
            convert_via_json::<v2::ToolCallUpdate, v1::ToolCallUpdate>(&subj.tool_call)
                .unwrap_or_else(|_| {
                    v1::ToolCallUpdate::new(
                        v1::ToolCallId::new("v2-permission"),
                        v1::ToolCallUpdateFields::new().title(req.title.clone()),
                    )
                })
        }
        Some(v2::RequestPermissionSubject::Command(_)) => v1::ToolCallUpdate::new(
            v1::ToolCallId::new("v2-command"),
            v1::ToolCallUpdateFields::new()
                .title(req.title.clone())
                .kind(v1::ToolKind::Execute),
        ),
        _ => v1::ToolCallUpdate::new(
            v1::ToolCallId::new("v2-permission"),
            v1::ToolCallUpdateFields::new().title(req.title.clone()),
        ),
    };

    Ok(v1::RequestPermissionRequest::new(
        v1::SessionId::new(req.session_id.0.to_string()),
        tool_call,
        options,
    ))
}

/// Convert a v1 `RequestPermissionResponse` to v2.
#[must_use]
pub fn permission_resp_v1_to_v2(
    resp: &v1::RequestPermissionResponse,
) -> v2::RequestPermissionResponse {
    match &resp.outcome {
        v1::RequestPermissionOutcome::Selected(sel) => v2::RequestPermissionResponse::new(
            v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
                v2::PermissionOptionId::new(sel.option_id.0.to_string()),
            )),
        ),
        _ => v2::RequestPermissionResponse::new(v2::CancelledPermissionOutcome::new().into()),
    }
}

/// Convert a v2 `RequestPermissionResponse` to v1.
#[must_use]
pub fn permission_resp_v2_to_v1(
    resp: &v2::RequestPermissionResponse,
) -> v1::RequestPermissionResponse {
    match &resp.outcome {
        v2::RequestPermissionOutcome::Selected(sel) => v1::RequestPermissionResponse::new(
            v1::RequestPermissionOutcome::Selected(v1::SelectedPermissionOutcome::new(
                v1::PermissionOptionId::new(sel.option_id.0.to_string()),
            )),
        ),
        _ => v1::RequestPermissionResponse::new(v1::RequestPermissionOutcome::Cancelled),
    }
}

#[derive(Debug, Clone)]
struct V2SessionMeta {
    cwd: PathBuf,
    active: bool,
}

/// Bridges any [`AgentBackend`] into an **ACP v2** [`ConnectTo<Client>`] component
/// with non-blocking prompt acceptance, session listing/resume/close, and
/// independent background-work state snapshots.
pub struct BackendAgentV2<B: AgentBackend> {
    backend: Arc<B>,
    tracker: BackgroundWorkTracker,
    sessions: Arc<Mutex<HashMap<String, V2SessionMeta>>>,
    seq: Arc<AtomicU64>,
}

impl<B: AgentBackend> Clone for BackendAgentV2<B> {
    fn clone(&self) -> Self {
        Self {
            backend: Arc::clone(&self.backend),
            tracker: self.tracker.clone(),
            sessions: Arc::clone(&self.sessions),
            seq: Arc::clone(&self.seq),
        }
    }
}

impl<B: AgentBackend> BackendAgentV2<B> {
    #[must_use]
    pub fn new(backend: B) -> Self {
        Self::from_arc(Arc::new(backend))
    }

    #[must_use]
    pub fn from_arc(backend: Arc<B>) -> Self {
        Self {
            backend,
            tracker: BackgroundWorkTracker::new(),
            sessions: Arc::new(Mutex::new(HashMap::new())),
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
}

impl<B: AgentBackend> ConnectTo<Client> for BackendAgentV2<B> {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        let name = self.backend.info().name;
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
                    let v1_init_req = v1::InitializeRequest::new(acp::schema::ProtocolVersion::V1);
                    let _ = this_init.backend.initialize(v1_init_req).await?;
                    let info = this_init.backend.info();
                    let v2_info = v2::Implementation::new(info.name, info.version)
                        .title(info.title);
                    let mut v2_caps =
                        v2::AgentCapabilities::new().session(v2::SessionCapabilities::new());
                    if let Some(meta) = this_init.backend.capabilities_meta() {
                        v2_caps = v2_caps.meta(meta);
                    }
                    let resp = v2::InitializeResponse::new(req.protocol_version, v2_info)
                        .capabilities(v2_caps);
                    responder.respond(resp)
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::NewSessionRequest,
                            responder: Responder<v2::NewSessionResponse>,
                            cx: ConnectionTo<Client>| {
                    let cwd = req.cwd.0.clone();
                    let v1_mcp: Vec<v1::McpServer> = req
                        .mcp_servers
                        .iter()
                        .filter_map(|s| convert_via_json(s).ok())
                        .collect();
                    let v1_req = v1::NewSessionRequest::new(cwd.clone()).mcp_servers(v1_mcp);
                    let bridge = Arc::new(V2SessionBridge::new(
                        cx.clone(),
                        this_new.tracker.clone(),
                        this_new.next_seq(),
                    ));
                    let session_cx = SessionContext::from_v2(bridge);
                    let v1_resp = this_new.backend.new_session(v1_req, session_cx).await?;
                    let sid = v1_resp.session_id.0.to_string();

                    if let Ok(mut map) = this_new.sessions.lock() {
                        map.insert(sid.clone(), V2SessionMeta { cwd, active: true });
                    }

                    let v2_sid = v2::SessionId::new(sid.clone());
                    responder.respond(v2::NewSessionResponse::new(v2_sid.clone()))?;

                    if let Some(opts) = v1_resp.config_options
                        && !opts.is_empty()
                    {
                        let v2_opts: Vec<v2::SessionConfigOption> = opts
                            .iter()
                            .filter_map(|o| convert_via_json(o).ok())
                            .collect();
                        if !v2_opts.is_empty() {
                            let _ = cx.send_notification(v2::UpdateSessionNotification::new(
                                v2_sid.clone(),
                                v2::SessionUpdate::ConfigOptionUpdate(
                                    v2::ConfigOptionUpdate::new(v2_opts),
                                ),
                            ));
                        }
                    }

                    let idle = v2::StateUpdate::Idle(
                        v2::IdleStateUpdate::new().background(Vec::new()),
                    );
                    this_new.tracker.apply_state_update(&sid, &idle);
                    cx.send_notification(v2::UpdateSessionNotification::new(
                        v2_sid,
                        v2::SessionUpdate::StateUpdate(idle),
                    ))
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
                                        && req
                                            .cwd
                                            .as_ref()
                                            .is_none_or(|cwd| cwd.0 == meta.cwd)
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
                    let sid = req.session_id.0.to_string();
                    let cwd = req.cwd.0.clone();
                    let v1_mcp: Vec<v1::McpServer> = req
                        .mcp_servers
                        .iter()
                        .filter_map(|s| convert_via_json(s).ok())
                        .collect();
                    let v1_req = v1::LoadSessionRequest::new(
                        v1::SessionId::new(sid.clone()),
                        cwd.clone(),
                    )
                    .mcp_servers(v1_mcp);

                    let bridge = Arc::new(V2SessionBridge::new(
                        cx.clone(),
                        this_resume.tracker.clone(),
                        this_resume.next_seq(),
                    ));
                    let _ = this_resume
                        .backend
                        .load_session(v1_req, SessionContext::from_v2(bridge))
                        .await?;

                    if let Ok(mut map) = this_resume.sessions.lock() {
                        map.insert(sid.clone(), V2SessionMeta { cwd, active: true });
                    }

                    let bg = this_resume.tracker.background_items(&sid);
                    let idle = v2::StateUpdate::Idle(v2::IdleStateUpdate::new().background(bg));
                    this_resume.tracker.apply_state_update(&sid, &idle);
                    cx.send_notification(v2::UpdateSessionNotification::new(
                        req.session_id,
                        v2::SessionUpdate::StateUpdate(idle),
                    ))?;

                    responder.respond(v2::ResumeSessionResponse::new())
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
                        .cancel(v1::CancelNotification::new(v1::SessionId::new(sid)))
                        .await;
                    responder.respond(v2::CloseSessionResponse::new())
                },
                acp::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: v2::PromptRequest,
                            responder: Responder<v2::PromptResponse>,
                            cx: ConnectionTo<Client>| {
                    let sid = req.session_id.0.to_string();
                    let turn_seq = this_prompt.next_seq();
                    let user_msg_id = v2::MessageId::new(format!("user-msg-{turn_seq}"));

                    // ACP v2: acknowledge prompt acceptance immediately!
                    responder.respond(v2::PromptResponse::new(user_msg_id.clone()))?;

                    let v1_blocks: Vec<v1::ContentBlock> = req
                        .prompt
                        .iter()
                        .filter_map(|b| convert_via_json(b).ok())
                        .collect();

                    let bridge = Arc::new(V2SessionBridge::new(
                        cx.clone(),
                        this_prompt.tracker.clone(),
                        turn_seq,
                    ));
                    let backend = Arc::clone(&this_prompt.backend);
                    let tracker = this_prompt.tracker.clone();
                    let v2_sid = req.session_id.clone();

                    let spawn_cx = cx.clone();
                    cx.spawn(async move {
                        let bg = tracker.background_items(&sid);
                        let running = v2::StateUpdate::Running(
                            v2::RunningStateUpdate::new().background(bg),
                        );
                        tracker.apply_state_update(&sid, &running);
                        let _ = spawn_cx.send_notification(v2::UpdateSessionNotification::new(
                            v2_sid.clone(),
                            v2::SessionUpdate::StateUpdate(running),
                        ));

                        let v1_req = v1::PromptRequest::new(
                            v1::SessionId::new(sid.clone()),
                            v1_blocks,
                        );
                        let outcome = backend
                            .prompt(v1_req, SessionContext::from_v2(bridge))
                            .await;

                        let stop_reason = match outcome {
                            Ok(resp) => convert_via_json::<v1::StopReason, v2::StopReason>(
                                &resp.stop_reason,
                            )
                            .unwrap_or(v2::StopReason::EndTurn),
                            Err(err) => {
                                warn!(%err, session_id = %sid, "ACP v2 prompt execution error");
                                v2::StopReason::Refusal
                            }
                        };

                        let remaining_bg = tracker.background_items(&sid);
                        let idle = v2::StateUpdate::Idle(
                            v2::IdleStateUpdate::new()
                                .stop_reason(stop_reason)
                                .background(remaining_bg),
                        );
                        tracker.apply_state_update(&sid, &idle);
                        let _ = spawn_cx.send_notification(v2::UpdateSessionNotification::new(
                            v2_sid,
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
                    let v1_val = match req.value {
                        v2::SessionConfigOptionValue::Boolean { value } => {
                            v1::SessionConfigOptionValue::boolean(value)
                        }
                        v2::SessionConfigOptionValue::Id { value } => {
                            v1::SessionConfigOptionValue::value_id(value.0.to_string())
                        }
                        _ => {
                            return responder.respond_with_error(
                                acp::Error::invalid_params().data("unsupported config option value"),
                            );
                        }
                    };
                    let v1_req = v1::SetSessionConfigOptionRequest::new(
                        v1::SessionId::new(req.session_id.0.to_string()),
                        v1::SessionConfigId::new(req.config_id.0.to_string()),
                        v1_val,
                    );
                    let bridge = Arc::new(V2SessionBridge::new(
                        cx,
                        this_config.tracker.clone(),
                        this_config.next_seq(),
                    ));
                    let v1_resp = this_config
                        .backend
                        .set_config_option(v1_req, SessionContext::from_v2(bridge))
                        .await?;
                    let v2_opts: Vec<v2::SessionConfigOption> = v1_resp
                        .config_options
                        .iter()
                        .filter_map(|o| convert_via_json(o).ok())
                        .collect();
                    responder.respond(v2::SetSessionConfigOptionResponse::new(v2_opts))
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
                    let bridge = Arc::new(V2SessionBridge::new(
                        cx,
                        this_ext.tracker.clone(),
                        this_ext.next_seq(),
                    ));
                    let res = this_ext
                        .backend
                        .ext_request(&req.method, req.params, SessionContext::from_v2(bridge))
                        .await;
                    responder.respond_with_result(res)
                },
                acp::on_receive_request!(),
            )
            .on_receive_notification(
                async move |notif: v2::CancelSessionNotification, cx: ConnectionTo<Client>| {
                    let backend = Arc::clone(&this_cancel.backend);
                    let sid = notif.session_id.0.to_string();
                    cx.spawn(async move {
                        let _ = backend
                            .cancel(v1::CancelNotification::new(v1::SessionId::new(sid)))
                            .await;
                        Ok(())
                    })
                },
                acp::on_receive_notification!(),
            )
            .connect_to(client)
            .await
    }
}

/// Dual-protocol ACP agent serving **both ACP v1 and ACP v2** automatically
/// via [`AgentProtocolRouter`] based on the client's negotiated `initialize` version.
pub struct DualProtocolAgent<B: AgentBackend> {
    backend: Arc<B>,
}

impl<B: AgentBackend> Clone for DualProtocolAgent<B> {
    fn clone(&self) -> Self {
        Self {
            backend: Arc::clone(&self.backend),
        }
    }
}

impl<B: AgentBackend> DualProtocolAgent<B> {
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

impl<B: AgentBackend> ConnectTo<Client> for DualProtocolAgent<B> {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        AgentProtocolRouter::new()
            .with_v1(BackendAgent::from_arc(Arc::clone(&self.backend)))
            .with_v2(BackendAgentV2::from_arc(self.backend))
            .connect_to(client)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_foreground_and_background_work_independently() {
        let tracker = BackgroundWorkTracker::new();
        let bg_tool = v2::BackgroundWork::ToolCall(v2::BackgroundToolCall::new(
            v2::ToolCallId::new("bg-1"),
        ));

        tracker.apply_state_update(
            "s1",
            &v2::StateUpdate::Running(
                v2::RunningStateUpdate::new().background(vec![bg_tool.clone()]),
            ),
        );
        let snap = tracker.snapshot("s1").expect("snapshot");
        assert!(!snap.is_idle());
        assert_eq!(snap.active_background_count(), 1);

        // Foreground finishes while background task keeps running!
        tracker.apply_state_update(
            "s1",
            &v2::StateUpdate::Idle(
                v2::IdleStateUpdate::new()
                    .stop_reason(v2::StopReason::EndTurn)
                    .background(vec![bg_tool.clone()]),
            ),
        );
        let snap = tracker.snapshot("s1").expect("snapshot");
        assert!(snap.is_idle());
        assert!(snap.has_background_work());
        assert_eq!(snap.stop_reason, Some(v2::StopReason::EndTurn));

        // Background task completes
        let remaining = tracker.complete_background("s1", &bg_tool);
        assert!(remaining.is_empty());
    }
}
