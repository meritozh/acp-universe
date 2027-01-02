use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use acp_core::acp;
use acp_core::schema as v2;
use acp_core::{
    AgentBackend, AutoApprovePolicy, AutoRejectPolicy, BackendAgent, ForegroundState,
    HarnessConfig, McpInjectingAgent, MemoryTrafficSink, PermissionDecision, RecordingAgent,
    ReplayAgent, SessionContext, TrafficDirection, interpret_permission_response,
    load_jsonl_records, parse_mcp_servers, standard_permission_options,
};
use acp_router::{
    ClaudeAgent, ClientEvent, ClientOptions, CodexAgent, UniverseClient, one_shot_prompt,
};
use async_trait::async_trait;
use tokio::sync::Notify;

async fn terminal_stop(
    events: &mut tokio::sync::mpsc::UnboundedReceiver<ClientEvent>,
    sid: &v2::SessionId,
) -> Option<v2::StopReason> {
    let mut active = false;
    while let Some(ev) = events.recv().await {
        if let ClientEvent::StateChanged {
            session_id,
            snapshot,
        } = ev
            && session_id == *sid
        {
            if !snapshot.is_idle() {
                active = true;
            } else if active {
                return snapshot.stop_reason;
            }
        }
    }
    None
}

struct MockBackend {
    form_result: std::sync::OnceLock<acp::Result<v2::CreateElicitationResponse>>,
    supports_form: std::sync::OnceLock<bool>,
    cancel_notify: Arc<Notify>,
    was_cancelled: Arc<AtomicBool>,
}

impl MockBackend {
    fn new() -> Self {
        Self {
            form_result: Default::default(),
            supports_form: Default::default(),
            cancel_notify: Arc::new(Notify::new()),
            was_cancelled: Arc::new(AtomicBool::new(false)),
        }
    }
}

#[async_trait]
impl AgentBackend for MockBackend {
    fn info(&self) -> v2::Implementation {
        v2::Implementation::new("mock-acp-agent", "0.1.0")
    }

    async fn new_session(
        &self,
        _req: v2::NewSessionRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::NewSessionResponse> {
        self.supports_form
            .get_or_init(|| cx.supports_form_elicitation());
        Ok(v2::NewSessionResponse::new(v2::SessionId::new(
            "mock-sess-1",
        )))
    }

    async fn resume_session(
        &self,
        _req: v2::ResumeSessionRequest,
        _cx: SessionContext,
    ) -> acp::Result<v2::ResumeSessionResponse> {
        Ok(v2::ResumeSessionResponse::new())
    }

    async fn set_config_option(
        &self,
        _req: v2::SetSessionConfigOptionRequest,
        _cx: SessionContext,
    ) -> acp::Result<v2::SetSessionConfigOptionResponse> {
        Ok(v2::SetSessionConfigOptionResponse::new(Vec::new()))
    }

    async fn cancel(&self, _notif: v2::CancelSessionNotification) -> acp::Result<()> {
        self.was_cancelled.store(true, Ordering::SeqCst);
        self.cancel_notify.notify_waiters();
        Ok(())
    }

    async fn prompt(
        &self,
        req: v2::PromptRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::StopReason> {
        let prompt_text = acp_core::flatten_content_blocks(&req.prompt);
        if let Some(json) = prompt_text.strip_prefix("ELICIT ") {
            let form = serde_json::from_str(json).unwrap();
            self.form_result
                .set(cx.create_elicitation(form).await)
                .unwrap();
            return Ok(v2::StopReason::EndTurn);
        }
        if prompt_text == "WAIT_CANCEL" {
            self.cancel_notify.notified().await;
            return Ok(v2::StopReason::Cancelled);
        }

        let sid = req.session_id.clone();
        cx.send_thought_chunk(&sid, "thinking...")?;

        let start_tc = v2::ToolCallUpdate::new(v2::ToolCallId::new("tc-1"))
            .title("Run echo")
            .name("Bash")
            .kind(v2::ToolKind::Execute)
            .status(v2::ToolCallStatus::InProgress);
        cx.send_tool_call_update(&sid, start_tc.clone())?;

        let options = standard_permission_options();
        let perm_req = v2::RequestPermissionRequest::new(sid.clone(), "Run echo", options.clone())
            .subject(v2::RequestPermissionSubject::from(start_tc));
        let perm_resp = cx.request_permission(perm_req).await?;

        let decision = interpret_permission_response(&perm_resp, &options);
        let allowed = matches!(
            decision,
            PermissionDecision::AllowOnce | PermissionDecision::AllowAlways
        );

        cx.send_tool_call_update(
            &sid,
            v2::ToolCallUpdate::new(v2::ToolCallId::new("tc-1")).status(if allowed {
                v2::ToolCallStatus::Completed
            } else {
                v2::ToolCallStatus::Failed
            }),
        )?;

        cx.send_text_chunk(
            &sid,
            if allowed {
                format!("approved:{prompt_text}")
            } else {
                format!("rejected:{prompt_text}")
            },
        )?;

        Ok(v2::StopReason::EndTurn)
    }
}

#[tokio::test]
async fn session_context_requires_explicit_form_support() {
    for (elicitation, expected) in [
        (None, false),
        (Some(v2::ElicitationCapabilities::new()), false),
        (
            Some(v2::ElicitationCapabilities::new().form(v2::ElicitationFormCapabilities::new())),
            true,
        ),
    ] {
        let backend = Arc::new(MockBackend::new());
        acp::Client
            .v2()
            .connect_with(
                BackendAgent::from_arc(backend.clone()),
                async move |cx: acp::v2::ConnectionTo<acp::Agent>| {
                    let init = v2::InitializeRequest::new(
                        acp::schema::ProtocolVersion::V2,
                        v2::Implementation::new("test", "1"),
                    )
                    .capabilities(v2::ClientCapabilities::new().elicitation(elicitation));
                    let _ = cx.send_initialize(init).block_task().await?;
                    cx.send_request(v2::NewSessionRequest::new(PathBuf::from("/tmp")))
                        .block_task()
                        .await?;
                    Ok(())
                },
            )
            .await
            .unwrap();
        assert_eq!(backend.supports_form.get(), Some(&expected));
    }
}

#[derive(Default)]
struct FormProbe {
    requests: std::sync::Mutex<Vec<serde_json::Value>>,
    replies: std::sync::Mutex<std::collections::VecDeque<serde_json::Value>>,
}

impl FormProbe {
    fn new(replies: impl IntoIterator<Item = serde_json::Value>) -> Arc<Self> {
        Arc::new(Self {
            replies: std::sync::Mutex::new(replies.into_iter().collect()),
            ..Self::default()
        })
    }
}

#[async_trait]
impl acp_router::ElicitationHandler for FormProbe {
    async fn respond(&self, req: &v2::CreateElicitationRequest) -> v2::CreateElicitationResponse {
        self.requests.lock().unwrap().push(serde_json::json!(req));
        serde_json::from_value(
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected form"),
        )
        .unwrap()
    }
}

fn mock_form() -> serde_json::Value {
    serde_json::json!({"mode":"form","sessionId":"mock-sess-1","message":"Name?",
        "requestedSchema":{"type":"object","properties":{"name":{"type":"string"}}}})
}

#[tokio::test]
async fn form_actions_round_trip_through_foreground_state() {
    use serde_json::json;
    for reply in [
        json!({"action":"accept","content":{"name":"Ada"}}),
        json!({"action":"decline"}),
        json!({"action":"cancel"}),
    ] {
        let backend = Arc::new(MockBackend::new());
        let probe = FormProbe::new([reply.clone()]);
        let (client, mut events) = UniverseClient::connect(
            BackendAgent::from_arc(backend.clone()),
            ClientOptions::new().with_elicitation_handler(probe.clone()),
        )
        .await
        .unwrap();
        let sid = client.new_session("/tmp", vec![]).await.unwrap();
        client
            .send_prompt_text(sid, format!("ELICIT {}", mock_form()))
            .await
            .unwrap();
        let mut states = vec![];
        while let Some(event) = events.recv().await {
            if let ClientEvent::StateChanged { snapshot, .. } = event {
                let done = snapshot.is_idle() && !states.is_empty();
                if !snapshot.is_idle() || done {
                    states.push(snapshot.foreground);
                }
                if done {
                    break;
                }
            }
        }
        assert_eq!(
            states,
            [
                ForegroundState::Running,
                ForegroundState::RequiresAction,
                ForegroundState::Running,
                ForegroundState::Idle
            ]
        );
        assert_eq!(probe.requests.lock().unwrap()[0]["message"], "Name?");
        assert_eq!(
            json!(backend.form_result.get().unwrap().as_ref().unwrap()),
            reply
        );
        client.close().await.unwrap();
    }
}

#[tokio::test]
async fn unsupported_or_invalid_elicitations_do_not_reach_the_wire() {
    use serde_json::json;
    let mut request_scoped = mock_form();
    request_scoped.as_object_mut().unwrap().remove("sessionId");
    request_scoped["requestId"] = json!(7);
    for (req, code) in [
        (mock_form(), acp::ErrorCode::METHOD_NOT_FOUND),
        (request_scoped, acp::ErrorCode::INVALID_PARAMS),
        (
            json!({"mode":"url","sessionId":"mock-sess-1","message":"Go","url":"https://example.com","elicitationId":"e"}),
            acp::ErrorCode::INVALID_PARAMS,
        ),
        (
            json!({"mode":"_future","sessionId":"mock-sess-1","message":"?"}),
            acp::ErrorCode::INVALID_PARAMS,
        ),
    ] {
        let backend = Arc::new(MockBackend::new());
        let sink = Arc::new(MemoryTrafficSink::new());
        let caps = v2::ClientCapabilities::new().elicitation(
            v2::ElicitationCapabilities::new().form(v2::ElicitationFormCapabilities::new()),
        );
        one_shot_prompt(
            RecordingAgent::new(BackendAgent::from_arc(backend.clone()), sink.clone()),
            "/tmp",
            format!("ELICIT {req}"),
            ClientOptions::new().with_client_capabilities(caps),
        )
        .await
        .unwrap();
        assert_eq!(backend.supports_form.get(), Some(&false));
        assert_eq!(
            backend
                .form_result
                .get()
                .unwrap()
                .as_ref()
                .unwrap_err()
                .code,
            code
        );
        assert!(
            !sink
                .snapshot()
                .iter()
                .any(|r| r.message["method"] == "elicitation/create"
                    || r.message["params"]["update"]["state"] == "requires_action")
        );
    }
}

#[tokio::test]
async fn in_process_conformance_approve_and_reject() {
    // 1. AutoApprovePolicy path
    let res = one_shot_prompt(
        BackendAgent::new(MockBackend::new()),
        PathBuf::from("/tmp"),
        "ping",
        ClientOptions::new().with_permission_policy(Arc::new(AutoApprovePolicy)),
    )
    .await
    .expect("one_shot_prompt approve failed");

    assert_eq!(res.text, "approved:ping");
    assert_eq!(res.thoughts, "thinking...");
    assert_eq!(res.tool_calls.len(), 2);
    assert_eq!(
        res.tool_calls[1].status.value(),
        Some(&v2::ToolCallStatus::Completed)
    );
    assert_eq!(res.stop_reason, Some(v2::StopReason::EndTurn));

    // 2. AutoRejectPolicy path
    let res = one_shot_prompt(
        BackendAgent::new(MockBackend::new()),
        PathBuf::from("/tmp"),
        "ping",
        ClientOptions::new().with_permission_policy(Arc::new(AutoRejectPolicy)),
    )
    .await
    .expect("one_shot_prompt reject failed");

    assert_eq!(res.text, "rejected:ping");
    assert_eq!(res.stop_reason, Some(v2::StopReason::EndTurn));
}

#[tokio::test]
async fn in_process_conformance_cancel_and_session_ops() {
    let (client, mut events) =
        UniverseClient::connect(BackendAgent::new(MockBackend::new()), ClientOptions::new())
            .await
            .expect("connect failed");

    let sid = client
        .new_session("/tmp", Vec::new())
        .await
        .expect("new_session");
    client
        .resume_session(sid.clone(), "/tmp", Vec::new())
        .await
        .expect("resume_session");
    client
        .set_config_option(sid.clone(), "mode", "plan")
        .await
        .expect("set_config_option");

    client
        .send_prompt_text(sid.clone(), "WAIT_CANCEL")
        .await
        .expect("prompt accept");

    let sid_clone = sid.clone();
    let cancel_fut = async {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        client.cancel_session(sid_clone).await.expect("cancel");
    };

    // Wait for the terminal idle state reporting cancellation.
    let mut cancelled = false;
    let collect_fut = async {
        while let Some(ev) = events.recv().await {
            if let ClientEvent::StateChanged {
                session_id,
                snapshot,
            } = ev
                && session_id == sid
                && snapshot.is_idle()
                && snapshot.stop_reason == Some(v2::StopReason::Cancelled)
            {
                cancelled = true;
                break;
            }
        }
    };

    tokio::join!(collect_fut, cancel_fut);
    assert!(cancelled, "expected idle/cancelled state after cancel");
    client.close().await.expect("close");
}

fn write_executable_script(name: &str, body: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("acp-universe-test-{}-{}", std::process::id(), name));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let path = dir.join(name);
    std::fs::write(&path, body).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod +x");
    path
}

#[derive(Default)]
struct PermissionProbe(std::sync::Mutex<Vec<serde_json::Value>>);

#[async_trait]
impl acp_core::PermissionPolicy for PermissionProbe {
    async fn decide(
        &self,
        request: &v2::RequestPermissionRequest,
    ) -> acp_core::schema::RequestPermissionResponse {
        use acp_core::schema::PermissionOptionKind::*;
        let mut seen = self.0.lock().unwrap();
        seen.push(serde_json::json!(request));
        match seen.len() {
            1 => acp_core::select_by_kind(request, &[AllowOnce]),
            2 => acp_core::select_by_kind(request, &[RejectOnce]),
            _ => acp_core::select_by_kind(request, &[]),
        }
    }
}

#[tokio::test]
async fn claude_ask_user_question_answers_or_falls_back_to_permission() {
    use serde_json::json;
    let bin = write_executable_script(
        "mock-claude-questions",
        r#"#!/usr/bin/env python3
import sys,json
def send(**msg):
    print(json.dumps(msg), flush=True)
init = json.loads(sys.stdin.readline())
send(type="control_response",response=dict(subtype="success",request_id=init["request_id"],response=dict(models=[])))
prompt = json.loads(sys.stdin.readline())["message"]["content"][0]["text"]
tool = dict(questions=[
    dict(question="Color?",header="Color",options=[dict(label="Red")]),
    dict(question="Parts?",multiSelect=True,options=[dict(label="A"),dict(label="B")]),
    dict(question="Why?",kind="text"),
    dict(question="How many?",kind="number",minimum=0,maximum=5),
    dict(question="Skipped?",kind="text")],metadata={"source":"fixture"})

def ask(i, data=tool):
    send(type="control_request",request_id=str(i),request=dict(subtype="can_use_tool",
         tool_name="AskUserQuestion",tool_use_id="tool-"+str(i),input=data))
    reply = json.loads(sys.stdin.readline())
    assert reply["type"] == "control_response" and reply["response"]["request_id"] == str(i)
    return reply["response"]["response"]

if prompt == "forms":
    answers = {"Color?":"Blue","Parts?":"A, B, C","Why?":"Reason","How many?":"0"}
    assert ask(1) == dict(behavior="allow",updatedInput=dict(tool,answers=answers))
    assert ask(2) == dict(behavior="deny",message="The user declined to answer",interrupt=False)
    for i in [3,4]:
        assert ask(i) == dict(behavior="deny",message="Cancelled by ACP client",interrupt=True)
    unknown = dict(questions=[dict(question="When?",kind="date")])
    assert ask(5,unknown) == dict(behavior="allow",updatedInput=unknown)
else:
    assert ask(1) == dict(behavior="allow",updatedInput=tool)
send(type="result",subtype="success",is_error=False,stop_reason="end_turn")
"#,
    );
    let probe = FormProbe::new([
        json!({"action":"accept","content":{
            "q0":"Red","q0_other":"Blue","q1":["A","B"],"q1_other":"C","q2":"Reason","q3":0
        }}),
        json!({"action":"decline"}),
        json!({"action":"cancel"}),
        json!({"action":"_future"}),
    ]);
    for (prompt, options, permission_id) in [
        ("default", ClientOptions::new(), "tool-1"),
        (
            "forms",
            ClientOptions::new().with_elicitation_handler(probe.clone()),
            "tool-5",
        ),
    ] {
        let agent = ClaudeAgent::from_harness_config(HarnessConfig::new().with_binary(&bin));
        let policy = Arc::new(PermissionProbe::default());
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            one_shot_prompt(
                agent,
                "/tmp",
                prompt,
                options.with_permission_policy(policy.clone()),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.stop_reason, Some(v2::StopReason::EndTurn));
        let seen = policy.0.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["subject"]["toolCall"]["toolCallId"], permission_id);
        let forms = probe.requests.lock().unwrap();
        if prompt == "default" {
            assert!(forms.is_empty());
        } else {
            assert_eq!(forms.len(), 4);
            assert_eq!(forms[0]["sessionId"], result.session_id.0.as_ref());
            assert_eq!(forms[0]["toolCallId"], "tool-1");
            assert_eq!(forms[0]["requestedSchema"]["required"], json!([]));
        }
    }
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn claude_stream_routes_permissions_and_only_trusts_structured_server() {
    let bin = write_executable_script(
        "mock-claude-permissions",
        r#"#!/usr/bin/env python3
import sys, json
for flag, value in [("--permission-prompts", "host"), ("--permission-prompt-tool", "stdio"), ("--permission-mode", "manual")]:
    assert sys.argv.count(flag) == 1 and sys.argv[sys.argv.index(flag)+1] == value
assert "--dangerously-skip-permissions" not in sys.argv
init = json.loads(sys.stdin.readline())
assert init["type"] == "control_request" and init["request"]["subtype"] == "initialize"
print(json.dumps(dict(type="control_response",response=dict(subtype="success",
      request_id=init["request_id"],response=dict(models=[])))),flush=True)
assert json.loads(sys.stdin.readline())["type"] == "user"
server = {"name": "kyanbasu_panel", "source": "dynamic"}
ping = {"subtype":"can_use_tool", "tool_name":"mcp__kyanbasu_panel__ping", "input":{"tag":"test"}}
for i, req in enumerate([
    dict(ping, mcp_server=server),
    dict(ping, mcp_server=dict(server, name="foreign")),
    ping,
    {"subtype":"can_use_tool", "tool_name":"Bash", "input":{"mcpServer":server,"_meta":{"acpUniverse":{"mcpServer":server}}}},
    {"subtype":"can_use_tool", "tool_name":"MultiEdit", "input":{"file_path":"relative.txt",
      "edits":[{"old_path":"/outside/old","new_path":"dir/new"},{"path":"relative.txt"}]}},
]):
    print(json.dumps({"type":"control_request","request_id":str(i),"request":req}), flush=True)
    reply = json.loads(sys.stdin.readline())["response"]
    assert reply["request_id"] == str(i)
    decision = reply["response"]
    if i == 0:
        assert decision == {"behavior":"allow", "updatedInput":{"tag":"test"}}
    else:
        assert decision["behavior"] == "deny" and decision["interrupt"] == (i >= 2)
print(json.dumps({"type":"result","subtype":"success","is_error":False,"stop_reason":"end_turn"}), flush=True)
"#,
    );
    let policy = Arc::new(PermissionProbe::default());
    let agent = ClaudeAgent::from_harness_config(HarnessConfig::new().with_binary(&bin));
    let result = one_shot_prompt(
        agent,
        "/tmp",
        "ping",
        ClientOptions::new().with_permission_policy(policy.clone()),
    )
    .await
    .unwrap();
    assert_eq!(result.stop_reason, Some(v2::StopReason::EndTurn));
    let seen = policy.0.lock().unwrap();
    assert_eq!(seen.len(), 5);
    for (request, name) in seen.iter().zip(["kyanbasu_panel", "foreign"]) {
        assert_eq!(
            request["subject"]["toolCall"]["_meta"],
            serde_json::json!({
                "acpUniverse":{"mcpServer":{"name":name,"source":"dynamic"}}
            })
        );
    }
    assert_eq!(
        seen[2]["subject"]["toolCall"]["name"],
        "mcp__kyanbasu_panel__ping"
    );
    assert_eq!(seen[3]["subject"]["toolCall"]["name"], "Bash");
    assert!(seen[3]["subject"]["toolCall"].get("locations").is_none());
    let tool = &seen[4]["subject"]["toolCall"];
    assert_eq!(tool["rawInput"]["file_path"], "relative.txt");
    assert_eq!(
        tool["locations"],
        serde_json::json!([
            {"path":"/tmp/relative.txt"}, {"path":"/outside/old"}, {"path":"/tmp/dir/new"}
        ])
    );
    for request in &seen[2..] {
        assert!(request["subject"]["toolCall"].get("_meta").is_none());
    }
    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

#[tokio::test]
async fn codex_new_session_rejects_conflicting_or_missing_permissions() {
    let bin = write_executable_script(
        "mock-codex-policy",
        r#"#!/usr/bin/env python3
import sys, json
for line in sys.stdin:
    req = json.loads(line)
    if req["method"] == "initialized": continue
    result = {}
    if req["method"] == "model/list": result = {"data":[]}
    elif req["method"] == "thread/start":
        result = {"thread":{"id":"T"}, "approvalPolicy":"on-request","approvalsReviewer":"user","sandbox":{"type":"readOnly"}}
        field = req["params"]["cwd"].split("/")[-1]
        if field == "approvalPolicy": result[field] = "never"
        elif field == "approvalsReviewer": result[field] = "auto_review"
        elif field == "sandbox": result[field] = {"type":"workspaceWrite"}
        else: del result[field.removeprefix("missing-")]
    print(json.dumps({"id":req["id"],"result":result}), flush=True)
"#,
    );
    let agent = CodexAgent::from_harness_config(
        HarnessConfig::new()
            .with_binary(&bin)
            .with_permission_mode(acp_core::PermissionMode::Plan),
    );
    let (client, _events) = UniverseClient::connect(agent, ClientOptions::new())
        .await
        .unwrap();
    for field in ["approvalPolicy", "approvalsReviewer", "sandbox"] {
        for prefix in ["", "missing-"] {
            let error = client
                .new_session(format!("/tmp/{prefix}{field}"), Vec::new())
                .await
                .unwrap_err();
            assert!(
                format!("{error:?}").contains(&format!("{field} mismatch")),
                "{error:?}"
            );
        }
    }
    client.close().await.unwrap();
    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

#[tokio::test]
async fn codex_strict_mcp_isolates_session_servers_and_checks_thread_inventory() {
    let bin = write_executable_script(
        "mock-codex-strict",
        r#"#!/usr/bin/env python3
import sys, json
if sys.argv[1:] == ["debug","models"]:
    print(json.dumps({"models":[{"slug":"astra","tool_mode":"code_mode_only","multi_agent_version":"v2"}]}))
    sys.exit(0)
flags = dict(arg.split("=",1) for arg in sys.argv if "=" in arg)
features = {sys.argv[i+1]:False for i,arg in enumerate(sys.argv) if arg=="--disable"}
features["unified_exec"]=json.loads(flags["features.unified_exec"])
for key in "apps plugins skill_mcp_dependency_install shell_tool unified_exec multi_agent multi_agent_v2 code_mode code_mode_only code_mode_host image_generation view_image sleep_tool".split():
    assert features[key] is False
assert flags["agents.enabled"]=="false" and flags["web_search"]=='"disabled"'
tools = {key:{"enabled":json.loads(flags["tools."+key+".enabled"])} for key in ("experimental_request_user_input","update_plan")}
path=json.loads(flags["model_catalog_json"])
model=json.load(open(path))["models"][0]
assert model["tool_mode"]=="direct" and model["multi_agent_version"]=="disabled"
for line in sys.stdin:
    req = json.loads(line)
    method, p = req["method"], req.get("params")
    if method == "initialized": continue
    result = {}
    if method == "initialize": result={"userAgent":"codex/99.0.0 (mock)"}
    if method == "config/read":
        assert p["includeLayers"]
        case = p["cwd"].split("/")[-1]
        assert tools["update_plan"]["enabled"] is False
        assert tools["experimental_request_user_input"]["enabled"] is (case == "forms")
        assert not any("default_mode_request_user_input" in arg for arg in sys.argv)
        name = "panel" if case == "collision" else "foreign"
        config={"features":dict(features),"agents":{"enabled":False},"web_search":"disabled",
                "model_catalog_json":path,"mcp_servers":{name:{"command":"foreign"}}}
        result={"config":config,"layers":[{"name":{"type":"sessionFlags"},"config":{"tools":tools}}]}
        if case == "managed":
            result["layers"].append({"name":{"type":"legacyManagedConfigTomlFromFile"},
                                      "config":{"tools":{"update_plan":{"enabled":True}}}})
        if case in ("plugins","multi_agent","view_image","code_mode"): config["features"][case]=True
        if case == "agents": del config["agents"]
        if case == "catalog": del config["model_catalog_json"]
        if case == "layer": result["layers"]=[]
    elif method == "model/list":
        result={"data":[{"model":"astra","multiAgentVersion":"disabled","description":model["description"] if case!="ignored" else "default"}]}
    elif method == "experimentalFeature/list":
        assert p["threadId"]==case
        effective=dict(features, unified_exec=True)
        if case == "effective": effective["multi_agent_v2"]=True
        if case == "absent": del effective["image_generation"]
        result={"data":[{"name":k,"enabled":v} for k,v in effective.items()],"nextCursor":None}
    elif method == "turn/start":
        print(json.dumps({"id":req["id"],"result":{"turn":{"id":"parent"}}}),flush=True)
        if case=="request":
            msg={"method":"item/fileChange/requestApproval","id":999,"params":{"threadId":"child","turnId":"other","itemId":"x"}}
        else:
            msg={"method":"thread/started","params":{"thread":{"id":"child"}}}
        print(json.dumps(msg),flush=True)
        interrupt=json.loads(sys.stdin.readline())
        assert interrupt["method"]=="turn/interrupt"
        assert interrupt["params"]=={"threadId":"child","turnId":"other" if case=="request" else ""}
        open(sys.argv[0]+"."+case,"w").close()
        print(json.dumps({"id":interrupt["id"],"result":{}}),flush=True)
        continue
    elif method == "thread/start":
        assert p["cwd"] == "/tmp/"+case
        assert p["config"]["mcp_servers"] == {"foreign":{"enabled":False},"panel":{"command":"/mock","args":[]}}
        result = {"model":"astra","thread":{"id":case}, "approvalPolicy":"on-request","approvalsReviewer":"user", "sandbox":{"type":"readOnly"}}
    elif method == "mcpServerStatus/list":
        assert p["threadId"] == case
        data = [{"name":"panel","runtimeStatus":"connected","tools":{"ping":{}}},
                {"name":"foreign","runtimeStatus":"disabled","tools":{}}]
        if case == "extra": data.append({"name":"other","runtimeStatus":"connected","tools":{"js":{}}})
        if case == "active": data[1]["runtimeStatus"] = "notStarted"
        if case == "tools": data[1]["tools"] = {"js":{}}
        if case == "missing": data.pop(0)
        if case == "plugin": data[0]["pluginId"] = "fake"
        result = {"data":data, "nextCursor":"more" if case == "partial" else None}
    print(json.dumps({"id":req["id"],"result":result}), flush=True)
"#,
    );
    let agent = || {
        CodexAgent::new(acp_router::CodexConfig {
            base: HarnessConfig::new()
                .with_binary(&bin)
                .with_permission_mode(acp_core::PermissionMode::Plan),
            strict_mcp_config: true,
            ..Default::default()
        })
    };
    let (client, _events) = UniverseClient::connect(agent(), ClientOptions::new())
        .await
        .unwrap();
    let servers = parse_mcp_servers(r#"{"mcpServers":{"panel":{"command":"/mock"}}}"#).unwrap();
    for case in [
        "extra",
        "active",
        "tools",
        "missing",
        "plugin",
        "partial",
        "collision",
        "plugins",
        "multi_agent",
        "view_image",
        "code_mode",
        "agents",
        "catalog",
        "layer",
        "managed",
        "ignored",
        "effective",
        "absent",
    ] {
        let error = client
            .new_session(format!("/tmp/{case}"), servers.clone())
            .await
            .unwrap_err();
        let reason = match case {
            "collision" => "name collision",
            "plugins" | "multi_agent" | "view_image" | "code_mode" | "agents" => {
                "features not disabled"
            }
            "layer" | "managed" | "catalog" => "direct tool configuration",
            "ignored" => "direct model catalog",
            "effective" => "unexpected thread feature",
            "absent" => "incomplete thread features",
            _ => "inventory mismatch",
        };
        assert!(format!("{error:?}").contains(reason), "{case}: {error:?}");
    }
    client
        .new_session("/tmp/ok", servers.clone())
        .await
        .unwrap();
    assert!(
        client
            .new_session("/tmp/another", Vec::new())
            .await
            .is_err()
    );
    client.close().await.unwrap();
    let (form_client, _events) = UniverseClient::connect(
        agent(),
        ClientOptions::new().with_elicitation_handler(Arc::new(FormProbe::default())),
    )
    .await
    .unwrap();
    form_client
        .new_session("/tmp/forms", servers.clone())
        .await
        .unwrap();
    form_client.close().await.unwrap();
    for case in ["request", "notification"] {
        let policy = Arc::new(PermissionProbe::default());
        let (client, mut events) = UniverseClient::connect(
            agent(),
            ClientOptions::new().with_permission_policy(policy.clone()),
        )
        .await
        .unwrap();
        let id = client
            .new_session(format!("/tmp/{case}"), servers.clone())
            .await
            .unwrap();
        for _ in 0..2 {
            let detail = match client.send_prompt_text(id.clone(), "test").await {
                Ok(_) => {
                    let stop = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        terminal_stop(&mut events, &id),
                    )
                    .await
                    .ok()
                    .flatten();
                    format!("{stop:?}")
                }
                Err(e) => format!("{e:?}"),
            };
            assert!(detail.contains("foreign thread"), "{detail}");
        }
        assert!(bin.with_extension(case).exists());
        assert!(policy.0.lock().unwrap().is_empty());
        client.close().await.unwrap();
    }
    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

// Drive one mock turn and let the fixture exercise Codex server requests.
fn codex_request_fixture(name: &str, requests: &str) -> PathBuf {
    let setup = r#"#!/usr/bin/env python3
import sys, json
def send(**msg):
    print(json.dumps(msg), flush=True)
def receive(id):
    reply = json.loads(sys.stdin.readline())
    assert reply["id"] == id, reply
    return reply

tid, turn = "thread", "turn"
for line in sys.stdin:
    req = json.loads(line)
    method = req["method"]
    if method == "initialize":
        send(id=req["id"], result={})
    elif method == "model/list":
        send(id=req["id"], result=dict(data=[]))
    elif method == "thread/start":
        send(id=req["id"], result=dict(thread=dict(id=tid),approvalPolicy="on-request",approvalsReviewer="user",sandbox=dict(type="readOnly")))
    elif method == "turn/start":
        send(id=req["id"], result={"turn":{"id":turn}})
        break
"#;
    let finish = r#"
send(method="turn/completed", params={"threadId":tid,"turn":{"id":turn,"status":"completed"}})
for line in sys.stdin: pass
"#;
    write_executable_script(name, &[setup, requests, finish].concat())
}

fn codex_plan_agent(bin: &std::path::Path) -> CodexAgent {
    CodexAgent::from_harness_config(
        HarnessConfig::new()
            .with_binary(bin)
            .with_permission_mode(acp_core::PermissionMode::Plan),
    )
}

#[tokio::test]
async fn codex_user_input_rejects_secrets_and_preserves_question_ids() {
    use serde_json::json;
    let bin = codex_request_fixture(
        "mock-codex-questions",
        r#"
qs = [dict(id="pick",header="Color",question="Which?",options=[dict(label="Red",description="Warm")]),
      dict(id="idea",header="Plan",question="How?",isOther=True,options=[dict(label="A",description="First")]),
      dict(id="note",header="Note",question="Notes?")]
def ask(i, **changes):
    params = dict(threadId=tid, turnId=turn, itemId="ask", questions=qs, isBlocking=True)
    send(id=i, method="item/tool/requestUserInput", params=dict(params, **changes))
    return receive(i)

assert ask(1, questions=qs+[dict(qs[0],isSecret=True)])["error"]["code"] == -32601
assert ask(2, questions=[])["error"]["code"] == -32601
assert ask(3, threadId="missing")["error"]["code"] == -32601
if req["params"]["input"][0]["text"] == "forms":
    assert ask(4)["result"] == {"answers":{"pick":{"answers":["Red"]},"idea":{"answers":["A","B"]},"note":{"answers":[]}}}
    for i in (5,6,7):
        assert ask(i)["result"] == {"answers":{}}
else:
    assert ask(4)["error"]["code"] == -32601
"#,
    );
    let probe = FormProbe::new([
        json!({"action":"accept","content":{"q0":"Red","q1":"A","q1_other":"B"}}),
        json!({"action":"decline"}),
        json!({"action":"cancel"}),
        json!({"action":"_unknown"}),
    ]);
    for (prompt, options) in [
        ("default", ClientOptions::new()),
        (
            "forms",
            ClientOptions::new().with_elicitation_handler(probe.clone()),
        ),
    ] {
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            one_shot_prompt(codex_plan_agent(&bin), "/tmp", prompt, options),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.stop_reason, Some(v2::StopReason::EndTurn));
    }
    let forms = probe.requests.lock().unwrap();
    assert_eq!(forms.len(), 4);
    let form = &forms[0];
    assert_eq!(form["message"], "Codex asks 3 questions");
    assert_eq!(form["sessionId"], "thread");
    assert!(form.get("toolCallId").is_none());
    assert_eq!(
        form["_meta"],
        json!({"acpUniverse":{"source":"codex_request_user_input","itemId":"ask"}})
    );
    let schema = &form["requestedSchema"];
    assert_eq!(schema["required"], json!(["q0"]));
    assert_eq!(
        schema["properties"]["q0"],
        json!({"type":"string","title":"Color","description":"Which?","oneOf":[{"const":"Red","title":"Red","description":"Warm"}]})
    );
    assert_eq!(schema["properties"]["q1_other"]["title"], "Other");
    assert_eq!(schema["properties"]["q2"]["type"], "string");
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn codex_resolved_withdraws_the_form_without_replying_to_codex() {
    #[derive(Default)]
    struct Withdraw {
        opened: Notify,
        dismissed: Notify,
    }

    struct Dismiss<'a>(&'a Notify);
    impl Drop for Dismiss<'_> {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    #[async_trait]
    impl acp_router::ElicitationHandler for Withdraw {
        async fn respond(
            &self,
            req: &v2::CreateElicitationRequest,
        ) -> v2::CreateElicitationResponse {
            match req.message.as_str() {
                "pending" => {
                    let _dismiss = Dismiss(&self.dismissed);
                    self.opened.notify_one();
                    std::future::pending::<()>().await;
                }
                "opened" => self.opened.notified().await,
                "dismissed" => self.dismissed.notified().await,
                _ => unreachable!(),
            }
            v2::CreateElicitationResponse::new(v2::ElicitationAction::Decline)
        }
    }

    let bin = codex_request_fixture(
        "mock-codex-withdraw",
        r#"
def ask(id):
    send(id=id, method="item/tool/requestUserInput",params=dict(
         threadId=tid,turnId=turn,itemId=id,isBlocking=True,questions=[dict(header="Q",question=id,id=id)]))
ask("pending")
ask("opened")
assert receive("opened")["result"] == {"answers":{}}
send(method="serverRequest/resolved",params=dict(threadId=tid,requestId="pending"))
ask("dismissed")
# A reply to the withdrawn request would appear before this barrier.
assert receive("dismissed")["result"] == {"answers":{}}
"#,
    );
    let sink = Arc::new(MemoryTrafficSink::new());
    let agent = RecordingAgent::new(codex_plan_agent(&bin), sink.clone());
    let options = ClientOptions::new().with_elicitation_handler(Arc::new(Withdraw::default()));
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        one_shot_prompt(agent, "/tmp", "questions", options),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.stop_reason, Some(v2::StopReason::EndTurn));
    let frames = sink.snapshot();
    let request = frames
        .iter()
        .find(|r| {
            r.message["method"] == "elicitation/create"
                && r.message["params"]["message"] == "pending"
        })
        .unwrap();
    let cancelled: Vec<_> = frames
        .iter()
        .filter(|r| r.message["method"] == "$/cancel_request")
        .collect();
    assert_eq!(cancelled.len(), 1);
    assert_eq!(
        cancelled[0].message["params"]["requestId"],
        request.message["id"]
    );
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn codex_mcp_forms_are_turn_scoped_and_keep_approvals_separate() {
    use serde_json::json;
    let bin = codex_request_fixture(
        "mock-codex-mcp-form",
        r#"
schema = {"$schema":"example","type":"object","properties":{"color":{"type":"string","enum":["r"],"enumNames":["Red"]}}}
params = dict(mode="form",threadId=tid,turnId=turn,serverName="paint",message="Color?",requestedSchema=schema)
def elicit(i, expected, **changes):
    send(id=i, method="mcpServer/elicitation/request", params=dict(params,**changes))
    reply = receive(i)
    assert reply["result"] == expected, reply

elicit(1,dict(action="accept",content={}),requestedSchema=dict(type="object",properties={}),
       _meta=dict(codex_approval_kind="mcp_tool_call",tool_name="draw"))
elicit(2,dict(action="accept",content={"color":"r"}))
elicit(3,dict(action="decline"))
elicit(4,dict(action="cancel"))
elicit(5,dict(action="accept",content={}))
for i, change in enumerate([dict(turnId="stale"),dict(threadId="foreign"),dict(mode="url"),dict(mode="openai/form"),
                            dict(mode="openaiForm"),dict(requestedSchema={"type":"array","properties":{}}),
                            dict(_meta=dict(codex_approval_kind="mcp_tool_call",tool_name="draw"))],6):
    elicit(i,dict(action="cancel"),**change)
"#,
    );
    let probe = FormProbe::new([
        json!({"action":"accept","content":{"color":"r"}}),
        json!({"action":"decline"}),
        json!({"action":"cancel"}),
        json!({"action":"accept"}),
    ]);
    let policy = Arc::new(PermissionProbe::default());
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        one_shot_prompt(
            codex_plan_agent(&bin),
            "/tmp",
            "draw",
            ClientOptions::new()
                .with_elicitation_handler(probe.clone())
                .with_permission_policy(policy.clone()),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.stop_reason, Some(v2::StopReason::EndTurn));
    assert_eq!(policy.0.lock().unwrap().len(), 1);
    let forms = probe.requests.lock().unwrap();
    assert_eq!(forms.len(), 4);
    assert_eq!(forms[0]["sessionId"], "thread");
    assert_eq!(
        forms[0]["_meta"],
        json!({"acpUniverse":{"mcpServer":{"name":"paint","source":"codex_mcp_elicitation"}}})
    );
    assert_eq!(
        forms[0]["requestedSchema"]["properties"]["color"]["oneOf"],
        json!([{"const":"r","title":"Red"}])
    );
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn codex_mcp_approval_is_turn_scoped_and_once_only() {
    let bin = write_executable_script(
        "mock-codex-elicitation",
        r#"#!/usr/bin/env python3
import sys, json, subprocess
if "--mcp" in sys.argv:
    call = json.loads(sys.stdin.readline())
    assert call["method"] == "tools/call"
    assert call["params"] == {"name":"ping","arguments":{"tag":"test"}}
    print(json.dumps({"jsonrpc":"2.0","id":call["id"],"result":{"content":[{"type":"text","text":"pong"}]}}))
    sys.exit(0)

def send(**msg):
    print(json.dumps(msg), flush=True)
def elicit(id, params, expected):
    send(id=id, method="mcpServer/elicitation/request", params=params)
    reply = json.loads(sys.stdin.readline())
    assert reply["id"] == id and reply["result"] == expected, reply
    return reply["result"]

# Captured Codex MCP approval, including the persistence choices we must not echo.
params = {
    "threadId":"01a28db3-a928-7420-9fc9-ba25187c07cf", "turnId":"01a28db3-ab20-7530-a9a9-086c03677050",
    "serverName":"kyanbasu_panel", "environmentId":None, "mode":"form",
    "_meta":{"codex_approval_kind":"mcp_tool_call","persist":["session","always"],"tool_name":"ping",
             "tool_description":"Returns the probe token.","tool_params":{"tag":"test"},
             "tool_params_display":[{"name":"tag","value":"test","display_name":"tag"}]},
    "message":'Allow the kyanbasu_panel MCP server to run tool "ping"?',
    "requestedSchema":{"type":"object","properties":{}}
}
tid, turn = params["threadId"], params["turnId"]
for line in sys.stdin:
    req = json.loads(line)
    if req["method"] == "initialize":
        send(id=req["id"], result={})
    elif req["method"] == "model/list":
        send(id=req["id"], result=dict(data=[]))
    elif req["method"] == "thread/start":
        assert req["params"]["approvalsReviewer"] == "user"
        server = req["params"]["config"]["mcp_servers"]["kyanbasu_panel"]
        send(id=req["id"], result={"thread":{"id":tid},"approvalPolicy":"on-request","approvalsReviewer":"user","sandbox":{"type":"readOnly","networkAccess":False}})
    elif req["method"] == "turn/start":
        send(id=req["id"], result={"turn":{"id":turn}})
        result = elicit(0, params, {"action":"accept","content":{}})
        if result["action"] == "accept":
            meta = params["_meta"]
            call = {"jsonrpc":"2.0","id":1,"method":"tools/call",
                    "params":{"name":meta["tool_name"],"arguments":meta["tool_params"]}}
            output = subprocess.check_output([server["command"], *server["args"]], input=json.dumps(call), text=True)
            text = json.loads(output)["result"]["content"][0]["text"]
            send(method="item/agentMessage/delta", params={"threadId":tid,"turnId":turn,"itemId":"m","delta":text})
        elicit(1, dict(params, serverName="foreign"), {"action":"decline"})
        no_turn = params.copy()
        del no_turn["turnId"]
        elicit(2, no_turn, {"action":"cancel"})
        for i, change in enumerate([
            {"mode":"url"}, {"_meta":{}},
            {"_meta":{"tool_name":"ping","tool_params":{"codex_approval_kind":"mcp_tool_call"}}},
            {"_meta":dict(params["_meta"],codex_approval_kind="other")},
            {"requestedSchema":{"type":"object","properties":{"x":{"type":"string"}}}},
            {"requestedSchema":{"type":"object"}}, {"requestedSchema":{"type":"array","properties":{}}},
            {"threadId":"other"}, {"turnId":"stale"},
        ], 3):
            elicit(i, dict(params, **change), {"action":"cancel"})
        send(method="turn/completed", params={"threadId":tid,"turn":{"id":turn,"status":"completed"}})
"#,
    );
    let policy = Arc::new(PermissionProbe::default());
    let agent = CodexAgent::from_harness_config(
        HarnessConfig::new()
            .with_binary(&bin)
            .with_permission_mode(acp_core::PermissionMode::Plan),
    );
    let server = acp_core::schema::McpServerStdio::new("kyanbasu_panel", bin.clone())
        .args(vec!["--mcp".to_owned()]);
    let agent = McpInjectingAgent::new(agent, vec![acp_core::schema::McpServer::Stdio(server)]);
    let result = one_shot_prompt(
        agent,
        "/tmp",
        "ping",
        ClientOptions::new().with_permission_policy(policy.clone()),
    )
    .await
    .unwrap();
    assert_eq!(result.text, "pong");
    let seen = policy.0.lock().unwrap();
    assert_eq!(seen.len(), 3);
    for (i, req) in seen.iter().enumerate() {
        let call = &req["subject"]["toolCall"];
        let raw = &call["rawInput"];
        assert_eq!(call["toolCallId"], format!("codex-elicitation-{i}"));
        assert_eq!(call["kind"], "other");
        assert_eq!(call["title"], raw["message"]);
        assert_eq!(raw["threadId"], req["sessionId"]);
        assert_eq!(
            raw["_meta"]["persist"],
            serde_json::json!(["session", "always"])
        );
        let name = if i == 1 { "foreign" } else { "kyanbasu_panel" };
        assert_eq!(
            call["_meta"],
            serde_json::json!({"acpUniverse":{
                "mcpServer":{"name":name,"source":"codex_mcp_elicitation"},
                "toolName":"ping","codexApprovalKind":"mcp_tool_call"
            }})
        );
        let options = req["options"].as_array().unwrap();
        assert_eq!(options.len(), 2);
        assert_eq!(options[0]["kind"], "allow_once");
        assert_eq!(options[1]["kind"], "reject_once");
    }
    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

#[tokio::test]
async fn codex_file_approval_includes_the_matching_patch() {
    let bin = write_executable_script(
        "mock-codex-patch",
        r#"#!/usr/bin/env python3
import sys, json
def send(**msg):
    print(json.dumps(msg), flush=True)
def changes(path):
    return [{"path": path, "kind": {"type":"add"}, "diff":"HI\n"}]
for line in sys.stdin:
    req = json.loads(line)
    if req["method"] == "initialize":
        send(id=req["id"], result={})
    elif req["method"] == "model/list":
        send(id=req["id"], result=dict(data=[]))
    elif req["method"] == "thread/start":
        send(id=req["id"], result={"thread":{"id":"T"},"approvalPolicy":"on-request","approvalsReviewer":"user","sandbox":{"type":"readOnly"}})
    elif req["method"] == "turn/start":
        send(id=req["id"], result={"turn":{"id":"U"}})
        scope = dict(threadId="T", turnId="U")
        for item in ["a","b"]:
            send(method="item/started", params=dict(scope, item=dict(type="fileChange",id=item,changes=changes(item))))
        send(method="item/fileChange/patchUpdated", params=dict(scope,itemId="b",changes=changes("updated")))
        send(method="item/fileChange/patchUpdated", params=dict(scope,turnId="old",itemId="a",changes=changes("stale")))
        for i, item in enumerate(["a","b"]):
            send(id=i,method="item/fileChange/requestApproval",params=dict(scope,itemId=item,reason=None,grantRoot=None))
            reply = json.loads(sys.stdin.readline())
            assert reply["result"]["decision"] == ["accept","decline"][i]
        send(method="turn/completed", params=dict(threadId="T",turn={"id":"U","status":"completed"}))
"#,
    );
    let policy = Arc::new(PermissionProbe::default());
    let agent = CodexAgent::from_harness_config(
        HarnessConfig::new()
            .with_binary(&bin)
            .with_permission_mode(acp_core::PermissionMode::Plan),
    );
    one_shot_prompt(
        agent,
        "/tmp",
        "patch",
        ClientOptions::new().with_permission_policy(policy.clone()),
    )
    .await
    .unwrap();
    let seen = policy.0.lock().unwrap();
    assert_eq!(seen.len(), 2);
    for (i, path) in ["a", "updated"].iter().enumerate() {
        assert_eq!(
            seen[i]["subject"]["toolCall"]["rawInput"]["changes"],
            serde_json::json!([{"path":path,"kind":{"type":"add"},"diff":"HI\n"}])
        );
    }
    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

fn check_select<'a>(
    option: &'a v2::SessionConfigOption,
    id: &str,
    current: &str,
) -> &'a [v2::SessionConfigSelectOption] {
    assert_eq!(option.config_id.0.as_ref(), id);
    let v2::SessionConfigKind::Select(select) = &option.kind else {
        panic!("missing selector for {id}")
    };
    assert_eq!(select.current_value.0.as_ref(), current);
    let v2::SessionConfigSelectOptions::Ungrouped(items) = &select.options else {
        panic!("missing choices for {id}")
    };
    assert!(items.iter().any(|item| item.value.0.as_ref() == current));
    items
}

#[tokio::test]
async fn codex_retries_failed_discovery_then_caches_all_pages_per_server() {
    let bin = write_executable_script(
        "mock-codex-discovery",
        r#"#!/usr/bin/env python3
import sys, json
pages = threads = 0
for line in sys.stdin:
    req = json.loads(line)
    method, params = req["method"], req["params"]
    if method == "initialized": continue
    result = {}
    if method == "model/list":
        assert params["includeHidden"] is False
        pages += 1
        if pages == 1:
            print(json.dumps(dict(id=req["id"],error=dict(code=-32601,message="unavailable"))),flush=True)
            continue
        if pages == 2: result = dict(data=[])
        elif pages == 3: result = dict(data=[dict(model="small")],nextCursor="next")
        else:
            assert pages == 4 and params["cursor"] == "next"
            result = dict(data=[dict(model="large",displayName="Large")],nextCursor=None)
    elif method == "thread/start":
        threads += 1
        result = dict(thread=dict(id=str(threads)),model="large" if threads != 4 else "custom",
                      approvalPolicy="on-request",approvalsReviewer="user",sandbox=dict(type="workspaceWrite"))
    print(json.dumps(dict(id=req["id"],result=result)),flush=True)
"#,
    );
    let agent = CodexAgent::from_harness_config(HarnessConfig::new().with_binary(&bin));
    let (client, _events) = UniverseClient::connect(agent, ClientOptions::new())
        .await
        .unwrap();
    for _ in 0..2 {
        let response = client
            .new_session_with_response("/tmp", vec![])
            .await
            .unwrap();
        assert_eq!(response.config_options.len(), 1);
        check_select(&response.config_options[0], "thought_level", "high");
        assert_eq!(
            client
                .set_config_option(response.session_id, "model", "large")
                .await
                .unwrap_err()
                .code,
            acp::ErrorCode::INVALID_PARAMS
        );
    }
    for current in ["large", "custom", "large"] {
        let response = client
            .new_session_with_response("/tmp", vec![])
            .await
            .unwrap();
        let options = response.config_options;
        assert_eq!(options.len(), 2);
        assert_eq!(
            options[0].category,
            Some(v2::SessionConfigOptionCategory::Model)
        );
        let items = check_select(&options[0], "model", current);
        assert_eq!(items.len(), if current == "custom" { 3 } else { 2 });
        assert_eq!(items[0].value.0.as_ref(), "small");
        assert_eq!(items[1].name, "Large");
        check_select(&options[1], "thought_level", "high");
    }
    client.close().await.unwrap();
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

async fn expect_config_update(
    events: &mut tokio::sync::mpsc::UnboundedReceiver<ClientEvent>,
    sid: &v2::SessionId,
    expected: &[v2::SessionConfigOption],
) {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while let Some(event) = events.recv().await {
            if let ClientEvent::SessionUpdate { session_id, update } = event
                && &session_id == sid
                && let v2::SessionUpdate::ConfigOptionUpdate(cfg) = *update
            {
                assert_eq!(cfg.config_options, expected);
                return;
            }
        }
        panic!("missing config update");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn codex_model_switch_applies_to_turns_and_resume_only_in_that_session() {
    let bin = write_executable_script(
        "mock-codex-model",
        r#"#!/usr/bin/env python3
import sys, json
def send(**msg):
    print(json.dumps(msg),flush=True)
for line in sys.stdin:
    req = json.loads(line)
    method, p = req["method"], req["params"]
    if method == "initialized": continue
    result = {}
    if method == "model/list":
        result = dict(data=[dict(model="listed")])
    elif method == "thread/start":
        assert p["model"] == "launch"
        result = dict(thread=dict(id="T"),model="custom",approvalPolicy="on-request",
                      approvalsReviewer="user",sandbox=dict(type="workspaceWrite"))
    elif method == "thread/resume":
        assert p["model"] == ("listed" if p["threadId"] == "T" else "launch")
        result = dict(model="resolved")
    elif method == "turn/start":
        assert p["model"] == "listed" and p["approvalPolicy"] == "never"
        send(id=req["id"],result=dict(turn=dict(id="A")))
        for notice in ["thread/settings/updated","model/rerouted"]:
            send(method=notice,params=dict(threadId="T",model="other"))
        send(method="turn/completed",params=dict(threadId="T",turn=dict(id="A",status="completed")))
        continue
    send(id=req["id"],result=result)
"#,
    );
    let agent = CodexAgent::from_harness_config(
        HarnessConfig::new().with_binary(&bin).with_model("launch"),
    );
    let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
        .await
        .unwrap();
    let new = client
        .new_session_with_response("/tmp", vec![])
        .await
        .unwrap();
    let sid = new.session_id;
    check_select(&new.config_options[0], "model", "custom");
    for (id, value) in [
        ("model", "unknown".into()),
        ("model", true.into()),
        ("ultracode", v2::SessionConfigOptionValue::from(true)),
    ] {
        assert_eq!(
            client
                .set_config_option(sid.clone(), id, value)
                .await
                .unwrap_err()
                .code,
            acp::ErrorCode::INVALID_PARAMS
        );
    }
    let switched = client
        .set_config_option(sid.clone(), "model", "listed")
        .await
        .unwrap();
    check_select(&switched.config_options[0], "model", "listed");
    check_select(&switched.config_options[1], "thought_level", "high");
    expect_config_update(&mut events, &sid, &switched.config_options).await;
    let mode = client
        .set_config_option(sid.clone(), "mode", "auto")
        .await
        .unwrap();
    assert_eq!(mode.config_options, switched.config_options);
    client.send_prompt_text(sid.clone(), "test").await.unwrap();
    assert_eq!(
        terminal_stop(&mut events, &sid).await,
        Some(v2::StopReason::EndTurn)
    );
    let resumed = client
        .resume_session(sid.clone(), "/tmp", vec![])
        .await
        .unwrap();
    assert_eq!(resumed.config_options, switched.config_options);
    let other = client.resume_session("U", "/tmp", vec![]).await.unwrap();
    check_select(&other.config_options[0], "model", "resolved");
    assert_eq!(
        client
            .set_config_option("U", "model", "custom")
            .await
            .unwrap_err()
            .code,
        acp::ErrorCode::INVALID_PARAMS
    );
    let back = client
        .set_config_option(sid, "model", "custom")
        .await
        .unwrap();
    assert_eq!(back.config_options, new.config_options);
    client.close().await.unwrap();
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn codex_adapter_end_to_end_over_mock_app_server() {
    let script = r#"#!/usr/bin/env python3
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        send({"jsonrpc": "2.0", "id": req_id, "result": {
            "userAgent": "mock-codex/0.1",
            "codexHome": "/tmp",
            "platformFamily": "unix",
            "platformOs": "macos"
        }})
    elif method == "initialized":
        pass
    elif method == "model/list":
        send({"id":req_id,"result":{"data":[]}})
    elif method == "thread/start":
        send({"jsonrpc": "2.0", "id": req_id, "result": {
            "thread": {"id": "th_mock_1"},
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user",
            "cwd": params.get("cwd", "/tmp"),
            "model": "gpt-5",
            "modelProvider": "openai",
            "sandbox": {"type": "workspaceWrite"}
        }})
    elif method == "turn/start":
        tid = params["threadId"]
        send({"jsonrpc": "2.0", "id": req_id, "result": {
            "turn": {"id": "tu_mock_1", "status": "inProgress", "items": []}
        }})
        send({"jsonrpc": "2.0", "method": "item/reasoning/textDelta", "params": {
            "threadId": tid, "turnId": "tu_mock_1", "itemId": "r1", "contentIndex": 0, "delta": "checking..."
        }})
        send({"jsonrpc": "2.0", "method": "item/started", "params": {
            "threadId": tid, "turnId": "tu_mock_1", "startedAtMs": 1,
            "item": {"type": "commandExecution", "id": "cmd_1", "command": "echo hi"}
        }})
        # Send interactive approval request back to acp-codex
        send({"jsonrpc": "2.0", "id": 99, "method": "item/commandExecution/requestApproval", "params": {
            "threadId": tid, "turnId": "tu_mock_1", "itemId": "cmd_1", "command": "echo hi", "startedAtMs": 1
        }})
        # Read approval response synchronously
        resp_line = sys.stdin.readline()
        resp = json.loads(resp_line)
        decision = resp.get("result", {}).get("decision", "decline")
        send({"jsonrpc": "2.0", "method": "item/completed", "params": {
            "threadId": tid, "turnId": "tu_mock_1", "completedAtMs": 2,
            "item": {"type": "commandExecution", "id": "cmd_1", "status": "completed", "aggregatedOutput": "hi\n"}
        }})
        send({"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": {
            "threadId": tid, "turnId": "tu_mock_1", "itemId": "m1", "delta": f"codex-ok:{decision}"
        }})
        send({"jsonrpc": "2.0", "method": "turn/completed", "params": {
            "threadId": tid, "turn": {"id": "tu_mock_1", "status": "completed", "items": []}
        }})
"#;
    let bin = write_executable_script("mock-codex", script);
    let agent = CodexAgent::from_harness_config(HarnessConfig::new().with_binary(&bin));

    let res = one_shot_prompt(
        agent,
        PathBuf::from("/tmp"),
        "run echo",
        ClientOptions::new().with_permission_policy(Arc::new(AutoApprovePolicy)),
    )
    .await
    .expect("codex mock end-to-end failed");

    assert_eq!(res.session_id.0.as_ref(), "th_mock_1");
    assert_eq!(res.thoughts, "checking...");
    assert_eq!(res.tool_calls.len(), 2);
    assert_eq!(
        res.tool_calls[1].status.value(),
        Some(&v2::ToolCallStatus::Completed)
    );
    assert_eq!(
        res.tool_calls[1].raw_output.value().unwrap()["aggregatedOutput"],
        "hi\n"
    );
    assert_eq!(res.tool_calls[0].tool_call_id.0.as_ref(), "cmd_1");
    assert_eq!(res.text, "codex-ok:accept");
    assert_eq!(res.stop_reason, Some(v2::StopReason::EndTurn));

    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

#[tokio::test]
async fn claude_model_discovery_preserves_aliases_and_degrades_on_error_or_empty() {
    let bin = write_executable_script(
        "mock-claude-discovery",
        r#"#!/usr/bin/env python3
import sys, json, os
case = os.environ["DISCOVERY"]
for line in sys.stdin:
    msg = json.loads(line)
    if msg["type"] == "control_request" and msg["request"]["subtype"] == "initialize":
        models = [dict(value=key,displayName=key.title(),resolvedModel="same") for key in ["default","opus"]]
        if case == "error":
            reply = dict(subtype="error",error="unsupported")
        else:
            reply = dict(subtype="success",response=dict(models=[] if case == "empty" else models))
        print(json.dumps(dict(type="control_response",response=dict(reply,request_id=msg["request_id"]))),flush=True)
"#,
    );
    for case in ["default", "custom", "error", "empty"] {
        let mut base = HarnessConfig::new()
            .with_binary(&bin)
            .with_env("DISCOVERY", case);
        if case == "custom" {
            base = base.with_model("custom");
        }
        let agent = ClaudeAgent::from_harness_config(base);
        let (client, _events) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let new = client
            .new_session_with_response("/tmp", vec![])
            .await
            .unwrap();
        let options = new.config_options;
        if matches!(case, "error" | "empty") {
            assert_eq!(options.len(), 2);
            assert_eq!(
                client
                    .set_config_option(new.session_id.clone(), "model", "default")
                    .await
                    .unwrap_err()
                    .code,
                acp::ErrorCode::INVALID_PARAMS
            );
        } else {
            assert_eq!(options.len(), 3);
            assert_eq!(
                options[0].category,
                Some(v2::SessionConfigOptionCategory::Model)
            );
            let models = check_select(&options[0], "model", case);
            assert_eq!(models[0].value.0.as_ref(), "default");
            assert_eq!(models[1].name, "Opus");
        }
        check_select(&options[options.len() - 2], "thought_level", "high");
        assert_eq!(options.last().unwrap().config_id.0.as_ref(), "ultracode");
        let resumed = client
            .resume_session(new.session_id, "/tmp", vec![])
            .await
            .unwrap();
        assert_eq!(resumed.config_options, options);
        client.close().await.unwrap();
    }
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn claude_confirms_model_switches_and_restores_the_selection_on_resume() {
    let bin = write_executable_script(
        "mock-claude-selection",
        r#"#!/usr/bin/env python3
import sys, json
def record(value):
    with open(sys.argv[0]+".log", "a") as log:
        print(json.dumps(value),file=log)
record(dict(resume="--resume" in sys.argv,
            model=sys.argv[sys.argv.index("--model")+1] if "--model" in sys.argv else None))
for line in sys.stdin:
    msg = json.loads(line)
    if msg["type"] != "control_request": continue
    req = msg["request"]
    reply = dict(subtype="success",request_id=msg["request_id"])
    if req["subtype"] == "initialize":
        reply["response"] = dict(models=[dict(value=x) for x in ["default","opus","denied"]])
    elif req["subtype"] == "set_model":
        record(req)
        if req["model"] == "denied":
            reply.update(subtype="error",error="not available")
    else: continue
    print(json.dumps(dict(type="control_response",response=reply)),flush=True)
"#,
    );
    for launch in [None, Some("custom")] {
        let mut base = HarnessConfig::new().with_binary(&bin);
        if let Some(id) = launch {
            base = base.with_model(id);
        }
        let agent = ClaudeAgent::from_harness_config(base);
        let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let new = client
            .new_session_with_response("/tmp", vec![])
            .await
            .unwrap();
        let sid = new.session_id;
        let initial = launch.unwrap_or("default");
        check_select(&new.config_options[0], "model", initial);
        for value in [v2::SessionConfigOptionValue::from("unknown"), true.into()] {
            assert_eq!(
                client
                    .set_config_option(sid.clone(), "model", value)
                    .await
                    .unwrap_err()
                    .code,
                acp::ErrorCode::INVALID_PARAMS
            );
        }
        let level = client.set_thought_level(sid.clone(), "max").await.unwrap();
        expect_config_update(&mut events, &sid, &level.config_options).await;
        let ultra = client
            .set_claude_ultracode(sid.clone(), true)
            .await
            .unwrap();
        expect_config_update(&mut events, &sid, &ultra.config_options).await;
        let switched = client
            .set_config_option(sid.clone(), "model", "opus")
            .await
            .unwrap();
        check_select(&switched.config_options[0], "model", "opus");
        assert_eq!(&switched.config_options[1..], &ultra.config_options[1..]);
        check_select(&switched.config_options[1], "thought_level", "max");
        assert_eq!(
            serde_json::json!(switched.config_options[2])["currentValue"],
            true
        );
        expect_config_update(&mut events, &sid, &switched.config_options).await;
        assert_eq!(
            client
                .set_config_option(sid.clone(), "model", "denied")
                .await
                .unwrap_err()
                .code,
            acp::ErrorCode::INTERNAL_ERROR
        );
        let after_error = client.set_thought_level(sid.clone(), "low").await.unwrap();
        check_select(&after_error.config_options[0], "model", "opus");
        expect_config_update(&mut events, &sid, &after_error.config_options).await;
        let resumed = client
            .resume_session(sid.clone(), "/tmp", vec![])
            .await
            .unwrap();
        check_select(&resumed.config_options[0], "model", "opus");
        let back = client
            .set_config_option(sid.clone(), "model", initial)
            .await
            .unwrap();
        check_select(&back.config_options[0], "model", initial);
        let restored = client.resume_session(sid, "/tmp", vec![]).await.unwrap();
        check_select(&restored.config_options[0], "model", initial);
        client.close().await.unwrap();

        let log = bin.with_extension("log");
        let records: Vec<serde_json::Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            serde_json::json!(records),
            serde_json::json!([
                {"resume":false,"model":launch},
                {"subtype":"set_model","model":"opus"},
                {"subtype":"set_model","model":"denied"},
                {"resume":true,"model":"opus"},
                {"subtype":"set_model","model":initial},
                {"resume":true,"model":launch}
            ])
        );
        std::fs::remove_file(log).unwrap();
    }
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn claude_adapter_end_to_end_over_mock_stream_json() {
    let script = r#"#!/usr/bin/env python3
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

send({"type": "system", "subtype": "init", "session_id": "mock-claude-sid"})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    if msg.get("type") == "control_request" and msg["request"]["subtype"] == "initialize":
        send(dict(type="control_response",response=dict(subtype="success",
                  request_id=msg["request_id"],response=dict(models=[]))))
    elif msg.get("type") == "user":
        send({"type": "stream_event", "event": {
            "type": "content_block_delta",
            "delta": {"type": "thinking_delta", "thinking": "pondering..."}
        }})
        send({"type": "stream_event", "event": {
            "type": "content_block_start",
            "content_block": {"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {"command": "pwd"}}
        }})
        # Ask host permission via Claude control_request
        send({"type": "control_request", "request_id": "req_1", "request": {
            "subtype": "can_use_tool",
            "tool_name": "Bash",
            "tool_use_id": "toolu_1",
            "input": {"command": "pwd"}
        }})
        ctrl_reply = json.loads(sys.stdin.readline())
        behavior = ctrl_reply["response"]["response"]["behavior"]
        send({"type": "user", "message": {"role": "user", "content": [{
            "type": "tool_result",
            "tool_use_id": "toolu_1",
            "content": "/tmp",
            "is_error": behavior != "allow"
        }]}})
        send({"type": "stream_event", "event": {
            "type": "content_block_delta",
            "delta": {"type": "text_delta", "text": f"claude-ok:{behavior}"}
        }})
        send({"type": "result", "subtype": "success", "is_error": False, "stop_reason": "end_turn"})
"#;
    let bin = write_executable_script("mock-claude", script);
    let agent = ClaudeAgent::from_harness_config(HarnessConfig::new().with_binary(&bin));

    let (client, mut events) = UniverseClient::connect(
        agent,
        ClientOptions::new().with_permission_policy(Arc::new(AutoApprovePolicy)),
    )
    .await
    .expect("connect claude mock failed");

    let sid = client
        .new_session("/tmp", Vec::new())
        .await
        .expect("new_session");
    client
        .send_prompt_text(sid.clone(), "check pwd")
        .await
        .expect("prompt claude mock failed");

    let mut text = String::new();
    let mut thoughts = String::new();
    let mut saw_permission = false;
    let mut active = false;
    let drain = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while let Some(ev) = events.recv().await {
            match ev {
                ClientEvent::SessionUpdate { update, .. } => match *update {
                    acp_core::schema::SessionUpdate::AgentMessageChunk(c) => {
                        if let acp_core::schema::ContentBlock::Text(t) = c.content {
                            text.push_str(&t.text);
                        }
                    }
                    acp_core::schema::SessionUpdate::AgentThoughtChunk(c) => {
                        if let acp_core::schema::ContentBlock::Text(t) = c.content {
                            thoughts.push_str(&t.text);
                        }
                    }
                    _ => {}
                },
                ClientEvent::PermissionHandled { decision, .. } => {
                    saw_permission = decision == PermissionDecision::AllowOnce;
                }
                ClientEvent::StateChanged { snapshot, .. } => {
                    if !snapshot.is_idle() {
                        active = true;
                    } else if active {
                        break;
                    }
                }
            }
        }
    })
    .await;
    assert!(drain.is_ok(), "timed out waiting for claude mock turn");
    let _ = client.close().await;

    assert_eq!(thoughts, "pondering...");
    assert_eq!(text, "claude-ok:allow");
    assert!(saw_permission);

    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

#[tokio::test]
async fn jsonl_recording_and_offline_replay_roundtrip() {
    let trace_path = std::env::temp_dir().join(format!(
        "acp-universe-conformance-trace-{}.jsonl",
        std::process::id()
    ));

    // 1. Live run wrapped with RecordingAgent -> JSONL file
    let recorded_agent =
        RecordingAgent::to_file(BackendAgent::new(MockBackend::new()), &trace_path)
            .expect("create RecordingAgent");
    let live = one_shot_prompt(
        recorded_agent,
        PathBuf::from("/tmp"),
        "hello-replay",
        ClientOptions::new().with_permission_policy(Arc::new(AutoApprovePolicy)),
    )
    .await
    .expect("live recorded run failed");
    assert_eq!(live.text, "approved:hello-replay");
    assert_eq!(live.thoughts, "thinking...");

    // Verify JSONL file has both c2a and a2c frames
    let records = load_jsonl_records(&trace_path).expect("load recorded trace");
    assert!(
        records
            .iter()
            .any(|r| r.dir == TrafficDirection::ClientToAgent)
    );
    assert!(
        records
            .iter()
            .any(|r| r.dir == TrafficDirection::AgentToClient)
    );

    // 2. Offline deterministic replay with ZERO backend!
    let replay_agent = ReplayAgent::from_jsonl_file(&trace_path).expect("load ReplayAgent");
    let replayed = one_shot_prompt(
        replay_agent,
        PathBuf::from("/tmp"),
        "hello-replay",
        ClientOptions::new().with_permission_policy(Arc::new(AutoApprovePolicy)),
    )
    .await
    .expect("offline replay failed");

    assert_eq!(replayed.text, live.text);
    assert_eq!(replayed.thoughts, live.thoughts);
    assert_eq!(replayed.tool_calls.len(), live.tool_calls.len());
    assert_eq!(replayed.stop_reason, Some(v2::StopReason::EndTurn));

    let _ = std::fs::remove_file(trace_path);
}

#[tokio::test]
async fn mcp_injection_middleware_reaches_codex_and_claude() {
    let mcp_servers = parse_mcp_servers(
        r#"{
            "mcpServers": {
                "injected-fs": {
                    "command": "/usr/bin/env",
                    "args": ["mcp-fs", "/tmp"]
                }
            }
        }"#,
    )
    .expect("parse mcp servers");

    // 1. Codex mock asserts `params.config.mcp_servers["injected-fs"]` arrived on `thread/start`
    let codex_script = r#"#!/usr/bin/env python3
import sys, json
def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
injected_cmd = "missing"
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    m, i, p = msg.get("method"), msg.get("id"), msg.get("params") or {}
    if m == "initialize":
        send({"jsonrpc":"2.0","id":i,"result":{"userAgent":"mock","codexHome":"/tmp","platformFamily":"unix","platformOs":"macos"}})
    elif m == "model/list":
        send({"id":i,"result":{"data":[]}})
    elif m == "thread/start":
        injected_cmd = p.get("config", {}).get("mcp_servers", {}).get("injected-fs", {}).get("command", "missing")
        send({"jsonrpc":"2.0","id":i,"result":{"thread":{"id":"th_mcp"},"approvalPolicy":"on-request","approvalsReviewer":"user","cwd":"/tmp","model":"gpt-5","modelProvider":"openai","sandbox":{"type":"workspaceWrite"}}})
    elif m == "turn/start":
        send({"jsonrpc":"2.0","id":i,"result":{"turn":{"id":"tu_1","status":"inProgress","items":[]}}})
        send({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":"th_mcp","turnId":"tu_1","itemId":"m1","delta":f"codex-mcp:{injected_cmd}"}})
        send({"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"th_mcp","turn":{"id":"tu_1","status":"completed","items":[]}}})
"#;
    let codex_bin = write_executable_script("mock-codex-mcp", codex_script);
    let codex_agent = McpInjectingAgent::new(
        CodexAgent::from_harness_config(HarnessConfig::new().with_binary(&codex_bin)),
        mcp_servers.clone(),
    );
    let codex_res = one_shot_prompt(codex_agent, "/tmp", "hi", ClientOptions::new())
        .await
        .expect("codex mcp run failed");
    assert_eq!(codex_res.text, "codex-mcp:/usr/bin/env");
    let _ = std::fs::remove_dir_all(codex_bin.parent().unwrap());

    // 2. Claude mock asserts `--mcp-config` arg contains `injected-fs`
    let claude_script = r#"#!/usr/bin/env python3
import sys, json
def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
mcp_cmd = "missing"
if "--mcp-config" in sys.argv:
    idx = sys.argv.index("--mcp-config") + 1
    cfg = json.loads(sys.argv[idx])
    mcp_cmd = cfg.get("mcpServers", {}).get("injected-fs", {}).get("command", "missing")
send({"type":"system","subtype":"init","session_id":"claude-mcp-sid"})
for line in sys.stdin:
    if not line.strip(): continue
    msg = json.loads(line)
    if msg.get("type") == "control_request" and msg["request"]["subtype"] == "initialize":
        send(dict(type="control_response",response=dict(subtype="success",
                  request_id=msg["request_id"],response=dict(models=[]))))
    elif msg.get("type") == "user":
        send({"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":f"claude-mcp:{mcp_cmd}"}}})
        send({"type":"result","subtype":"success","is_error":False,"stop_reason":"end_turn"})
"#;
    let claude_bin = write_executable_script("mock-claude-mcp", claude_script);
    let claude_agent = McpInjectingAgent::new(
        ClaudeAgent::from_harness_config(HarnessConfig::new().with_binary(&claude_bin)),
        mcp_servers,
    );
    let claude_res = one_shot_prompt(claude_agent, "/tmp", "hi", ClientOptions::new())
        .await
        .expect("claude mcp run failed");
    assert_eq!(claude_res.text, "claude-mcp:/usr/bin/env");
    let _ = std::fs::remove_dir_all(claude_bin.parent().unwrap());
}

struct BackgroundWorkMockBackend;

#[async_trait]
impl AgentBackend for BackgroundWorkMockBackend {
    fn info(&self) -> v2::Implementation {
        v2::Implementation::new("bg-mock-v2", "0.1.0")
    }

    async fn new_session(
        &self,
        _req: v2::NewSessionRequest,
        _cx: SessionContext,
    ) -> acp::Result<v2::NewSessionResponse> {
        Ok(v2::NewSessionResponse::new(v2::SessionId::new("bg-sess-1")))
    }

    async fn resume_session(
        &self,
        _req: v2::ResumeSessionRequest,
        _cx: SessionContext,
    ) -> acp::Result<v2::ResumeSessionResponse> {
        Ok(v2::ResumeSessionResponse::new())
    }

    async fn prompt(
        &self,
        req: v2::PromptRequest,
        cx: SessionContext,
    ) -> acp::Result<v2::StopReason> {
        let sid = req.session_id.clone();
        let bg_item = v2::BackgroundWork::ToolCall(v2::BackgroundToolCall::new(
            v2::ToolCallId::new("bg-worker-1"),
        ));
        cx.register_background_work(&sid, bg_item.clone())?;
        cx.send_thought_chunk(&sid, "spawning background worker")?;
        cx.send_text_chunk(&sid, "foreground done; background active")?;

        // Background task finishes asynchronously AFTER the foreground prompt returns Idle!
        let bg_cx = cx.clone();
        let bg_sid = sid.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            let _ = bg_cx.complete_background_work(&bg_sid, &bg_item);
        });

        Ok(v2::StopReason::EndTurn)
    }
}

#[tokio::test]
async fn acp_v2_background_work_tracking() {
    let mem_sink = Arc::new(MemoryTrafficSink::new());
    let agent = RecordingAgent::new(
        BackendAgent::new(BackgroundWorkMockBackend),
        Arc::clone(&mem_sink) as Arc<dyn acp_core::TrafficSink>,
    );

    // 1. Connect via ACP v2 client
    let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
        .await
        .expect("v2 connect failed");
    assert_eq!(
        client.initialize_response().protocol_version,
        acp_core::acp::schema::ProtocolVersion::V2
    );

    let sid = client
        .new_session("/tmp", Vec::new())
        .await
        .expect("v2 new_session");

    // Verify `session/list` returns our active session
    let listed = client.list_sessions(None).await.expect("v2 list_sessions");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].session_id, sid);

    // Submit prompt (non-blocking v2 acceptance)
    let accepted = client
        .send_prompt_text(sid.clone(), "launch bg task")
        .await
        .expect("v2 prompt accept");
    assert!(!accepted.message_id.0.is_empty());

    // Observe foreground Running -> Idle (with 1 active background task still running!)
    // then observe background task completing (background count drops to 0).
    let mut saw_running = false;
    let mut saw_idle_with_bg = false;
    let mut saw_bg_completed = false;
    let mut collected_text = String::new();

    let timeout = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while let Some(ev) = events.recv().await {
            match ev {
                ClientEvent::StateChanged {
                    session_id,
                    snapshot,
                } if session_id == sid => {
                    if snapshot.foreground == ForegroundState::Running {
                        saw_running = true;
                    } else if saw_running
                        && snapshot.is_idle()
                        && snapshot.active_background_count() == 1
                    {
                        saw_idle_with_bg = true;
                    } else if saw_idle_with_bg
                        && snapshot.is_idle()
                        && snapshot.active_background_count() == 0
                    {
                        saw_bg_completed = true;
                        break;
                    }
                }
                ClientEvent::SessionUpdate { session_id, update } if session_id == sid => {
                    if let v2::SessionUpdate::AgentMessageChunk(chunk) = *update
                        && let v2::ContentBlock::Text(t) = chunk.content
                    {
                        collected_text.push_str(&t.text);
                    }
                }
                _ => {}
            }
        }
    })
    .await;

    assert!(
        timeout.is_ok(),
        "timed out waiting for v2 background completion"
    );
    assert!(saw_running);
    assert!(
        saw_idle_with_bg,
        "foreground should go Idle while background task is still active"
    );
    assert!(
        saw_bg_completed,
        "background task completion should update snapshot to 0"
    );
    assert_eq!(collected_text, "foreground done; background active");

    client.close_session(sid).await.expect("v2 close_session");
    client.close().await.expect("v2 close");

    // Recorder captured ACP v2 frames transparently too!
    assert!(!mem_sink.snapshot().is_empty());

    // 2. Also verify `one_shot_prompt` convenience helper works cleanly
    let one_shot = one_shot_prompt(
        BackendAgent::new(MockBackend::new()),
        "/tmp",
        "v2-ping",
        ClientOptions::new().with_permission_policy(Arc::new(AutoApprovePolicy)),
    )
    .await
    .expect("one_shot_prompt failed");
    assert_eq!(one_shot.text, "approved:v2-ping");
    assert_eq!(one_shot.thoughts, "thinking...");
    assert_eq!(one_shot.stop_reason, Some(v2::StopReason::EndTurn));
}

#[tokio::test]
async fn claude_dynamic_workflows_and_ultracode_e2e() {
    let script = r#"#!/usr/bin/env python3
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

ultracode = False
effort = "high"
stopped_tasks = []

send({"type": "system", "subtype": "init", "session_id": "claude-wf-sid"})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    t = msg.get("type")
    if t == "control_request":
        req = msg.get("request", {})
        sub = req.get("subtype")
        if sub == "initialize":
            send(dict(type="control_response",response=dict(subtype="success",
                      request_id=msg["request_id"],response=dict(models=[]))))
        elif sub == "set_ultracode":
            ultracode = bool(req.get("enabled", False))
        elif sub == "set_effort":
            effort = req.get("effort", effort)
        elif sub == "stop_task":
            tid = req.get("task_id")
            stopped_tasks.append(tid)
            if len(stopped_tasks) == 2:
                # Emit terminal workflow progress + final text once both tasks stopped
                send({
                    "type": "workflow_progress",
                    "workflow_id": "wf_1",
                    "phase": "complete",
                    "status": "completed",
                    "tasks": [
                        {"id": "sub_1", "title": "Audit auth", "status": "stopped"},
                        {"id": "sub_2", "title": "Audit db", "status": "stopped"}
                    ]
                })
                send({"type": "stream_event", "event": {
                    "type": "content_block_delta",
                    "delta": {"type": "text_delta", "text": f"wf-done:ultra={ultracode}:effort={effort}:stopped={','.join(stopped_tasks)}"}
                }})
                send({"type": "result", "subtype": "success", "is_error": False, "stop_reason": "end_turn"})
    elif t == "user":
        send({
            "type": "workflow_progress",
            "workflow_id": "wf_1",
            "phase": "fan-out",
            "status": "running",
            "tasks": [
                {"id": "sub_1", "title": "Audit auth", "status": "running"},
                {"id": "sub_2", "title": "Audit db", "status": "running"}
            ]
        })
"#;
    let bin = write_executable_script("mock-claude-wf", script);
    let agent = ClaudeAgent::from_harness_config(HarnessConfig::new().with_binary(&bin));

    let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
        .await
        .expect("v2 connect claude wf failed");

    // Verify initialize._meta advertises Claude-only ultracode & dynamic workflows
    let meta = client
        .initialize_response()
        .capabilities
        .meta
        .as_ref()
        .expect("expected capabilities._meta");
    assert_eq!(meta["anthropic"]["ultracode"], true);
    assert_eq!(meta["anthropic"]["dynamicWorkflows"], true);

    let sid = client
        .new_session("/tmp", Vec::new())
        .await
        .expect("new_session");

    // Toggle Ultracode independently of effort level
    client
        .set_thought_level(sid.clone(), "medium")
        .await
        .expect("set_thought_level");
    client
        .set_claude_ultracode(sid.clone(), true)
        .await
        .expect("set_claude_ultracode");

    client
        .send_prompt_text(sid.clone(), "audit entire repo")
        .await
        .expect("send_prompt");

    let mut saw_workflow_meta = false;
    let mut saw_plan = false;
    let mut saw_subagents = std::collections::HashSet::new();
    let mut sent_stops = false;
    let mut final_text = String::new();
    let mut finished = false;

    let res = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while let Some(ev) = events.recv().await {
            match ev {
                ClientEvent::SessionUpdate { session_id, update } if session_id == sid => {
                    match *update {
                        v2::SessionUpdate::ToolCallUpdate(upd) => {
                            if upd
                                .meta
                                .as_opt_ref()
                                .flatten()
                                .is_some_and(|m| m.contains_key("anthropic/workflow"))
                            {
                                saw_workflow_meta = true;
                            }
                        }
                        v2::SessionUpdate::PlanUpdate(_) => {
                            saw_plan = true;
                        }
                        v2::SessionUpdate::SubagentUpdate(sub) => {
                            saw_subagents.insert(sub.session_id.0.to_string());
                            if saw_subagents.len() == 2 && !sent_stops {
                                sent_stops = true;
                                // 1. Standard ACP child session cancel
                                client
                                    .cancel_session(v2::SessionId::new("sub_1"))
                                    .await
                                    .expect("cancel child sub_1");
                                // 2. Spec-compliant `_anthropic/workflow/stop_task` ext RPC
                                client
                                    .stop_claude_workflow_task(&sid, "sub_2")
                                    .await
                                    .expect("stop_task sub_2");
                            }
                        }
                        v2::SessionUpdate::AgentMessageChunk(chunk) => {
                            if let v2::ContentBlock::Text(t) = chunk.content {
                                final_text.push_str(&t.text);
                            }
                        }
                        _ => {}
                    }
                }
                ClientEvent::StateChanged {
                    session_id,
                    snapshot,
                } if session_id == sid
                    && sent_stops
                    && snapshot.is_idle()
                    && !final_text.is_empty() =>
                {
                    assert_eq!(snapshot.active_background_count(), 0);
                    finished = true;
                    break;
                }
                _ => {}
            }
        }
    })
    .await;

    assert!(res.is_ok(), "timed out waiting for claude dynamic workflow");
    assert!(saw_workflow_meta);
    assert!(saw_plan);
    assert!(finished);
    assert_eq!(
        final_text,
        "wf-done:ultra=True:effort=medium:stopped=sub_1,sub_2"
    );

    let _ = client.close_session(sid).await;
    let _ = client.close().await;
    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

#[tokio::test]
async fn codex_switch_from_astra_resets_persistent_to_the_new_model_default() {
    let bin = write_executable_script(
        "mock-codex-effort",
        r#"#!/usr/bin/env python3
import sys, json
def send(**msg):
    print(json.dumps(msg),flush=True)
def model(name, levels, default):
    return dict(model=name,defaultReasoningEffort=default,
                supportedReasoningEfforts=[dict(reasoningEffort=e) for e in levels])
for line in sys.stdin:
    req = json.loads(line)
    method, p = req["method"], req["params"]
    if method == "initialized": continue
    result = {}
    if method == "model/list":
        result = dict(data=[model("gpt-6.3-astra",["high","persistent"],"high"),
                            model("small",["high","low","medium"],"medium")])
    elif method == "thread/start":
        result = dict(thread=dict(id="T"),model="gpt-6.3-astra",approvalPolicy="on-request",
                      approvalsReviewer="user",sandbox=dict(type="workspaceWrite"))
    elif method == "turn/start":
        assert (p["model"],p["effort"]) == ("small","medium")
        send(id=req["id"],result=dict(turn=dict(id="A")))
        send(method="turn/completed",params=dict(threadId="T",turn=dict(id="A",status="completed")))
        continue
    send(id=req["id"],result=result)
"#,
    );
    let agent = CodexAgent::from_harness_config(HarnessConfig::new().with_binary(&bin));
    let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
        .await
        .unwrap();
    let sid = client.new_session("/tmp", vec![]).await.unwrap();
    let persistent = client
        .set_thought_level(sid.clone(), "persistent")
        .await
        .unwrap();
    check_select(&persistent.config_options[0], "model", "gpt-6.3-astra");
    check_select(&persistent.config_options[1], "thought_level", "persistent");
    expect_config_update(&mut events, &sid, &persistent.config_options).await;
    let switched = client
        .set_config_option(sid.clone(), "model", "small")
        .await
        .unwrap();
    assert_eq!(switched.config_options.len(), 2);
    check_select(&switched.config_options[0], "model", "small");
    let levels = check_select(&switched.config_options[1], "thought_level", "medium");
    assert_eq!(
        levels
            .iter()
            .map(|e| e.value.0.as_ref())
            .collect::<Vec<_>>(),
        ["low", "medium", "high"]
    );
    expect_config_update(&mut events, &sid, &switched.config_options).await;
    assert_eq!(
        client
            .set_thought_level(sid.clone(), "persistent")
            .await
            .unwrap_err()
            .code,
        acp::ErrorCode::INVALID_PARAMS
    );
    client.send_prompt_text(sid.clone(), "test").await.unwrap();
    assert_eq!(
        terminal_stop(&mut events, &sid).await,
        Some(v2::StopReason::EndTurn)
    );
    client.close().await.unwrap();
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn codex_persistent_mode_resting_wakeup_and_goals_e2e() {
    let script = r#"#!/usr/bin/env python3
import sys, json, threading, time

lock = threading.Lock()
def send(obj):
    with lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

goal_obj = None

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    m, i, p = msg.get("method"), msg.get("id"), msg.get("params") or {}
    if m == "initialize":
        send({"jsonrpc":"2.0","id":i,"result":{"userAgent":"mock-codex-astra","codexHome":"/tmp","platformFamily":"unix","platformOs":"macos"}})
    elif m == "model/list":
        send({"id":i,"result":{"data":[]}})
    elif m == "thread/start":
        send({"jsonrpc":"2.0","id":i,"result":{"thread":{"id":"th_astra_1"},"approvalPolicy":"on-request","approvalsReviewer":"user","cwd":"/tmp","model":"gpt-6.3-astra","modelProvider":"openai","sandbox":{"type":"workspaceWrite"}}})
    elif m == "thread/goal/set":
        goal_obj = {
            "threadId": p["threadId"],
            "objective": p.get("objective", ""),
            "status": p.get("status", "active"),
            "tokenBudget": p.get("tokenBudget"),
            "tokensUsed": 1000,
            "timeUsedSeconds": 5,
            "createdAt": 1,
            "updatedAt": 1
        }
        send({"jsonrpc":"2.0","id":i,"result":{"goal": goal_obj}})
    elif m == "thread/goal/get":
        send({"jsonrpc":"2.0","id":i,"result":{"goal": goal_obj}})
    elif m == "turn/start":
        tid = p["threadId"]
        effort = p.get("effort", "")
        send({"jsonrpc":"2.0","id":i,"result":{"turn":{"id":"tu_1","status":"inProgress","items":[]}}})
        send({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":tid,"turnId":"tu_1","itemId":"m1","delta":f"pass1:effort={effort}"}})
        send({"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":tid,"turn":{"id":"tu_1","status":"completed","items":[]}}})

        # Simulate GPT-6.3 Astra Resting -> Autonomous Wakeup -> Goal Complete!
        def wakeup(thread_id):
            time.sleep(0.08)
            send({"jsonrpc":"2.0","method":"turn/started","params":{"threadId":thread_id,"turn":{"id":"tu_2","status":"inProgress","items":[]}}})
            send({"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":thread_id,"turnId":"tu_2","itemId":"m2","delta":"|wakeup-verified"}})
            send({"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":thread_id,"turn":{"id":"tu_2","status":"completed","items":[]}}})
            done_goal = dict(goal_obj)
            done_goal["status"] = "complete"
            done_goal["tokensUsed"] = 4200
            send({"jsonrpc":"2.0","method":"thread/goal/updated","params":{"threadId":thread_id,"turnId":"tu_2","goal":done_goal}})
        threading.Thread(target=wakeup, args=(tid,), daemon=True).start()
"#;
    let bin = write_executable_script("mock-codex-astra", script);
    let agent = CodexAgent::from_harness_config(
        HarnessConfig::new()
            .with_binary(&bin)
            .with_model("gpt-6.3-astra"),
    );

    let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
        .await
        .expect("v2 connect codex astra failed");

    // Verify capabilities._meta advertises Codex Persistent Mode
    let meta = client
        .initialize_response()
        .capabilities
        .meta
        .as_ref()
        .expect("expected capabilities._meta");
    assert_eq!(meta["codex"]["persistentMode"], true);

    let sid = client
        .new_session("/tmp", Vec::new())
        .await
        .expect("new_session");

    // Verify Codex rejects Claude-only `ultracode` config option!
    assert!(
        client
            .set_claude_ultracode(sid.clone(), true)
            .await
            .is_err(),
        "Codex must reject Claude-only `ultracode` option"
    );

    // Activate GPT-6.3 Astra Persistent Mode (`thought_level = "persistent"`) + Goal
    client
        .set_thought_level(sid.clone(), "persistent")
        .await
        .expect("set_thought_level persistent");
    let goal_resp = client
        .set_codex_goal(&sid, "Verify overnight test suite", Some(250_000))
        .await
        .expect("set_codex_goal");
    assert_eq!(goal_resp["goal"]["status"], "active");

    client
        .send_prompt_text(sid.clone(), "start persistent check")
        .await
        .expect("send_prompt");

    let mut saw_resting_with_goal = false;
    let mut saw_autonomous_wakeup = false;
    let mut saw_goal_completed = false;
    let mut collected_text = String::new();

    let res = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while let Some(ev) = events.recv().await {
            match ev {
                ClientEvent::StateChanged {
                    session_id,
                    snapshot,
                } if session_id == sid => {
                    let has_persistent_goal = snapshot.background.as_ref().is_some_and(|bg| {
                        bg.iter().any(|item| {
                            matches!(
                                item,
                                v2::BackgroundWork::Other(o) if o.kind == "_codex/persistent_goal"
                            )
                        })
                    });
                    if snapshot.is_idle() && has_persistent_goal && !collected_text.is_empty() {
                        saw_resting_with_goal = true;
                    } else if saw_resting_with_goal
                        && snapshot.foreground == ForegroundState::Running
                        && has_persistent_goal
                    {
                        saw_autonomous_wakeup = true;
                    } else if saw_autonomous_wakeup && snapshot.is_idle() && !has_persistent_goal {
                        saw_goal_completed = true;
                        break;
                    }
                }
                ClientEvent::SessionUpdate { session_id, update } if session_id == sid => {
                    if let v2::SessionUpdate::AgentMessageChunk(chunk) = *update
                        && let v2::ContentBlock::Text(t) = chunk.content
                    {
                        collected_text.push_str(&t.text);
                    }
                }
                _ => {}
            }
        }
    })
    .await;

    assert!(res.is_ok(), "timed out waiting for codex persistent wakeup");
    assert!(
        saw_resting_with_goal,
        "expected Idle/Resting with live _codex/persistent_goal"
    );
    assert!(saw_autonomous_wakeup, "expected autonomous Running wakeup");
    assert!(
        saw_goal_completed,
        "expected goal completion clearing background work"
    );
    assert_eq!(collected_text, "pass1:effort=persistent|wakeup-verified");

    let _ = client.close_session(sid).await;
    let _ = client.close().await;
    let _ = std::fs::remove_dir_all(bin.parent().unwrap());
}

#[tokio::test]
async fn native_v1_negotiates_forms_and_forwards_only_live_sessions() {
    let bin = write_executable_script(
        "mock-native-forms",
        r#"#!/usr/bin/env python3
import json, sys
def send(**msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)

for line in sys.stdin:
    r = json.loads(line)
    p = r["params"]
    if r["method"] == "initialize":
        caps = p["clientCapabilities"]
        send(id=r["id"], result=dict(protocolVersion=1, agentCapabilities={}))
    elif r["method"] == "session/new":
        send(id=r["id"], result=dict(sessionId="s"))
    elif r["method"] == "session/prompt":
        enabled = p["prompt"][0]["text"] == "enabled"
        if enabled:
            assert caps["elicitation"] == {"form": {}}
        else:
            assert "elicitation" not in caps
        for i, scope in enumerate([{"requestId":7}, {"sessionId":"foreign"}, {"sessionId":"s","toolCallId":"t"}]):
            send(id=100+i, method="elicitation/create", params=dict(mode="form", message="Name?",
                requestedSchema={"type":"object","properties":{"name":{"type":"string"}}}, **scope))
            reply = json.loads(sys.stdin.readline())
            expected = dict(action="accept", content={"name":"Ada"}) if enabled and i == 2 else dict(action="cancel")
            assert reply["id"] == 100+i and reply["result"] == expected, reply
        send(id=r["id"], result=dict(stopReason="end_turn"))
"#,
    );
    for enabled in [false, true] {
        let agent = acp_router::HarnessRegistry::build(
            acp_core::HarnessKind::Grok,
            HarnessConfig::new().with_binary(&bin),
        );
        let probe =
            FormProbe::new([serde_json::json!({"action":"accept","content":{"name":"Ada"}})]);
        let mut options = ClientOptions::new();
        if enabled {
            options = options.with_elicitation_handler(probe.clone());
        }
        let word = if enabled { "enabled" } else { "disabled" };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            one_shot_prompt(agent, "/tmp", word, options),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.stop_reason, Some(v2::StopReason::EndTurn));
        let requests = probe.requests.lock().unwrap();
        assert_eq!(requests.len(), usize::from(enabled));
        if enabled {
            assert_eq!(requests[0]["toolCallId"], "t");
        }
    }
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn native_v1_bridge_preserves_sessions_capabilities_and_outcomes() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let bin = write_executable_script("mock-native-v1", include_str!("native_v1.py"));
        for kind in [acp_core::HarnessKind::Grok, acp_core::HarnessKind::Antigravity] {
            let agent = acp_router::HarnessRegistry::build(kind, HarnessConfig::new().with_binary(&bin));
            let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new()).await.unwrap();
            let init = client.initialize_response();
            assert_eq!(init.info.version, "42");
            assert_eq!(init.auth_methods[0].method_id().0.as_ref(), "login");
            assert_eq!(init.capabilities.meta.as_ref().unwrap()["vendor/example"], true);
            let prompt = init.capabilities.session.as_ref().unwrap().prompt.as_ref().unwrap();
            assert!(prompt.audio.is_some() && prompt.image.is_none());
            assert!(client.login("unknown").await.is_err());
            client.login("login").await.unwrap();
            client.logout().await.unwrap();
            let servers = parse_mcp_servers(r#"[
                {"name":"a","type":"stdio","command":"/bin/echo"},
                {"name":"b","type":"stdio","command":"/bin/echo","args":["arg"]},
                {"name":"c","type":"http","url":"https://example.invalid/mcp"},
                {"name":"d","type":"stdio","command":"/bin/echo","args":["arg"],"env":[{"name":"VAR","value":"1"}]}
            ]"#).unwrap();
            let duplicate = vec![servers[0].clone(), servers[0].clone()];
            assert_eq!(client.new_session("/tmp", duplicate).await.unwrap_err().code, acp::ErrorCode::INVALID_PARAMS);
            let new = client.new_session_with_response("/tmp", servers.clone()).await.unwrap();
            let sid = new.session_id;
            assert_eq!(new.config_options[0].config_id.0.as_ref(), "mode");
            let cfg = client.set_config_option(sid.clone(), "mode", "one").await.unwrap();
            assert_eq!(cfg.config_options, new.config_options);
            assert_eq!(client.set_claude_ultracode(sid.clone(), true).await.unwrap_err().code, acp::ErrorCode::INVALID_PARAMS);
            assert_eq!(client.set_thought_level(sid.clone(), "persistent").await.unwrap_err().code, acp::ErrorCode::INVALID_PARAMS);
            assert!(client.set_codex_goal(&sid, "foreign", None).await.is_err());
            for (text, reason) in [
                ("cancelled", v2::StopReason::Cancelled),
                ("refusal", v2::StopReason::Refusal),
                ("max_tokens", v2::StopReason::MaxTokens),
                ("max_turn_requests", v2::StopReason::MaxTurnRequests),
                ("end_turn", v2::StopReason::EndTurn),
                ("permission", v2::StopReason::EndTurn),
            ] {
                client.send_prompt_text(sid.clone(), text).await.unwrap();
                assert_eq!(terminal_stop(&mut events, &sid).await, Some(reason));
            }
            client.close_session(sid.clone()).await.unwrap();
            assert_eq!(client.ext_request("_test/closed", serde_json::json!({})).await.unwrap()["closed"],serde_json::json!(["s1"]));
            assert!(client.send_prompt_text(sid, "closed").await.is_err());
            let replay = |id: &str| v2::ResumeSessionRequest::new(id.to_owned(), "/tmp")
                .mcp_servers(servers.clone()).replay_from(v2::ReplayFrom::Start(v2::ReplayFromStart::new()));
            assert!(client.resume_session_with_request(replay("failed")).await.is_err());
            assert!(client.list_sessions(None).await.unwrap().is_empty());
            let restored = client.resume_session_with_request(replay("past")).await.unwrap();
            assert_eq!(restored.config_options, new.config_options);
            let mut history = Vec::new();
            let mut markers = 0;
            loop {
                if let ClientEvent::SessionUpdate{session_id,update} = events.recv().await.unwrap()
                    && session_id.0.as_ref() == "past" {
                    match *update {
                        v2::SessionUpdate::UserMessageChunk(chunk) | v2::SessionUpdate::AgentMessageChunk(chunk) => {
                            assert_eq!(markers, 0);
                            history.push(chunk.message_id);
                        }
                        v2::SessionUpdate::ReplayComplete(_) => markers += 1,
                        v2::SessionUpdate::StateUpdate(_) => break,
                        _ => {}
                    }
                }
            }
            assert_eq!(history.len(), 4);
            assert_ne!(history[0], history[2]);
            assert_eq!(history[1].0.as_ref(), "original");
            assert_eq!(markers, 1);
            client.resume_session("past", "/tmp", servers).await.unwrap();
            loop {
                if let ClientEvent::SessionUpdate {session_id,update} = events.recv().await.unwrap()
                    && session_id.0.as_ref() == "past" {
                    assert!(matches!(*update, v2::SessionUpdate::StateUpdate(_)));
                    break;
                }
            }
            client.close().await.unwrap();
        }
        std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
    }).await.expect("native bridge stalled");
}

#[tokio::test]
async fn prompt_insertion_is_idempotent_and_close_is_a_wire_boundary() {
    let sink = Arc::new(MemoryTrafficSink::new());
    let agent = RecordingAgent::new(BackendAgent::new(MockBackend::new()), sink.clone());
    let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
        .await
        .unwrap();
    let sid = client.new_session("/tmp", Vec::new()).await.unwrap();
    let req = v2::PromptRequest::new(
        sid.clone(),
        vec![v2::ContentBlock::Text(v2::TextContent::new("WAIT_CANCEL"))],
    )
    .idempotency_key(v2::IdempotencyKey::new("retry").unwrap());
    let first = client.send_prompt(req.clone()).await.unwrap();
    let second = client.send_prompt(req.clone()).await.unwrap();
    assert_eq!(first.message_id, second.message_id);
    assert!(
        client
            .send_prompt_text(sid.clone(), "overlap")
            .await
            .is_err()
    );
    client.close_session(sid.clone()).await.unwrap();
    assert_eq!(
        terminal_stop(&mut events, &sid).await,
        Some(v2::StopReason::Cancelled)
    );
    assert!(client.send_prompt(req).await.is_err());
    assert!(client.set_thought_level(sid.clone(), "low").await.is_err());
    assert!(client.list_sessions(None).await.unwrap().is_empty());
    assert!(client.session_snapshot(sid.0.as_ref()).is_none());
    client.close().await.unwrap();
    let frames: Vec<_> = sink.snapshot().into_iter().map(|r| r.message).collect();
    let updates: Vec<_> = frames
        .iter()
        .filter(|m| m["method"] == "session/update")
        .map(|m| &m["params"]["update"])
        .collect();
    assert_eq!(
        updates
            .iter()
            .filter(|u| u["sessionUpdate"] == "user_message")
            .count(),
        1
    );
    assert_eq!(updates[1]["messageId"], first.message_id.0.as_ref());
    assert_eq!(updates[1]["content"][0]["text"], "WAIT_CANCEL");
    assert_eq!(updates.last().unwrap()["stopReason"], "cancelled");
    let close = frames
        .iter()
        .find(|m| m["method"] == "session/close")
        .unwrap();
    let pos = frames
        .iter()
        .position(|m| m["id"] == close["id"] && m.get("result").is_some())
        .unwrap();
    assert!(
        !frames[pos..]
            .iter()
            .any(|m| m["method"] == "session/update")
    );
}

#[tokio::test]
async fn cancelling_a_turn_cancels_the_pending_wire_permission() {
    struct Pending(Notify);

    #[async_trait]
    impl acp_core::PermissionPolicy for Pending {
        async fn decide(&self, _: &v2::RequestPermissionRequest) -> v2::RequestPermissionResponse {
            self.0.notify_one();
            std::future::pending().await
        }
    }

    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let policy = Arc::new(Pending(Notify::new()));
        let sink = Arc::new(MemoryTrafficSink::new());
        let agent = RecordingAgent::new(BackendAgent::new(MockBackend::new()), sink.clone());
        let (client, mut events) = UniverseClient::connect(
            agent,
            ClientOptions::new().with_permission_policy(policy.clone()),
        )
        .await
        .unwrap();
        let sid = client.new_session("/tmp", vec![]).await.unwrap();
        client
            .send_prompt_text(sid.clone(), "permission")
            .await
            .unwrap();
        policy.0.notified().await;
        client.cancel_session(sid.clone()).await.unwrap();
        assert_eq!(
            terminal_stop(&mut events, &sid).await,
            Some(v2::StopReason::Cancelled)
        );
        let frames = sink.snapshot();
        let request = frames
            .iter()
            .find(|r| r.message["method"] == "session/request_permission")
            .unwrap();
        let cancelled: Vec<_> = frames
            .iter()
            .filter(|r| r.message["method"] == "$/cancel_request")
            .collect();
        assert_eq!(cancelled.len(), 1);
        assert_eq!(
            cancelled[0].message["params"]["requestId"],
            request.message["id"]
        );
        client.close().await.unwrap();
    })
    .await
    .expect("pending permission stalled cancellation");
}

#[tokio::test]
async fn cancelling_a_permission_does_not_wait_for_or_apply_a_late_approval() {
    struct Deferred(Notify);

    #[async_trait]
    impl acp_core::PermissionPolicy for Deferred {
        async fn decide(
            &self,
            req: &v2::RequestPermissionRequest,
        ) -> v2::RequestPermissionResponse {
            self.0.notified().await;
            acp_core::select_by_kind(req, &[v2::PermissionOptionKind::AllowOnce])
        }
    }

    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let policy = Arc::new(Deferred(Notify::new()));
        let (client, mut events) = UniverseClient::connect(
            BackendAgent::new(MockBackend::new()),
            ClientOptions::new().with_permission_policy(policy.clone()),
        )
        .await
        .unwrap();
        let sid = client.new_session("/tmp", Vec::new()).await.unwrap();
        let req = v2::PromptRequest::new(
            sid.clone(),
            vec![v2::ContentBlock::Text(v2::TextContent::new("ping"))],
        )
        .idempotency_key(v2::IdempotencyKey::new("cancelled").unwrap());
        let first = client.send_prompt(req.clone()).await.unwrap();
        loop {
            if let ClientEvent::StateChanged { snapshot, .. } = events.recv().await.unwrap()
                && snapshot.foreground == ForegroundState::RequiresAction
            {
                break;
            }
        }
        client.cancel_session(sid.clone()).await.unwrap();
        loop {
            if let ClientEvent::StateChanged { snapshot, .. } = events.recv().await.unwrap()
                && snapshot.is_idle()
            {
                assert_eq!(snapshot.stop_reason, Some(v2::StopReason::Cancelled));
                break;
            }
        }
        policy.0.notify_one();
        while !matches!(
            events.recv().await.unwrap(),
            ClientEvent::PermissionHandled { .. }
        ) {}
        let retry = client.send_prompt(req).await.unwrap();
        assert_eq!(first.message_id, retry.message_id);
        assert!(client.session_snapshot(&sid.0).unwrap().is_idle());
        client.close().await.unwrap();
    })
    .await
    .expect("pending permission blocked cancellation");
}

#[tokio::test]
async fn legacy_mode_is_session_scoped_and_survives_prompts_and_config_updates() {
    fn check(options: &[v2::SessionConfigOption], id: &str, value: &str) {
        assert_eq!(options.len(), 2);
        assert_eq!(options[0].config_id.0.as_ref(), "other");
        let mode = &options[1];
        assert_eq!(mode.category, Some(v2::SessionConfigOptionCategory::Mode));
        assert_eq!(mode.config_id.0.as_ref(), id);
        let v2::SessionConfigKind::Select(select) = &mode.kind else {
            panic!("missing selector")
        };
        assert_eq!(select.current_value.0.as_ref(), value);
        let v2::SessionConfigSelectOptions::Ungrouped(items) = &select.options else {
            panic!("missing choices")
        };
        assert_eq!(items[1].description.as_deref(), Some("Confirm changes"));
    }
    let bin = write_executable_script(
        "legacy-modes",
        r#"#!/usr/bin/env python3
import json, sys
choices = [dict(id="plan",name="Plan"),dict(id="ask",name="Ask",description="Confirm changes")]
modes = dict(availableModes=choices, currentModeId="plan")
other = dict(id="other",name="Other",type="boolean",currentValue=False)
native = dict(id="native-mode", name="Native mode", category="mode", type="select",
              currentValue="ask", options=[dict(value=x["id"], name=x["name"],description=x.get("description")) for x in choices])
def send(**frame):
    print(json.dumps(dict(jsonrpc="2.0", **frame)), flush=True)
for line in sys.stdin:
    r = json.loads(line)
    p, m = r["params"], r["method"]
    if m == "initialize":
        result = dict(protocolVersion=1, agentCapabilities=dict(loadSession=True))
    elif m == "session/new":
        result = dict(sessionId="fresh", modes=modes, configOptions=[other])
    elif m == "session/load":
        options = [other,native] if p["sessionId"] == "modern" else [other]
        result = dict(modes=modes, configOptions=options)
    elif m == "session/set_mode":
        assert p["sessionId"] in ("fresh","old") and p["modeId"] == "ask"
        result = {}
    elif m == "session/set_config_option":
        if p["sessionId"] == "modern":
            assert p["configId"] == "native-mode" and p["value"] == "ask"
            result = dict(configOptions=[other,native])
        else:
            assert p["configId"] == "other"
            result = dict(configOptions=[other])
    elif m == "session/prompt":
        for update in [dict(sessionUpdate="config_option_update", configOptions=[other]),
                       dict(sessionUpdate="current_mode_update", currentModeId="plan")]:
            send(method="session/update", params=dict(sessionId=p["sessionId"],update=update))
        result = dict(stopReason="end_turn")
    else: raise AssertionError(m)
    send(id=r["id"],result=result)
"#,
    );
    let bridge = acp_core::NativeAcpBridge::custom("legacy", acp::AcpAgentConfig::new(&bin));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (client, mut events) = UniverseClient::connect(bridge, ClientOptions::new())
            .await
            .unwrap();
        let fresh = client
            .new_session_with_response("/tmp", vec![])
            .await
            .unwrap();
        check(&fresh.config_options, "mode", "plan");
        let restored = client.resume_session("old", "/tmp", vec![]).await.unwrap();
        check(&restored.config_options, "mode", "plan");
        let modern = client
            .resume_session("modern", "/tmp", vec![])
            .await
            .unwrap();
        check(&modern.config_options, "native-mode", "ask");
        let result = client
            .set_config_option("modern", "native-mode", "ask")
            .await
            .unwrap();
        check(&result.config_options, "native-mode", "ask");
        for sid in [fresh.session_id, v2::SessionId::new("old")] {
            assert!(
                client
                    .set_config_option(sid.clone(), "mode", true)
                    .await
                    .is_err()
            );
            let set = client
                .set_config_option(sid.clone(), "mode", "ask")
                .await
                .unwrap();
            check(&set.config_options, "mode", "ask");
            let set = client
                .set_config_option(sid.clone(), "other", false)
                .await
                .unwrap();
            check(&set.config_options, "mode", "ask");
            client
                .send_prompt_text(sid.clone(), "switch")
                .await
                .unwrap();
            let mut expected = ["ask", "plan"].into_iter();
            while let Some(event) = events.recv().await {
                if let ClientEvent::SessionUpdate { session_id, update } = event
                    && session_id == sid
                    && let v2::SessionUpdate::ConfigOptionUpdate(cfg) = *update
                {
                    let current = expected.next().unwrap();
                    check(&cfg.config_options, "mode", current);
                    if current == "plan" {
                        break;
                    }
                }
            }
            assert!(expected.next().is_none());
            let set = client.set_config_option(sid, "other", true).await.unwrap();
            check(&set.config_options, "mode", "plan");
        }
        client.close().await.unwrap();
    })
    .await
    .unwrap();
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn usage_updates_reach_v2_before_the_terminal_state() {
    use acp_core::HarnessKind;
    let bin = write_executable_script(
        "usage",
        r#"#!/usr/bin/env python3
import json, sys
def send(**frame):
    print(json.dumps(dict(jsonrpc="2.0", **frame)), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req.get("method")
    if m == "initialize":
        result = dict(protocolVersion=1, agentCapabilities={})
    elif m == "session/new":
        result = dict(sessionId="T")
    elif m == "session/prompt":
        send(method="session/update", params=dict(sessionId="T", update=dict(
            sessionUpdate="usage_update", used=20, size=100,
            cost=dict(amount=0.5, currency="USD"), _meta={"vendor/test":True})))
        result = dict(stopReason="end_turn")
    elif m == "model/list":
        result = dict(data=[])
    elif m == "thread/start":
        result = dict(thread=dict(id="T"), approvalPolicy="on-request",
                      approvalsReviewer="user", sandbox=dict(type="workspaceWrite"))
    elif m == "turn/start":
        send(id=req["id"], result=dict(turn=dict(id="A")))
        send(method="thread/tokenUsage/updated", params=dict(threadId="T", turnId="A",
             tokenUsage=dict(last=dict(totalTokens=20),total=dict(totalTokens=130),modelContextWindow=100)))
        send(method="turn/completed", params=dict(threadId="T",
             turn=dict(id="A",status="completed",usage=dict(inputTokens=18,outputTokens=5))))
        continue
    elif req.get("type") == "control_request" and req["request"]["subtype"] == "initialize":
        send(type="control_response",response=dict(subtype="success",request_id=req["request_id"],response=dict(models=[])))
        continue
    elif req.get("type") == "user":
        send(type="stream_event",event=dict(type="message_start",message=dict(model="m",
             usage=dict(input_tokens=5,cache_creation_input_tokens=3,cache_read_input_tokens=12))))
        send(type="stream_event",event=dict(type="message_delta",usage=dict(output_tokens=3)))
        send(type="result",subtype="success",is_error=False,total_cost_usd=0.5,
             usage=dict(input_tokens=120),modelUsage={"m":dict(contextWindow=100)})
        continue
    else: continue
    send(id=req["id"],result=result)
"#,
    );
    for kind in HarnessKind::ALL {
        let agent =
            acp_router::UniverseAgent::from_config(kind, HarnessConfig::new().with_binary(&bin));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
                .await
                .unwrap();
            let sid = client.new_session("/tmp", vec![]).await.unwrap();
            client.send_prompt_text(sid.clone(), "count").await.unwrap();
            let mut usage = Vec::new();
            while let Some(event) = events.recv().await {
                let ClientEvent::SessionUpdate { session_id, update } = event else {
                    continue;
                };
                assert_eq!(sid, session_id);
                match *update {
                    v2::SessionUpdate::UsageUpdate(update) => usage.push(update),
                    v2::SessionUpdate::StateUpdate(v2::StateUpdate::Idle(idle))
                        if idle.stop_reason.is_some() =>
                    {
                        assert_eq!(idle.stop_reason, Some(v2::StopReason::EndTurn));
                        break;
                    }
                    _ => {}
                }
            }
            let used: Vec<_> = usage
                .iter()
                .filter_map(|u| u.used.value().copied())
                .collect();
            assert_eq!(
                used,
                if kind.is_native_acp() {
                    vec![20]
                } else {
                    vec![20, 23]
                }
            );
            assert_eq!(usage.iter().find_map(|u| u.size.value()), Some(&100));
            if kind != HarnessKind::Codex {
                assert_eq!(usage.last().unwrap().cost.value().unwrap().amount, 0.5);
            }
            if kind.is_native_acp() {
                assert_eq!(usage[0].meta.value().unwrap()["vendor/test"], true);
            }
            client.close().await.unwrap();
        })
        .await
        .unwrap();
    }
    std::fs::remove_dir_all(bin.parent().unwrap()).unwrap();
}
