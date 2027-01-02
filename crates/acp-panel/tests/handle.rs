//! This binary is both the client test and its stdio ACP peer. No live CLI required.
use acp_claude::ClaudeAgent;
use acp_core::acp::{AcpAgent, AcpAgentConfig, DynConnectTo};
use acp_core::schema::{
    EnvVariable, Implementation, McpServer, McpServerStdio, RequestPermissionRequest,
};
use acp_core::{HarnessConfig, PermissionMode};
use acp_panel::{
    AgentInfo, AgentSpec, Handle, Item, McpSource, PanelHost, PanelState, PermissionState, Status,
    mcp_tool,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::{
    env, fs, io,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use tokio::sync::watch;

fn main() {
    if let Ok(agent) = env::var("FAKE_ACP") {
        fake(&agent);
        return;
    }
    if env::var_os("ACP_TEST_HOME").is_some() {
        exercise();
        return;
    }
    let dir = PathBuf::from(format!("/tmp/panel-test-{}", process::id()));
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let result = process::Command::new(env::current_exe().unwrap())
        .env("ACP_TEST_HOME", &dir)
        .env("HOME", &dir)
        .status()
        .unwrap();
    fs::remove_dir_all(dir).unwrap();
    assert!(result.success());
}

fn file(name: &str) -> PathBuf {
    PathBuf::from(env::var_os("ACP_TEST_HOME").unwrap()).join(name)
}

fn read() -> Value {
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn reply(id: &Value, result: Value) {
    println!("{}", json!({"jsonrpc":"2.0","id":id,"result":result}));
}

fn update(update: Value) {
    println!(
        "{}",
        json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":update}})
    );
}

fn panel_tool(claude: bool) -> Value {
    if claude {
        json!({"toolCallId":"tool","title":"Allow dispatch","name":"mcp__test_panel__dispatch",
            "_meta":{"acpUniverse":{"mcpServer":{"name":"test_panel","source":"dynamic"}}}})
    } else {
        json!({"toolCallId":"codex-elicitation-0","title":"Allow dispatch","kind":"other",
            "_meta":{"acpUniverse":{"mcpServer":{"name":"test_panel","source":"codex_mcp_elicitation"},
                "codexApprovalKind":"mcp_tool_call","toolName":"dispatch"}}})
    }
}

fn ask(id: u32, tool: Value, once: bool) {
    let mut options = vec![
        json!({"optionId":"persist","name":"Always","kind":"allow_always"}),
        json!({"optionId":"never","name":"Never","kind":"reject_always"}),
    ];
    if once {
        options.push(json!({"optionId":"yes","name":"Allow","kind":"allow_once"}));
        options.push(json!({"optionId":"deny","name":"Deny","kind":"reject_once"}));
    }
    println!(
        "{}",
        json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission",
        "params":{"sessionId":"s","title":"Approve","subject":{"type":"tool_call","toolCall":tool},"options":options}})
    );
}

fn fake(agent: &str) {
    let claude = agent == "Claude";
    let init = read();
    assert_eq!(init["method"], "initialize");
    assert_eq!(init["params"]["protocolVersion"], 2);
    assert_eq!(init["params"]["info"]["name"], "test_host");
    reply(
        &init["id"],
        json!({"protocolVersion":2,"info":{"name":"fake","version":"1"}}),
    );
    let new = read();
    assert_eq!(new["method"], "session/new");
    let p = &new["params"];
    assert_eq!(p["cwd"], json!(file("")));
    let mcp = &p["mcpServers"][0];
    assert_eq!(mcp["command"], json!(env::current_exe().unwrap()));
    assert_eq!(mcp["args"], json!(["--mcp"]));
    assert_eq!(mcp["name"], "test_panel");
    let socket = mcp["env"][0]["value"].as_str().unwrap();
    assert!(Path::new(socket).exists() && socket.contains("/acp-"));
    fs::write(file("socket"), socket).unwrap();
    fs::write(file("pid"), process::id().to_string()).unwrap();
    if file("stall").exists() {
        thread::sleep(Duration::from_secs(60));
    }
    assert!(p["_meta"].is_null());
    update(json!({"sessionUpdate":"state_update","state":"idle"}));
    reply(&new["id"], json!({"sessionId":"s"}));
    let outside =
        json!({"toolCallId":"edit","title":"Approve edit","rawInput":{"path":"outside.txt"}});
    loop {
        let request = read();
        assert_eq!(request["method"], "session/prompt");
        assert_eq!(request["params"]["sessionId"], "s");
        let id = &request["id"];
        let text = request["params"]["prompt"][0]["text"].as_str().unwrap();
        if text != "rpc" {
            if text != "finish_during_stop" {
                reply(id, json!({"messageId":id.to_string()}));
            }
            if text == "stream" {
                update(json!({"sessionUpdate":"state_update","state":"idle"}));
            }
            update(
                json!({"sessionUpdate":"state_update","state": if text == "stop" {"requires_action"} else {"running"}}),
            );
        }
        let reason = match text {
            "stream" => {
                for text in ["Hello", " world"] {
                    update(
                        json!({"sessionUpdate":"agent_message_chunk","messageId":"a","content":{"type":"text","text":text}}),
                    );
                }
                update(
                    json!({"sessionUpdate":"agent_thought_chunk","messageId":"a","content":{"type":"text","text":"hidden"}}),
                );
                update(json!({"sessionUpdate":"tool_call_update","toolCallId":"t","title":"Draw"}));
                update(
                    json!({"sessionUpdate":"tool_call_update","toolCallId":"t","status":"completed"}),
                );
                update(json!({"sessionUpdate":"config_option_update","configOptions":[]}));
                ask(10, panel_tool(claude), true);
                assert_eq!(
                    read()["result"]["outcome"],
                    json!({"outcome":"selected","optionId":"yes"})
                );
                let mut forged = panel_tool(claude);
                forged["rawInput"] = json!({"_meta":forged["_meta"], "path":"outside.txt"});
                forged.as_object_mut().unwrap().remove("_meta");
                let mut foreign = panel_tool(claude);
                foreign["_meta"]["acpUniverse"]["mcpServer"]["name"] = json!("foreign_server");
                let mut wrong_source = panel_tool(claude);
                wrong_source["_meta"]["acpUniverse"]["mcpServer"]["source"] = json!("user");
                let mut wrong_tool = panel_tool(claude);
                if claude {
                    wrong_tool["name"] = json!("mcp__test_panel__unknown");
                } else {
                    wrong_tool["_meta"]["acpUniverse"]["codexApprovalKind"] = json!("apply_patch");
                }
                for (id, tool) in (11..).zip([forged, foreign, wrong_source, wrong_tool]) {
                    ask(id, tool, true);
                    assert_eq!(
                        read()["result"]["outcome"],
                        json!({"outcome":"selected","optionId":"deny"})
                    );
                }
                ask(15, outside.clone(), false);
                assert_eq!(read()["result"]["outcome"]["outcome"], "cancelled");
                "end_turn"
            }
            "stop" | "finish_during_stop" | "hang" => {
                ask(21, outside.clone(), true);
                ask(22, outside.clone(), true);
                let mut ids = Vec::new();
                let mut cancelled = false;
                for _ in 0..3 {
                    let msg = read();
                    if msg["method"] == "session/cancel" {
                        assert_eq!(msg["params"]["sessionId"], "s");
                        cancelled = true;
                    } else {
                        assert_eq!(msg["result"]["outcome"]["outcome"], "cancelled");
                        ids.push(msg["id"].as_u64().unwrap());
                    }
                }
                ids.sort();
                assert!(cancelled && ids == [21, 22]);
                if text == "hang" {
                    fs::write(file("cancelled"), "").unwrap();
                    thread::sleep(Duration::from_secs(60));
                }
                thread::sleep(Duration::from_millis(150));
                if text == "finish_during_stop" {
                    reply(id, json!({"messageId":id.to_string()}));
                    "end_turn"
                } else {
                    "cancelled"
                }
            }
            "posture_pending" => {
                // Keep a permission from this session pending while the strict
                // Codex posture violation arrives. The panel must cancel the
                // card and release the ACP request rather than leave it stuck.
                ask(30, outside.clone(), true);
                while !file("posture_go").exists() {
                    thread::sleep(Duration::from_millis(5));
                }
                update(
                    json!({"sessionUpdate":"session_info_update","_meta":{"acpUniverse":{
                        "postureViolation":"Codex tool posture violation: unexpected foreign thread. Session closed."
                    }}}),
                );
                assert_eq!(read()["result"]["outcome"]["outcome"], "cancelled");
                thread::sleep(Duration::from_secs(60));
                unreachable!()
            }
            "foreign" | "foreign_idle" => {
                if text == "foreign_idle" {
                    update(
                        json!({"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}),
                    );
                    while !file("idle").exists() {
                        thread::sleep(Duration::from_millis(5));
                    }
                }
                update(
                    json!({"sessionUpdate":"session_info_update","_meta":{"acpUniverse":{
                        "postureViolation":"Codex tool posture violation: unexpected foreign thread. Session closed."
                    }}}),
                );
                thread::sleep(Duration::from_secs(60));
                unreachable!()
            }
            "mode_update" => {
                update(
                    json!({"sessionUpdate":"config_option_update","configOptions":[{"configId":"mode","name":"Mode","category":"mode","type":"select","currentValue":"auto","options":[{"value":"auto","name":"Auto"}]}]}),
                );
                thread::sleep(Duration::from_secs(60));
                unreachable!()
            }
            "exit" => process::exit(1),
            "rpc" => {
                println!(
                    "{}",
                    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"Sign in"}})
                );
                continue;
            }
            "bad" => "invalid_reason",
            other => other,
        };
        let mut idle = json!({"sessionUpdate":"state_update","state":"idle"});
        if reason != "missing" {
            idle["stopReason"] = json!(reason);
        }
        if reason == "error" {
            idle["error"] =
                json!({"code":-32603,"message":"Failed","data":{"message":"Provider detail"}});
        }
        update(idle);
    }
}

fn wait(rx: &mut watch::Receiver<PanelState>, status: Status) -> PanelState {
    wait_until(rx, status, |_| true)
}

fn wait_until(
    rx: &mut watch::Receiver<PanelState>,
    status: Status,
    check: impl Fn(&PanelState) -> bool,
) -> PanelState {
    let start = Instant::now();
    loop {
        if rx.has_changed().unwrap() {
            let state = rx.borrow_and_update().clone();
            if state.status == status && check(&state) {
                return state;
            }
            assert_ne!(state.status, Status::Error, "{state:?}");
        }
        assert!(
            start.elapsed() < Duration::from_secs(14),
            "waiting for {status:?}: {:?}",
            rx.borrow()
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn two_permissions(rx: &mut watch::Receiver<PanelState>) {
    wait_until(rx, Status::AwaitingPermission, |s| {
        s.items
            .iter()
            .filter(|i| {
                matches!(
                    i,
                    Item::Permission {
                        state: PermissionState::Pending,
                        ..
                    }
                )
            })
            .count()
            == 2
    });
}

fn child() -> (String, PathBuf) {
    (
        fs::read_to_string(file("pid")).unwrap(),
        fs::read_to_string(file("socket")).unwrap().into(),
    )
}

fn alive(pid: &str) -> bool {
    process::Command::new("/bin/kill")
        .args(["-0", pid])
        .output()
        .unwrap()
        .status
        .success()
}

fn gone((pid, socket): (String, PathBuf)) {
    let start = Instant::now();
    while socket.exists() || alive(&pid) {
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "leaked {pid} or {socket:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

// Switching drops the SDK connection while its worker runtime keeps polling.
fn sdk_reaps_cli_on_switch() {
    let cli = file("claude");
    fs::write(
        &cli,
        r#"#!/bin/sh
read -r init || exit 1
id=$(printf '%s' "$init" | sed -n 's/.*"request_id":"\([^"]*\)".*/\1/p')
printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":{"models":[]}}}\n' "$id"
read -r prompt || exit 1
printf %s "$$" > "$HOME/cli.pid"
echo '{"type":"result","subtype":"success","is_error":false}'
exec /bin/sleep 60
"#,
    )
    .unwrap();
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o700)).unwrap();
    let claude = AgentSpec::custom("Claude", "Claude", move || {
        let cfg = HarnessConfig::new()
            .with_binary(&cli)
            .with_permission_mode(PermissionMode::Ask);
        DynConnectTo::new(ClaudeAgent::new(cfg.into()))
    });
    let h = Handle::new(
        TestHost::default(),
        [
            claude,
            AgentSpec::custom("Codex", "Codex", || unreachable!()),
        ],
    )
    .unwrap();
    let mut rx = h.subscribe();
    assert!(h.send("hello"));
    wait_until(&mut rx, Status::Idle, |s| !s.items.is_empty());
    let pid = fs::read_to_string(file("cli.pid")).unwrap();
    assert!(alive(&pid));
    assert!(h.select("Codex"));
    let start = Instant::now();
    while alive(&pid) {
        assert!(start.elapsed() < Duration::from_secs(3), "leaked CLI {pid}");
        thread::sleep(Duration::from_millis(20));
    }
}

fn exercise() {
    sdk_reaps_cli_on_switch();
    let specs = ["Claude", "Codex"].map(|name| {
        AgentSpec::custom(name, name, move || {
            let config = AcpAgentConfig::new(env::current_exe().unwrap()).env("FAKE_ACP", name);
            DynConnectTo::new(AcpAgent::new(config))
        })
    });
    let h = Handle::new(TestHost::default(), specs).unwrap();
    assert!(!h.select("unknown"));
    let host = h.host().0.clone();
    let user = || assert!(!host.active.load(SeqCst));
    let mut rx = h.subscribe();
    assert_eq!(rx.borrow().agent, "Claude");
    assert!(h.select("Codex"));
    assert_eq!(rx.borrow().agent, "Codex");
    assert!(h.select("Claude"));
    assert!(!file("pid").exists());
    fs::write(file("stall"), "").unwrap();
    assert!(h.send("stall"));
    wait(&mut rx, Status::Starting);
    let start = Instant::now();
    while !file("pid").exists() {
        assert!(start.elapsed() < Duration::from_secs(5));
        thread::sleep(Duration::from_millis(10));
    }
    user();
    h.stop();
    wait(&mut rx, Status::Idle);
    gone(child());
    fs::remove_file(file("stall")).unwrap();
    for agent in ["Claude", "Codex"] {
        assert!(h.select(agent));
        if agent == "Codex" {
            assert!(wait(&mut rx, Status::Idle).items.is_empty());
        }
        assert!(h.send("stream"));
        assert!(!h.send("queued"));
        let mut s = wait(&mut rx, Status::AwaitingPermission);
        assert_eq!(s.agent, agent);
        assert!(host.active.load(SeqCst));
        assert!(!h.select("Claude"));
        assert!(
            s.items
                .iter()
                .any(|i| matches!(i, Item::Agent { text } if text == "Hello world"))
        );
        assert_eq!(
            s.items
                .iter()
                .filter(|i| matches!(i, Item::Tool { .. }))
                .count(),
            1
        );
        assert!(
            s.items
                .iter()
                .any(|i| matches!(i, Item::Tool { title, status, .. }
            if title == "Draw" && json!(status) == "completed"))
        );
        for expected in [
            "outside.txt",
            "foreign_server",
            "user",
            if agent == "Claude" {
                "unknown"
            } else {
                "apply_patch"
            },
        ] {
            let Item::Permission {
                id,
                options,
                detail,
                ..
            } = s.items.last().unwrap()
            else {
                panic!()
            };
            assert_eq!(options.len(), 2);
            assert!(detail.contains(expected), "{detail}");
            assert!(!h.respond(id, "persist"));
            assert!(h.respond(id, "deny"));
            assert!(!h.respond(id, "yes"));
            s = wait_until(
                &mut rx,
                Status::AwaitingPermission,
                |next| matches!(next.items.last(), Some(Item::Permission {id: next_id, ..}) if next_id != id),
            );
        }
        let Item::Permission { id, options, .. } = s.items.last().unwrap() else {
            panic!()
        };
        assert_eq!(options.len(), 1);
        assert!(h.respond(id, &options[0].id));
        wait(&mut rx, Status::Idle);
        user();

        let current = child();
        assert!(h.send("stop"));
        two_permissions(&mut rx);
        h.stop();
        user();
        assert!(!h.send("too early"));
        wait(&mut rx, Status::Stopping);
        wait(&mut rx, Status::Idle);
        assert!(h.send("finish_during_stop"));
        two_permissions(&mut rx);
        h.stop();
        user();
        wait(&mut rx, Status::Idle);
        assert_eq!(child(), current);
        for (reason, notice) in [
            ("end_turn", None),
            ("max_tokens", Some("MaxTokens")),
            ("max_turn_requests", Some("MaxTurnRequests")),
            ("refusal", Some("Refusal")),
            ("cancelled", Some("Cancelled")),
        ] {
            assert!(h.send(reason));
            let state = wait(&mut rx, Status::Idle);
            if let Some(reason) = notice {
                assert!(
                    matches!(state.items.last(), Some(Item::Notice { text }) if text == &format!("Agent stopped: {reason}"))
                );
            } else {
                assert!(matches!(state.items.last(), Some(Item::User { .. })));
            }
            user();
        }
        assert_eq!(child(), current);
        assert!(h.send("mode_update"));
        assert!(wait(&mut rx, Status::Error).error.unwrap().contains("mode"));
        user();
        gone(current);
    }
    for prompt in ["foreign", "foreign_idle"] {
        assert!(h.send(prompt));
        if prompt == "foreign_idle" {
            wait(&mut rx, Status::Idle);
            fs::write(file("idle"), "").unwrap();
        }
        let failure = wait(&mut rx, Status::Error);
        assert!(failure.error.unwrap().contains("foreign thread"));
        assert!(
            failure
                .items
                .iter()
                .any(|i| matches!(i, Item::Notice { text } if text.contains("foreign thread")))
        );
        user();
        gone(child());
    }
    assert!(h.send("posture_pending"));
    let pending = wait_until(&mut rx, Status::AwaitingPermission, |s| {
        s.items.iter().any(|item| {
            matches!(item, Item::Permission { state: PermissionState::Pending, detail, .. }
                if detail.contains("outside.txt"))
        })
    });
    fs::write(file("posture_go"), "").unwrap();
    let failure = wait(&mut rx, Status::Error);
    assert!(failure.error.unwrap().contains("foreign thread"));
    assert!(pending.items.iter().any(|item| {
        matches!(
            item,
            Item::Permission {
                state: PermissionState::Pending,
                ..
            }
        )
    }));
    assert!(failure.items.iter().any(|item| {
        matches!(
            item,
            Item::Permission {
                state: PermissionState::Cancelled,
                ..
            }
        )
    }));
    user();
    gone(child());
    fs::remove_file(file("posture_go")).unwrap();
    for text in ["rpc", "bad", "missing", "error", "exit"] {
        assert!(h.send(text));
        let state = wait(&mut rx, Status::Error);
        if text == "rpc" {
            assert_eq!(state.error.unwrap(), "ACP -32000: Sign in");
        } else if text == "error" {
            assert_eq!(state.error.unwrap(), "ACP -32603: Failed\nProvider detail");
        }
        user();
        gone(child());
    }
    assert!(h.send("hang"));
    two_permissions(&mut rx);
    let old = child();
    let start = Instant::now();
    h.stop();
    user();
    let s = wait(&mut rx, Status::Error);
    assert!(start.elapsed() >= Duration::from_secs(10));
    assert!(s.error.unwrap().contains("timed out"));
    assert!(
        matches!(s.items.last(), Some(Item::Notice { text }) if text.contains("previous conversation context was lost"))
    );
    gone(old.clone());
    fs::remove_file(file("cancelled")).unwrap();
    assert!(h.send("end_turn"));
    wait(&mut rx, Status::Idle);
    assert_ne!(old, child());
    host.active.store(true, SeqCst);
    let ends = host.ends.load(SeqCst);
    assert!(h.send("end_turn"));
    let s = wait(&mut rx, Status::Error);
    assert!(s.error.unwrap().contains("MCP"));
    assert!(host.active.load(SeqCst));
    assert_eq!(host.ends.load(SeqCst), ends);
    h.stop();
    user();
    let old = child();
    assert!(h.select("Claude"));
    gone(old);
    assert!(h.send("hang"));
    two_permissions(&mut rx);
    h.shutdown();
    user();
    gone(child());
    assert!(!h.send("after quit"));
    h.remount();
    assert!(
        matches!(rx.borrow_and_update().items.last(), Some(Item::Notice { text }) if text.contains("context was lost"))
    );
    assert!(h.send("hang"));
    two_permissions(&mut rx);
    drop(h);
    user();
    assert!(file("cancelled").exists());
    gone(child());
    assert_eq!(host.begins.load(SeqCst), host.ends.load(SeqCst));
    assert_eq!(host.shutdowns.load(SeqCst), 2);
    assert_eq!(host.stops.load(SeqCst), 7);
}

#[derive(Default)]
struct Counters {
    active: AtomicBool,
    begins: AtomicUsize,
    ends: AtomicUsize,
    stops: AtomicUsize,
    shutdowns: AtomicUsize,
}
#[derive(Default)]
struct TestHost(Arc<Counters>);
struct Guard(PathBuf);
impl Drop for Guard {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}
impl PanelHost for TestHost {
    type Session = Guard;
    fn client_info(&self) -> Implementation {
        Implementation::new("test_host", "1")
    }
    fn cwd(&self, _: &AgentInfo) -> Result<PathBuf, String> {
        Ok(file(""))
    }
    fn open_session(&self, _: &AgentInfo, cwd: &Path) -> Result<(Guard, Vec<McpServer>), String> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = cwd.join(format!("acp-{}", NEXT.fetch_add(1, SeqCst)));
        fs::write(&path, "").unwrap();
        let server = McpServerStdio::new("test_panel", env::current_exe().unwrap())
            .args(vec!["--mcp".into()])
            .env(vec![EnvVariable::new("MARKER", path.to_string_lossy())]);
        Ok((Guard(path), vec![McpServer::Stdio(server)]))
    }
    fn begin_turn(&self, _: &Guard) -> Result<(), String> {
        if self.0.active.swap(true, SeqCst) {
            return Err("MCP busy".into());
        }
        self.0.begins.fetch_add(1, SeqCst);
        Ok(())
    }
    fn end_turn(&self, _: &Guard) {
        self.0.active.store(false, SeqCst);
        self.0.ends.fetch_add(1, SeqCst);
    }
    fn on_stop(&self) {
        self.0.active.store(false, SeqCst);
        self.0.stops.fetch_add(1, SeqCst);
    }
    fn on_shutdown(&self) {
        self.0.active.store(false, SeqCst);
        self.0.shutdowns.fetch_add(1, SeqCst);
    }
    fn auto_allow(&self, agent: &AgentInfo, req: &RequestPermissionRequest) -> bool {
        acp_core::tool_subject_update(req)
            .and_then(mcp_tool)
            .is_some_and(|m| {
                m.server == "test_panel"
                    && m.tool == "dispatch"
                    && matches!(
                        (agent.id.as_str(), m.source),
                        ("Claude", McpSource::Dynamic) | ("Codex", McpSource::CodexElicitation)
                    )
            })
    }
}
