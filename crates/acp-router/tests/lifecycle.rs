#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use acp_core::acp::{self, DynConnectTo, schema::ProtocolVersion};
use acp_core::acp_v2::{ConnectionTo, Responder};
use acp_core::schema as v2;
use acp_core::{HarnessConfig, HarnessKind, parse_mcp_servers};
use acp_router::{ClaudeAgent, ClientEvent, ClientOptions, CodexAgent, UniverseClient};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

const SECOND: Duration = Duration::from_secs(1);

struct Fixture(PathBuf);

impl Fixture {
    fn new(case: &str, codex: bool) -> (Self, DynConnectTo<acp::Client>) {
        let dir = std::env::temp_dir().join(format!("acp-{}-{case}-{codex}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let bin = dir.join("cli");
        fs::write(&bin, include_str!("lifecycle.py")).unwrap();
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
        let mut config = HarnessConfig::new().with_binary(&bin).with_cwd(&dir);
        config.env.insert("CASE".into(), case.into());
        if case == "privacy" {
            config
                .env
                .insert("SOCKET".into(), "/tmp/SENTINEL-env.sock".into());
            config.extra_args.push("SENTINEL-argv".into());
        }
        let agent = if codex {
            DynConnectTo::new(CodexAgent::from_harness_config(config))
        } else {
            DynConnectTo::new(ClaudeAgent::from_harness_config(config))
        };
        (Self(dir), agent)
    }

    async fn wait_file(&self, name: &str) {
        while !self.0.join(name).exists() {
            sleep(Duration::from_millis(10)).await;
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn alive(pid: &str) -> bool {
    std::process::Command::new("/bin/kill")
        .args(["-0", pid])
        .output()
        .unwrap()
        .status
        .success()
}

#[tokio::test]
async fn finite_probe_reaps_wrappers_and_bounds_stderr() {
    let (fixture, _) = Fixture::new("probe", true);
    let config = HarnessConfig::new()
        .with_command_wrapper(["/bin/sh", "-c", r#"exec "$@""#, "wrapper"])
        .with_cwd(&fixture.0);
    let options = acp_core::SpawnOptions::from(&config);
    let output = options
        .output(
            std::path::Path::new("/bin/sh"),
            &["-c".into(), "printf '%08000dend' 0 >&2; exit 3".into()],
            SECOND,
        )
        .await
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(output.stderr.len(), 4096);
    assert!(output.stderr.ends_with(b"end"));
    let error = options
        .output(
            std::path::Path::new("/bin/sh"),
            &[
                "-c".into(),
                r#"trap '' TERM; /bin/sleep 30 & echo $$ $! > pids; wait"#.into(),
            ],
            Duration::from_millis(500),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, acp_core::CoreError::Io(err) if err.kind() == std::io::ErrorKind::TimedOut)
    );
    let pids = fs::read_to_string(fixture.0.join("pids")).unwrap();
    assert!(!pids.split_whitespace().any(alive), "probe left {pids}");
}

#[tokio::test]
async fn launch_options_and_awaited_connection_close() {
    assert!(std::env::var_os("HOME").is_some());
    for kind in HarnessKind::ALL {
        let (fixture, _) = Fixture::new("launch", kind == HarnessKind::Codex);
        let config = HarnessConfig::new()
            .with_binary(fixture.0.join("cli"))
            .with_cwd(&fixture.0)
            .with_clear_env(true)
            .with_env("PATH", std::env::var("PATH").unwrap())
            .with_env("CASE", "drop-launch")
            .with_command_wrapper([
                "/bin/sh",
                "-ec",
                r#"test -z "$HOME" && test "$CASE" = drop-launch && test "$1" -ef "./cli" || exit 42
                   printf '%s\n' "$0" "$2" > wrapped
                   exec "$@""#,
                "prefix with spaces",
            ]);
        let agent = acp_router::UniverseAgent::from_config(kind, config);
        timeout(5 * SECOND, async {
            let (client, _) = UniverseClient::connect(agent, ClientOptions::new())
                .await
                .unwrap();
            client.new_session("/tmp", vec![]).await.unwrap();
            fixture.wait_file("pids").await;
            let wrapped = fs::read_to_string(fixture.0.join("wrapped")).unwrap();
            assert_eq!(wrapped.lines().next(), Some("prefix with spaces"));
            assert_eq!(
                wrapped.lines().nth(1),
                Some(match kind {
                    HarnessKind::Claude => "-p",
                    HarnessKind::Codex => "app-server",
                    HarnessKind::Antigravity => "acp",
                    HarnessKind::Grok => "agent",
                })
            );
            let pids = fs::read_to_string(fixture.0.join("pids")).unwrap();
            assert!(pids.split_whitespace().all(alive));
            client.close().await.unwrap();
            assert!(fixture.0.join("term").exists());
            assert!(!pids.split_whitespace().any(alive), "{kind} left {pids}");
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn custom_native_bridge_observes_lines_without_unlocking_grok() {
    use acp::{AcpAgentConfig, LineDirection};
    let (fixture, _) = Fixture::new("custom", false);
    let config = AcpAgentConfig::new(fixture.0.join("cli"))
        .arg("custom")
        .env("CASE", "custom")
        .env("PATH", std::env::var("PATH").unwrap());
    let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = lines.clone();
    let bridge = acp_router::NativeAcpBridge::custom("My Agent", config)
        .with_cwd(&fixture.0)
        .with_clear_env(true)
        .with_command_wrapper([
            "/bin/sh",
            "-ec",
            r#"test -z "$HOME"; test "$1" -ef ./cli; echo observer >&2; exec "$@""#,
            "wrapper",
        ])
        .with_observer(Arc::new(move |line, dir| {
            observed.lock().unwrap().push((line.to_owned(), dir));
        }));
    assert!(bridge.kind().is_none());
    let (client, _) = UniverseClient::connect(bridge, ClientOptions::new())
        .await
        .unwrap();
    assert_eq!(client.initialize_response().info.name, "My Agent");
    assert_eq!(
        client
            .ext_request("_x.ai/test", serde_json::json!({}))
            .await
            .unwrap_err()
            .code,
        acp::ErrorCode::METHOD_NOT_FOUND
    );
    client.close().await.unwrap();
    let lines = lines.lock().unwrap();
    assert!(
        lines
            .iter()
            .any(|(line, dir)| *dir == LineDirection::Stdin && line.contains("initialize"))
    );
    assert!(
        lines
            .iter()
            .any(|(line, dir)| *dir == LineDirection::Stdout && line.contains("protocolVersion"))
    );
    assert!(
        lines
            .iter()
            .any(|(line, dir)| *dir == LineDirection::Stderr && line == "observer")
    );
}

#[tokio::test]
async fn startup_and_turn_exit_include_bounded_stderr() {
    for kind in HarnessKind::ALL {
        let (fixture, _) = Fixture::new("diagnostics", kind == HarnessKind::Codex);
        for startup in [false, true] {
            let bin = fixture.0.join("cli");
            fs::write(
                &bin,
                format!(
                    r#"#!/usr/bin/env python3
import json, sys
if not {startup}:
    for line in sys.stdin:
        req = json.loads(line)
        method = req.get("method")
        if method in ["session/prompt", "turn/start"] or req.get("type") == "user": break
        if method == "initialize": result = dict(protocolVersion=1, agentCapabilities={{}})
        elif req.get("type") == "control_request" and req["request"]["subtype"] == "initialize":
            print(json.dumps(dict(type="control_response", response=dict(subtype="success",
                  request_id=req["request_id"], response=dict(models=[])))), flush=True)
            continue
        elif method == "session/new": result = dict(sessionId="T")
        elif method == "model/list":
            result = dict(data=[])
        elif method == "thread/start":
            result = dict(thread=dict(id="T"), approvalPolicy="on-request",
                          approvalsReviewer="user", sandbox=dict(type="workspaceWrite"))
        else: continue
        print(json.dumps(dict(jsonrpc="2.0", id=req["id"], result=result)), flush=True)
sys.stderr.write("discarded" + "x"*10000 + "final diagnostic")
sys.exit(2)
"#,
                    startup = if startup { "True" } else { "False" }
                ),
            )
            .unwrap();
            let agent =
                acp_router::UniverseAgent::from_config(kind, HarnessConfig::new().with_binary(bin));
            let result = UniverseClient::connect(agent, ClientOptions::new()).await;
            let detail = if startup && kind != HarnessKind::Claude {
                format!("{:?}", result.err().expect("initialize should fail"))
            } else {
                let (client, mut events) = result.unwrap();
                let sid = client.new_session("/tmp", vec![]).await.unwrap();
                client.send_prompt_text(sid.clone(), "hi").await.unwrap();
                let stop = timeout(3 * SECOND, await_terminal(&mut events, &sid))
                    .await
                    .unwrap();
                client.close().await.unwrap();
                format!("{stop:?}")
            };
            assert!(detail.contains("final diagnostic"), "{kind} {detail}");
            assert!(!detail.contains("discarded"));
        }
    }
}

/// Send a prompt and wait for the terminal idle stop reason. Returns `None` if
/// the event stream closed before an idle state (upstream connection died).
async fn await_terminal(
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

async fn drop_connection(case: &'static str, codex: bool) {
    let (fixture, agent) = Fixture::new(case, codex);
    let ready = Arc::new(Notify::new());
    let permission = ready.clone();
    let idle = ready.clone();
    let cwd = fixture.0.clone();
    let mut driver = Box::pin(
        acp::Client
            .v2()
            .on_receive_request(
                async move |_req: v2::RequestPermissionRequest,
                            _responder: Responder<v2::RequestPermissionResponse>,
                            _cx: ConnectionTo<acp::Agent>| {
                    permission.notify_one();
                    std::future::pending::<acp::Result<()>>().await
                },
                acp::on_receive_request!(),
            )
            .connect_with(agent, async move |cx: ConnectionTo<acp::Agent>| {
                let init = v2::InitializeRequest::new(
                    ProtocolVersion::V2,
                    v2::Implementation::new("lifecycle", "0.0.0"),
                );
                let _ = cx.send_initialize(init).block_task().await?;
                let new = cx
                    .send_request(v2::NewSessionRequest::new(cwd))
                    .block_task()
                    .await?;
                if case == "drop-idle" {
                    idle.notify_one();
                    std::future::pending::<()>().await;
                }
                cx.send_request(v2::PromptRequest::new(
                    new.session_id,
                    vec![v2::ContentBlock::Text(v2::TextContent::new("ping"))],
                ))
                .block_task()
                .await?;
                // Keep the connection (and its process group) alive until the test drops it.
                std::future::pending::<()>().await;
                #[allow(unreachable_code)]
                Ok(())
            }),
    );
    let setup = async {
        fixture.wait_file("pids").await;
        match case {
            "drop-init" => fixture.wait_file("init").await,
            "drop-hung" => fixture.wait_file("prompt").await,
            _ => ready.notified().await,
        }
    };
    tokio::select! {
        result = &mut driver => panic!("driver ended early: {result:?}"),
        result = timeout(5 * SECOND, setup) => result.unwrap(),
    }
    let pids = fs::read_to_string(fixture.0.join("pids")).unwrap();
    assert_eq!(pids.split_whitespace().count(), 2);
    assert!(pids.split_whitespace().all(alive));
    drop(driver);
    timeout(3 * SECOND, async {
        while pids.split_whitespace().any(alive) {
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{case}, codex={codex}, leaked PID(s) {pids}"));
    assert!(fixture.0.join("term").exists(), "missing TERM before KILL");
}

#[tokio::test]
async fn disconnect_reaps_cli_and_grandchild_on_a_live_runtime() {
    drop_connection("drop-init", true).await;
    for case in ["drop-idle", "drop-permission", "drop-hung"] {
        for codex in [false, true] {
            drop_connection(case, codex).await;
        }
    }
}

#[tokio::test]
async fn claude_resume_reaps_the_replaced_session_process() {
    let (fixture, agent) = Fixture::new("drop-resume", false);
    timeout(5 * SECOND, async {
        let (client, _) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let sid = client.new_session(&fixture.0, vec![]).await.unwrap();
        fixture.wait_file("pids").await;
        let file = fixture.0.join("pids");
        let first = fs::read_to_string(&file).unwrap();
        fs::remove_file(&file).unwrap();
        client
            .resume_session(sid, &fixture.0, vec![])
            .await
            .unwrap();
        assert!(!first.split_whitespace().any(alive), "resume left {first}");
        fixture.wait_file("pids").await;
        let second = fs::read_to_string(file).unwrap();
        assert!(second.split_whitespace().all(alive));
        client.close().await.unwrap();
        assert!(!second.split_whitespace().any(alive), "close left {second}");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn close_reaps_running_session_without_disconnecting() {
    for codex in [false, true] {
        let (fixture, agent) = Fixture::new("drop-close", codex);
        let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let sid = client.new_session(&fixture.0, Vec::new()).await.unwrap();
        client.send_prompt_text(sid.clone(), "hang").await.unwrap();
        timeout(3 * SECOND, fixture.wait_file("prompt"))
            .await
            .unwrap();
        let pids = fs::read_to_string(fixture.0.join("pids")).unwrap();
        assert_eq!(pids.split_whitespace().count(), 2);
        assert!(pids.split_whitespace().all(alive));
        assert!(
            client
                .send_prompt_text(sid.clone(), "overlap")
                .await
                .is_err()
        );

        timeout(3 * SECOND, client.close_session(sid.clone()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            timeout(SECOND, await_terminal(&mut events, &sid))
                .await
                .unwrap(),
            Some(v2::StopReason::Cancelled)
        );
        assert!(client.send_prompt_text(sid.clone(), "stale").await.is_err());
        assert!(client.list_sessions(None).await.unwrap().is_empty());
        timeout(3 * SECOND, async {
            while pids.split_whitespace().any(alive) {
                sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("close leaked PID(s) {pids}"));
        client.close_session(sid).await.unwrap();
        let fresh = client.new_session(&fixture.0, Vec::new()).await.unwrap();
        client.close_session(fresh).await.unwrap();
        client.close().await.unwrap();
    }
}

#[tokio::test]
async fn shared_codex_close_interrupts_a_pending_start_and_only_detaches_its_thread() {
    let (fixture, agent) = Fixture::new("shared", true);
    timeout(8 * SECOND, async {
        let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let first = client.new_session(&fixture.0, Vec::new()).await.unwrap();
        let other = client.new_session(&fixture.0, Vec::new()).await.unwrap();
        client.set_codex_goal(&first, "test", None).await.unwrap();
        client
            .send_prompt_text(first.clone(), "ping")
            .await
            .unwrap();
        fixture.wait_file("starting").await;
        client.close_session(first.clone()).await.unwrap();
        assert_eq!(
            await_terminal(&mut events, &first).await,
            Some(v2::StopReason::Cancelled)
        );
        assert_eq!(
            fs::read_to_string(fixture.0.join("interrupts")).unwrap(),
            "interrupt\n"
        );
        assert!(fixture.0.join("unsubscribed").exists());
        assert!(client.get_codex_goal(&first).await.is_err());
        client
            .send_prompt_text(other.clone(), "still attached")
            .await
            .unwrap();
        assert_eq!(
            await_terminal(&mut events, &other).await,
            Some(v2::StopReason::EndTurn)
        );
        client.close_session(other).await.unwrap();
        client.close().await.unwrap();
    })
    .await
    .expect("shared server stalled on close");
}

#[tokio::test]
async fn early_cancel_interrupts_once_and_stale_completion_cannot_end_next_turn() {
    for case in ["cancel-reply", "cancel-event"] {
        let (fixture, agent) = Fixture::new(case, true);
        let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let sid = client.new_session(&fixture.0, Vec::new()).await.unwrap();
        let cancel = async {
            fixture.wait_file("starting").await;
            client.cancel_session(sid.clone()).await.unwrap();
            client.cancel_session(sid.clone()).await.unwrap();
        };
        client.send_prompt_text(sid.clone(), "ping").await.unwrap();
        let (stop, ()) = tokio::join!(
            timeout(3 * SECOND, await_terminal(&mut events, &sid)),
            cancel
        );
        let stop = stop
            .expect("terminal timeout")
            .expect("event stream closed");
        assert_eq!(stop, v2::StopReason::Cancelled);

        client
            .send_prompt_text(sid.clone(), "resume")
            .await
            .unwrap();
        let next = timeout(SECOND, await_terminal(&mut events, &sid))
            .await
            .unwrap()
            .expect("event stream closed");
        assert_eq!(next, v2::StopReason::EndTurn);
        assert_eq!(
            fs::read_to_string(fixture.0.join("interrupts")).unwrap(),
            "interrupt\n"
        );
        client.close().await.unwrap();
    }
}

#[tokio::test]
async fn exit_and_eof_fail_pending_and_future_requests() {
    let (_fixture, agent) = Fixture::new("before-init", true);
    assert!(
        timeout(SECOND, UniverseClient::connect(agent, ClientOptions::new()))
            .await
            .unwrap()
            .is_err()
    );
    for case in ["after-turn", "mid-prompt", "eof", "inherited"] {
        for codex in [false, true] {
            let (fixture, agent) = Fixture::new(case, codex);
            let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
                .await
                .unwrap();
            let sid = client.new_session(&fixture.0, Vec::new()).await.unwrap();
            client.send_prompt_text(sid.clone(), "ping").await.unwrap();
            let first = timeout(SECOND, await_terminal(&mut events, &sid))
                .await
                .unwrap();
            if case == "after-turn" {
                assert_eq!(first, Some(v2::StopReason::EndTurn));
            } else {
                // Process dies mid-turn: the stream closes or reports an error stop reason.
                let failed = first
                    .as_ref()
                    .is_none_or(|r| matches!(r, v2::StopReason::Error(_)));
                assert!(failed, "expected failure for {case}, got {first:?}");
            }
            sleep(Duration::from_millis(150)).await;
            if codex {
                assert!(
                    timeout(SECOND, client.new_session(&fixture.0, Vec::new()))
                        .await
                        .unwrap()
                        .is_err()
                );
            } else {
                assert!(
                    client
                        .set_config_option(sid.clone(), "thought_level", "low")
                        .await
                        .is_err()
                );
                assert!(
                    client
                        .set_config_option(sid.clone(), "ultracode", false)
                        .await
                        .is_err()
                );
            }
            client
                .send_prompt_text(sid.clone(), "again")
                .await
                .expect("v2 prompt acceptance");
            let again = timeout(SECOND, await_terminal(&mut events, &sid))
                .await
                .unwrap();
            let failed = again
                .as_ref()
                .is_none_or(|r| matches!(r, v2::StopReason::Error(_)));
            assert!(failed, "expected follow-up turn to fail, got {again:?}");
            client.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn cli_diagnostics_do_not_echo_argv_env_or_mcp() {
    let (capture, _) = Fixture::new("capture", false);
    let logs = capture.0.join("tracing.log");
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("acp_core=trace,acp_claude=trace,acp_codex=trace")
        .with_writer(fs::File::create(&logs).unwrap())
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();
    for codex in [false, true] {
        let (fixture, agent) = Fixture::new("privacy", codex);
        let (client, mut events) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let servers = parse_mcp_servers(r#"{"mcpServers":{"private":{"command":"bridge","env":{"PATH_SOCKET":"/tmp/SENTINEL-mcp.sock"}}}}"#).unwrap();
        let sid = client.new_session(&fixture.0, servers).await.unwrap();
        for attempt in 0..2 {
            client.send_prompt_text(sid.clone(), "ping").await.unwrap();
            let stop = timeout(SECOND, await_terminal(&mut events, &sid))
                .await
                .unwrap()
                .expect("event stream closed");
            let data = format!("{stop:?}");
            assert!(!data.contains("SENTINEL") && data.len() < 1024);
            if attempt == 0 {
                assert!(data.contains("turn failed"));
            }
        }
        client.close().await.unwrap();
    }
    let log = fs::read_to_string(logs).unwrap();
    assert!(log.contains("spawning JSON-lines subprocess"));
    assert!(log.contains("ignoring non-JSON"));
    assert!(
        !log.contains("SENTINEL") && !log.contains("mcpServers") && !log.contains("xxxxxxxxxx")
    );
}
