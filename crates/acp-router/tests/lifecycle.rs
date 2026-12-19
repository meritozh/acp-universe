#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use acp_core::acp::{self, DynConnectTo, schema::ProtocolVersion, v1::ConnectionTo};
use acp_core::schema::{
    InitializeRequest, NewSessionRequest, PromptRequest, RequestPermissionRequest, StopReason,
};
use acp_core::{HarnessConfig, parse_mcp_servers};
use acp_router::{ClaudeAgent, ClientOptions, CodexAgent, UniverseClient};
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
        let mut config = HarnessConfig::new().with_binary(bin).with_cwd(&dir);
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

async fn drop_connection(case: &'static str, codex: bool) {
    let (fixture, agent) = Fixture::new(case, codex);
    let ready = Arc::new(Notify::new());
    let permission = ready.clone();
    let idle = ready.clone();
    let cwd = fixture.0.clone();
    let mut driver = Box::pin(
        acp::Client
            .v1()
            .on_receive_request(
                async move |_req: RequestPermissionRequest, _responder, _cx| {
                    permission.notify_one();
                    std::future::pending::<acp::Result<()>>().await
                },
                acp::on_receive_request!(),
            )
            .connect_with(agent, async move |cx: ConnectionTo<acp::Agent>| {
                cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let new = cx
                    .send_request(NewSessionRequest::new(cwd))
                    .block_task()
                    .await?;
                if case == "drop-idle" {
                    idle.notify_one();
                    std::future::pending::<()>().await;
                }
                cx.send_request(PromptRequest::new(new.session_id, vec!["ping".into()]))
                    .block_task()
                    .await?;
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
async fn early_cancel_interrupts_once_and_stale_completion_cannot_end_next_turn() {
    for case in ["cancel-reply", "cancel-event"] {
        let (fixture, agent) = Fixture::new(case, true);
        let (client, _) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let sid = client.new_session(&fixture.0).await.unwrap();
        let cancel = async {
            fixture.wait_file("starting").await;
            client.cancel(sid.clone()).await.unwrap();
            client.cancel(sid.clone()).await.unwrap();
        };
        let (result, ()) = timeout(3 * SECOND, async {
            tokio::join!(client.prompt_text(sid.clone(), "ping"), cancel)
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap().stop_reason, StopReason::Cancelled);
        let next = timeout(SECOND, client.prompt_text(sid, "resume"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.stop_reason, StopReason::EndTurn);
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
            let (client, _) = UniverseClient::connect(agent, ClientOptions::new())
                .await
                .unwrap();
            let sid = client.new_session(&fixture.0).await.unwrap();
            let first = timeout(SECOND, client.prompt_text(sid.clone(), "ping"))
                .await
                .unwrap();
            if case == "after-turn" {
                assert_eq!(first.unwrap().stop_reason, StopReason::EndTurn);
            } else {
                assert!(first.is_err());
            }
            sleep(Duration::from_millis(150)).await;
            if codex {
                assert!(
                    timeout(SECOND, client.new_session(&fixture.0))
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
            assert!(
                timeout(SECOND, client.prompt_text(sid, "again"))
                    .await
                    .unwrap()
                    .is_err()
            );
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
        let (client, _) = UniverseClient::connect(agent, ClientOptions::new())
            .await
            .unwrap();
        let servers = parse_mcp_servers(r#"{"mcpServers":{"private":{"command":"bridge","env":{"PATH_SOCKET":"/tmp/SENTINEL-mcp.sock"}}}}"#).unwrap();
        let sid = client
            .new_session_with_mcp(&fixture.0, servers)
            .await
            .unwrap();
        for attempt in 0..2 {
            let err = timeout(SECOND, client.prompt_text(sid.clone(), "ping"))
                .await
                .unwrap()
                .unwrap_err();
            let data = format!("{err:?}");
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
