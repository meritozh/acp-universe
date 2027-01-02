#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

#[test]
fn run_distinguishes_acceptance_from_successful_completion() {
    let mock = std::env::temp_dir().join(format!("acp-cli-run-{}", std::process::id()));
    fs::write(
        &mock,
        r#"#!/bin/sh
read -r init || exit 1
id=$(printf '%s' "$init" | sed -n 's/.*"request_id":"\([^"]*\)".*/\1/p')
printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":{"models":[]}}}\n' "$id"
read -r input
case "$input" in
    *failure*) echo '{"type":"result","subtype":"error_during_execution","is_error":true}' ;;
    *) echo '{"type":"result","subtype":"success","is_error":false}' ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(&mock, fs::Permissions::from_mode(0o700)).unwrap();
    let run = |prompt| {
        Command::new(env!("CARGO_BIN_EXE_acp-universe"))
            .args(["run", "--harness", "claude", "--binary"])
            .arg(&mock)
            .arg(prompt)
            .output()
            .unwrap()
    };
    let failed = run("failure");
    let completed = run("success");
    fs::remove_file(mock).unwrap();
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("ACP prompt execution failed"));
    assert!(completed.status.success(), "{completed:?}");
}

#[test]
fn rejects_foreign_flags_before_connecting() {
    for (harness, flags) in [
        ("claude", &["--effort", "persistent"][..]),
        ("grok", &["--effort", "persistent"]),
        ("antigravity", &["--effort", "persistent"]),
        ("codex", &["--ultracode"]),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_acp-universe"))
            .args([
                "handshake",
                "--harness",
                harness,
                "--binary",
                "/nonexistent",
            ])
            .args(flags)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("only supported"));
    }
}
