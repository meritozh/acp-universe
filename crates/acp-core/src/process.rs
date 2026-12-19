use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tracing::{debug, trace, warn};

use crate::error::{CoreError, Result};
use crate::harness::{HarnessConfig, HarnessHealth, HarnessKind};

const MAX_STDERR_LINES: usize = 200;

/// Resolve a binary name or path against `$PATH`.
#[must_use]
pub fn resolve_binary(bin: &Path) -> Option<PathBuf> {
    if bin.components().count() > 1 {
        return bin.is_file().then(|| bin.to_path_buf());
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Probe `<binary> --version` with a short timeout and return the first non-empty line.
pub async fn probe_version(bin: &Path) -> Option<String> {
    let mut cmd = Command::new(bin);
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let output = tokio::time::timeout(Duration::from_secs(5), cmd.output())
        .await
        .ok()?
        .ok()?;

    let text = if !output.stdout.is_empty() {
        String::from_utf8_lossy(&output.stdout).into_owned()
    } else {
        String::from_utf8_lossy(&output.stderr).into_owned()
    };

    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(ToOwned::to_owned)
}

/// Probe local availability and version for a given `HarnessKind`.
pub async fn probe_harness(kind: HarnessKind, config: &HarnessConfig) -> HarnessHealth {
    let target = config.effective_binary(kind);
    let resolved = resolve_binary(&target);
    let (available, version, note) = match &resolved {
        Some(path) => {
            let ver = probe_version(path).await;
            (true, ver, None)
        }
        None => (
            false,
            None,
            Some(format!(
                "executable `{}` not found in PATH",
                target.display()
            )),
        ),
    };

    HarnessHealth {
        kind,
        display_name: kind.display_name().to_owned(),
        native_acp: kind.is_native_acp(),
        transport_mode: kind.transport_mode().to_owned(),
        binary_path: resolved,
        version,
        available,
        note,
    }
}

/// A managed line-delimited JSON subprocess (NDJSON over stdio).
///
/// Used by native-protocol translators (`acp-codex` -> `codex app-server`,
/// `acp-claude` -> `claude -p --input-format stream-json --output-format stream-json`).
pub struct JsonLinesProcess {
    command_label: String,
    stdin_tx: mpsc::UnboundedSender<String>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
    child: Arc<tokio::sync::Mutex<Option<Child>>>,
}

impl JsonLinesProcess {
    /// Spawn a subprocess and return `(process_handle, stdout_lines_rx)`.
    pub fn spawn(
        binary: &Path,
        args: &[String],
        cwd: Option<&Path>,
        env: &BTreeMap<String, String>,
    ) -> Result<(Self, mpsc::UnboundedReceiver<String>)> {
        let mut cmd = Command::new(binary);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        for (k, v) in env {
            cmd.env(k, v);
        }

        let command_label = format!("{} {}", binary.display(), args.join(" "));
        debug!(command = %command_label, "spawning JSON-lines subprocess");

        let mut child = cmd.spawn().map_err(|source| CoreError::SpawnFailed {
            command: command_label.clone(),
            source,
        })?;

        let mut child_stdin = child
            .stdin
            .take()
            .ok_or_else(|| CoreError::Protocol("child stdin unavailable".into()))?;
        let child_stdout = child
            .stdout
            .take()
            .ok_or_else(|| CoreError::Protocol("child stdout unavailable".into()))?;
        let child_stderr = child
            .stderr
            .take()
            .ok_or_else(|| CoreError::Protocol("child stderr unavailable".into()))?;

        let (stdin_tx, mut stdin_rx) = mpsc::unbounded_channel::<String>();
        let (stdout_tx, stdout_rx) = mpsc::unbounded_channel::<String>();
        let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(MAX_STDERR_LINES)));

        // Stdin writer task
        let writer_label = command_label.clone();
        tokio::spawn(async move {
            while let Some(line) = stdin_rx.recv().await {
                trace!(target: "acp_core::wire::out", command = %writer_label, line = %line);
                if let Err(err) = child_stdin.write_all(line.as_bytes()).await {
                    warn!(command = %writer_label, %err, "failed writing to child stdin");
                    break;
                }
                if !line.ends_with('\n')
                    && let Err(err) = child_stdin.write_all(b"\n").await
                {
                    warn!(command = %writer_label, %err, "failed writing newline to child stdin");
                    break;
                }
                if let Err(err) = child_stdin.flush().await {
                    warn!(command = %writer_label, %err, "failed flushing child stdin");
                    break;
                }
            }
            let _ = child_stdin.shutdown().await;
        });

        // Stdout reader task
        let reader_label = command_label.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(child_stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.trim().is_empty() {
                    continue;
                }
                trace!(target: "acp_core::wire::in", command = %reader_label, line = %line);
                if stdout_tx.send(line).is_err() {
                    break;
                }
            }
            debug!(command = %reader_label, "child stdout closed");
        });

        // Stderr tail capture task
        let stderr_buf = Arc::clone(&stderr_tail);
        let err_label = command_label.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(child_stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                debug!(target: "acp_core::stderr", command = %err_label, line = %line);
                if let Ok(mut guard) = stderr_buf.lock() {
                    if guard.len() >= MAX_STDERR_LINES {
                        guard.pop_front();
                    }
                    guard.push_back(line);
                }
            }
        });

        Ok((
            Self {
                command_label,
                stdin_tx,
                stderr_tail,
                child: Arc::new(tokio::sync::Mutex::new(Some(child))),
            },
            stdout_rx,
        ))
    }

    /// Queue a JSON value as a single newline-delimited message to stdin.
    pub fn send_json(&self, value: &serde_json::Value) -> Result<()> {
        let encoded = serde_json::to_string(value)?;
        self.send_raw_line(encoded)
    }

    /// Queue a pre-serialized line to stdin.
    pub fn send_raw_line(&self, line: String) -> Result<()> {
        self.stdin_tx.send(line).map_err(|_| {
            CoreError::Protocol(format!(
                "subprocess `{}` stdin channel closed (stderr: {})",
                self.command_label,
                self.stderr_snapshot()
            ))
        })
    }

    /// Snapshot recent stderr output for diagnostics.
    #[must_use]
    pub fn stderr_snapshot(&self) -> String {
        self.stderr_tail
            .lock()
            .map(|guard| guard.iter().cloned().collect::<Vec<_>>().join("\n"))
            .unwrap_or_default()
    }

    /// Terminate the subprocess gracefully/forcefully.
    pub async fn shutdown(&self) {
        let mut guard = self.child.lock().await;
        if let Some(mut child) = guard.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}
