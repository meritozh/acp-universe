use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

use crate::error::{CoreError, Result};
use crate::harness::{HarnessConfig, HarnessHealth, HarnessKind};

const MAX_STDERR_BYTES: usize = 4096;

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

// Keep the group guard inside the supervisor so runtime teardown also kills
// descendants if the grace period cannot finish.
#[cfg(unix)]
struct ProcessGroup(libc::pid_t);

#[cfg(unix)]
impl ProcessGroup {
    fn signal(&self, signal: libc::c_int) -> bool {
        // SAFETY: the child was launched with process_group(0), so its positive
        // PID names the new group. Never signal the host's group (pgid 0).
        self.0 > 0 && unsafe { libc::killpg(self.0, signal) } == 0
    }
}

#[cfg(unix)]
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.signal(libc::SIGKILL);
    }
}

/// A managed line-delimited JSON subprocess (NDJSON over stdio).
///
/// Used by native-protocol translators (`acp-codex` -> `codex app-server`,
/// `acp-claude` -> `claude -p --input-format stream-json --output-format stream-json`).
pub struct JsonLinesProcess {
    command_label: String,
    stdin_tx: mpsc::UnboundedSender<String>,
    stderr_tail: Arc<Mutex<VecDeque<u8>>>,
    private_stderr: AtomicBool,
    closed: Arc<AtomicBool>,
    shutdown: watch::Sender<()>,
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

        #[cfg(unix)]
        cmd.process_group(0);

        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        for (k, v) in env {
            cmd.env(k, v);
        }

        let command_label = binary.display().to_string();
        debug!(command = %command_label, "spawning JSON-lines subprocess");

        let mut child = cmd.spawn().map_err(|source| CoreError::SpawnFailed {
            command: command_label.clone(),
            source,
        })?;

        #[cfg(unix)]
        let group = ProcessGroup(child.id().expect("new child has a PID") as libc::pid_t);

        let mut child_stdin = child
            .stdin
            .take()
            .ok_or_else(|| CoreError::Protocol("child stdin unavailable".into()))?;
        let child_stdout = child
            .stdout
            .take()
            .ok_or_else(|| CoreError::Protocol("child stdout unavailable".into()))?;
        let mut child_stderr = child
            .stderr
            .take()
            .ok_or_else(|| CoreError::Protocol("child stderr unavailable".into()))?;

        let (stdin_tx, mut stdin_rx) = mpsc::unbounded_channel::<String>();
        let (stdout_tx, stdout_rx) = mpsc::unbounded_channel::<String>();
        let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(MAX_STDERR_BYTES)));

        // Stdin writer task
        let writer_label = command_label.clone();
        let writer = tokio::spawn(async move {
            while let Some(line) = stdin_rx.recv().await {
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

        // Read fixed chunks, even for an arbitrarily long unterminated line.
        // Never log CLI output or include it in public errors. Both stderr and
        // wire frames can echo credentials, MCP config and command arguments.
        let stderr_buf = Arc::clone(&stderr_tail);
        let stderr_reader = tokio::spawn(async move {
            let mut buf = [0; MAX_STDERR_BYTES];
            while let Ok(n @ 1..) = child_stderr.read(&mut buf).await {
                if let Ok(mut tail) = stderr_buf.lock() {
                    let excess = (tail.len() + n).saturating_sub(MAX_STDERR_BYTES);
                    tail.drain(..excess);
                    tail.extend(&buf[..n]);
                }
            }
        });

        // The only sender belongs to the process handle. Its drop also wakes
        // this task if the connection is cancelled halfway through initialize.
        let (shutdown, mut stop) = watch::channel(());
        let closed = Arc::new(AtomicBool::new(false));
        let terminal = closed.clone();
        tokio::spawn(async move {
            {
                let mut lines = BufReader::new(child_stdout).lines();
                let read_stdout = async {
                    while let Ok(Some(line)) = lines.next_line().await {
                        if !line.trim().is_empty() && stdout_tx.send(line).is_err() {
                            break;
                        }
                    }
                };
                tokio::pin!(read_stdout);
                tokio::select! {
                    _ = stop.changed() => {}
                    _ = &mut read_stdout => {}
                    _ = child.wait() => {
                        // Drain already-written replies, but a descendant may
                        // have inherited the pipe and never close it.
                        let _ = tokio::time::timeout(Duration::from_millis(100), read_stdout).await;
                    }
                }
            }
            // Latch before the dispatcher sees EOF and drains its waiters.
            terminal.store(true, Ordering::Release);
            drop(stdout_tx);
            writer.abort();
            #[cfg(unix)]
            {
                if group.signal(libc::SIGTERM) {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                drop(group); // SIGKILL even if the group leader already exited.
            }
            #[cfg(not(unix))]
            let _ = child.start_kill();
            let _ = child.wait().await;
            stderr_reader.abort();
            drop(stop);
        });

        Ok((
            Self {
                command_label,
                stdin_tx,
                stderr_tail,
                private_stderr: AtomicBool::new(
                    !env.is_empty()
                        || args
                            .iter()
                            .any(|arg| arg == "--mcp-config" || arg.starts_with("--mcp-config=")),
                ),
                closed,
                shutdown,
            },
            stdout_rx,
        ))
    }

    /// Queue a JSON value as a single newline-delimited message to stdin.
    pub fn send_json(&self, value: &serde_json::Value) -> Result<()> {
        if value.pointer("/params/config/mcp_servers").is_some() {
            self.private_stderr.store(true, Ordering::Release);
        }
        let encoded = serde_json::to_string(value)?;
        self.send_raw_line(encoded)
    }

    /// Queue a pre-serialized line to stdin.
    pub fn send_raw_line(&self, line: String) -> Result<()> {
        if self.closed.load(Ordering::Acquire) || self.stdin_tx.send(line).is_err() {
            return Err(CoreError::Protocol(format!(
                "subprocess `{}` disconnected",
                self.command_label
            )));
        }
        Ok(())
    }

    /// Bounded stderr for local debugging only. Withhold the entire snapshot
    /// for private launches. A byte tail can start halfway through a secret.
    #[must_use]
    pub fn stderr_snapshot(&self) -> String {
        if self.private_stderr.load(Ordering::Acquire) {
            return "[redacted]".into();
        }
        self.stderr_tail
            .lock()
            .map(|mut tail| String::from_utf8_lossy(tail.make_contiguous()).into_owned())
            .unwrap_or_default()
    }

    /// Close stdin, terminate the process group and wait for the child to be reaped.
    pub async fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.shutdown.send(());
        self.shutdown.closed().await;
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stderr_is_byte_bounded_and_never_in_process_errors() {
        let args = [
            "-c".into(),
            r#"printf '%064000d%s' 0 "$SOCKET" >&2; read line"#.into(),
            "--mcp-config".into(),
            r#"{"mcpServers":{"SENTINEL-argv":{}}}"#.into(),
        ];
        let env = BTreeMap::from([("SOCKET".into(), "/tmp/SENTINEL-env.sock".into())]);
        let (process, _lines) =
            JsonLinesProcess::spawn(Path::new("/bin/sh"), &args, None, &env).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while process.stderr_tail.lock().unwrap().back() != Some(&b'k') {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(process.stderr_tail.lock().unwrap().len(), MAX_STDERR_BYTES);
        assert_eq!(process.stderr_snapshot(), "[redacted]");
        process.shutdown().await;
        let error = process.send_raw_line("ping".into()).unwrap_err();
        assert!(!error.to_string().contains("SENTINEL"));
        let Err(error) = JsonLinesProcess::spawn(Path::new("/no/such/cli"), &args, None, &env)
        else {
            panic!("missing CLI spawned");
        };
        assert!(!error.to_string().contains("SENTINEL"));
    }
}
