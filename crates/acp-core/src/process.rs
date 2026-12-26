use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{debug, warn};

use crate::error::{CoreError, Result};
use crate::harness::{HarnessConfig, HarnessHealth, HarnessKind};

const MAX_STDERR_BYTES: usize = 4096;

/// Reassemble observed lines across arbitrary pipe read/write boundaries.
pub(crate) fn observe_lines(
    observer: Option<crate::LineObserver>,
    direction: crate::acp::LineDirection,
) -> impl FnMut(&[u8]) {
    let mut line = Vec::new();
    move |bytes| {
        let Some(observer) = &observer else { return };
        for part in bytes.split_inclusive(|b| *b == b'\n') {
            let limit = if direction == crate::acp::LineDirection::Stderr {
                MAX_STDERR_BYTES.saturating_sub(line.len())
            } else {
                part.len()
            };
            line.extend_from_slice(&part[..part.len().min(limit)]);
            if part.ends_with(b"\n") {
                observer(
                    String::from_utf8_lossy(&line).trim_end_matches(['\r', '\n']),
                    direction,
                );
                line.clear();
            }
        }
        if bytes.is_empty() && !line.is_empty() {
            observer(&String::from_utf8_lossy(&line), direction);
            line.clear();
        }
    }
}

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
    probe_version_with(bin, &HarnessConfig::default()).await
}

async fn probe_version_with(bin: &Path, config: &HarnessConfig) -> Option<String> {
    let output = SpawnOptions::from(config)
        .output(bin, &["--version".into()], Duration::from_secs(5))
        .await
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
            let ver = probe_version_with(path, config).await;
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

/// Process settings shared by JSON-lines harnesses and native ACP transports.
#[derive(Clone, Copy)]
pub struct SpawnOptions<'a> {
    pub command_wrapper: &'a [String],
    pub cwd: Option<&'a Path>,
    pub clear_env: bool,
    pub env: &'a BTreeMap<String, String>,
}

impl<'a> From<&'a HarnessConfig> for SpawnOptions<'a> {
    fn from(config: &'a HarnessConfig) -> Self {
        Self {
            command_wrapper: &config.command_wrapper,
            cwd: config.cwd.as_deref(),
            clear_env: config.clear_env,
            env: &config.env,
        }
    }
}

impl SpawnOptions<'_> {
    /// Build the launch command before appending harness-specific arguments.
    fn command(self, binary: &Path) -> Command {
        let mut cmd = if let Some((wrapper, args)) = self.command_wrapper.split_first() {
            let mut cmd = Command::new(wrapper);
            cmd.args(args).arg(binary);
            cmd
        } else {
            Command::new(binary)
        };
        if let Some(dir) = self.cwd {
            cmd.current_dir(dir);
        }
        if self.clear_env {
            cmd.env_clear();
        }
        cmd.envs(self.env);
        cmd
    }

    /// Run a finite CLI probe with closed stdin and a bounded, redacted stderr tail.
    /// The timeout covers the command and its stdout, including inherited pipes.
    pub async fn output(self, binary: &Path, args: &[String], limit: Duration) -> Result<Output> {
        let (process, stdin, mut stdout) = ManagedProcess::spawn(binary, args, self, None)?;
        drop(stdin);
        let mut bytes = Vec::new();
        let read = async {
            stdout.read_to_end(&mut bytes).await?;
            process
                .completion
                .clone()
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))
        };
        let status = timeout(limit, read).await;
        process.shutdown().await;
        let status = status.map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "CLI probe timed out")
        })??;
        Ok(Output {
            status,
            stdout: bytes,
            stderr: process.stderr_snapshot().into_bytes(),
        })
    }
}

/// All waiters join the same supervisor, including concurrent EOF and shutdown.
type Completion = Shared<BoxFuture<'static, std::result::Result<ExitStatus, Arc<std::io::Error>>>>;

pub(crate) struct ManagedProcess {
    stderr_tail: Arc<Mutex<VecDeque<u8>>>,
    private_stderr: AtomicBool,
    closed: Arc<AtomicBool>,
    stop: Arc<Notify>,
    completion: Completion,
}

impl ManagedProcess {
    pub(crate) fn spawn(
        binary: &Path,
        args: &[String],
        opts: SpawnOptions<'_>,
        observer: Option<crate::LineObserver>,
    ) -> Result<(Self, ChildStdin, ChildStdout)> {
        let mut cmd = opts.command(binary);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd.spawn().map_err(|source| CoreError::SpawnFailed {
            command: cmd.as_std().get_program().to_string_lossy().into_owned(),
            source,
        })?;
        #[cfg(unix)]
        let group = ProcessGroup(child.id().expect("new child has a PID") as libc::pid_t);
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut stderr = tokio_util::io::InspectReader::new(
            child.stderr.take().expect("piped stderr"),
            observe_lines(observer, crate::acp::LineDirection::Stderr),
        );
        let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(MAX_STDERR_BYTES)));
        let tail = stderr_tail.clone();
        let stop = Arc::new(Notify::new());
        let stopping = stop.clone();
        let closed = Arc::new(AtomicBool::new(false));
        let terminal = closed.clone();
        let supervisor = tokio::spawn(async move {
            // Fixed-size reads also bound an unterminated stderr line.
            let capture = async {
                let mut buf = [0; MAX_STDERR_BYTES];
                while let Ok(n @ 1..) = stderr.read(&mut buf).await {
                    let mut tail = tail.lock().unwrap();
                    let excess = (tail.len() + n).saturating_sub(MAX_STDERR_BYTES);
                    tail.drain(..excess);
                    tail.extend(&buf[..n]);
                }
            };
            tokio::pin!(capture);
            let supervise = async {
                tokio::select! {
                    _ = stopping.notified() => {}
                    _ = child.wait() => {}
                }
                terminal.store(true, Ordering::Release);
                terminate(
                    &mut child,
                    #[cfg(unix)]
                    group,
                )
                .await
            };
            tokio::pin!(supervise);
            tokio::select! {
                status = &mut supervise => {
                    // A process outside our group may still hold a copy of stderr.
                    let _ = timeout(Duration::from_millis(100), capture).await;
                    status
                }
                _ = &mut capture => supervise.await,
            }
        });
        let completion = async move {
            supervisor
                .await
                .unwrap_or_else(|err| Err(std::io::Error::other(err)))
                .map_err(Arc::new)
        }
        .boxed()
        .shared();
        let private = !opts.env.is_empty()
            || args
                .iter()
                .chain(opts.command_wrapper)
                .any(|arg| arg == "--mcp-config" || arg.starts_with("--mcp-config="));
        Ok((
            Self {
                stderr_tail,
                private_stderr: AtomicBool::new(private),
                closed,
                stop,
                completion,
            },
            stdin,
            stdout,
        ))
    }

    pub(crate) fn redact(&self) {
        self.private_stderr.store(true, Ordering::Release);
    }

    pub(crate) fn stderr_snapshot(&self) -> String {
        if self.private_stderr.load(Ordering::Acquire) {
            return "[redacted]".into();
        }
        self.stderr_tail
            .lock()
            .map(|mut tail| String::from_utf8_lossy(tail.make_contiguous()).into_owned())
            .unwrap_or_default()
    }

    pub(crate) async fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        self.stop.notify_one();
        if let Err(error) = self.completion.clone().await {
            warn!(%error, "subprocess supervisor failed");
        }
    }
}

impl Drop for ManagedProcess {
    fn drop(&mut self) {
        // Fallback for cancelled connection futures, which cannot await shutdown.
        self.stop.notify_one();
    }
}

async fn terminate(
    child: &mut Child,
    #[cfg(unix)] group: ProcessGroup,
) -> std::io::Result<ExitStatus> {
    #[cfg(unix)]
    {
        if group.signal(libc::SIGTERM) {
            let _ = timeout(Duration::from_millis(250), async {
                let _ = child.wait().await;
                while group.signal(0) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
        }
        drop(group); // SIGKILL even if only descendants remain.
    }
    #[cfg(not(unix))]
    let _ = child.start_kill();
    child.wait().await
}

/// A managed line-delimited JSON subprocess (NDJSON over stdio).
pub struct JsonLinesProcess {
    command_label: String,
    stdin_tx: mpsc::UnboundedSender<String>,
    process: ManagedProcess,
    _io: JoinSet<()>,
}

impl JsonLinesProcess {
    /// Spawn without a wrapper or environment reset.
    pub fn spawn(
        binary: &Path,
        args: &[String],
        cwd: Option<&Path>,
        env: &BTreeMap<String, String>,
    ) -> Result<(Self, mpsc::UnboundedReceiver<String>)> {
        Self::spawn_with_options(
            binary,
            args,
            SpawnOptions {
                cwd,
                env,
                clear_env: false,
                command_wrapper: &[],
            },
        )
    }

    pub fn spawn_with_options(
        binary: &Path,
        args: &[String],
        options: SpawnOptions<'_>,
    ) -> Result<(Self, mpsc::UnboundedReceiver<String>)> {
        let command_label = binary.display().to_string();
        debug!(command = %command_label, "spawning JSON-lines subprocess");
        let (process, mut child_stdin, child_stdout) =
            ManagedProcess::spawn(binary, args, options, None)?;
        let (stdin_tx, mut stdin_rx) = mpsc::unbounded_channel::<String>();
        let (stdout_tx, stdout_rx) = mpsc::unbounded_channel::<String>();
        let mut io = JoinSet::new();

        // Stdin writer task
        let writer_label = command_label.clone();
        io.spawn(async move {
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

        let stop = process.stop.clone();
        let completion = process.completion.clone();
        let terminal = process.closed.clone();
        io.spawn(async move {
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
                _ = &mut read_stdout => {}
                _ = completion.clone() => {
                    let _ = timeout(Duration::from_millis(100), read_stdout).await;
                }
            }
            terminal.store(true, Ordering::Release);
            stop.notify_one();
            // Dispatchers see EOF only once the complete diagnostic is available.
            let _ = completion.await;
        });

        Ok((
            Self {
                command_label,
                stdin_tx,
                process,
                _io: io,
            },
            stdout_rx,
        ))
    }

    /// Queue a JSON value as a single newline-delimited message to stdin.
    pub fn send_json(&self, value: &serde_json::Value) -> Result<()> {
        if value.pointer("/params/config/mcp_servers").is_some() {
            self.process.redact();
        }
        let encoded = serde_json::to_string(value)?;
        self.send_raw_line(encoded)
    }

    /// Queue a pre-serialized line to stdin.
    pub fn send_raw_line(&self, line: String) -> Result<()> {
        if self.process.closed.load(Ordering::Acquire) || self.stdin_tx.send(line).is_err() {
            return Err(CoreError::Protocol(format!(
                "subprocess `{}` disconnected",
                self.command_label
            )));
        }
        Ok(())
    }

    /// Bounded stderr. Withhold the entire snapshot for private launches.
    #[must_use]
    pub fn stderr_snapshot(&self) -> String {
        self.process.stderr_snapshot()
    }

    /// Finish collecting diagnostics before reporting an unexpected disconnect.
    pub async fn disconnect_error(&self, message: &str) -> crate::acp::Error {
        self.shutdown().await;
        let tail = self.stderr_snapshot();
        let detail = if tail.trim().is_empty() {
            message.to_owned()
        } else {
            format!("{message}: {}", tail.trim())
        };
        crate::acp::Error::internal_error().data(detail)
    }

    /// Terminate the process group and wait for the child to be reaped.
    pub async fn shutdown(&self) {
        self.process.shutdown().await;
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn launch_keeps_argv_boundaries_and_applies_environment_after_clear() {
        let config = HarnessConfig::new()
            .with_clear_env(true)
            .with_env("ONLY", "allowed")
            .with_command_wrapper([
                "/bin/sh",
                "-c",
                r#"printf '%s\n' "$0" "$ONLY" "${HOME-unset}"; exec "$@""#,
                "wrapper arg",
            ]);
        let (process, mut lines) = JsonLinesProcess::spawn_with_options(
            Path::new("/bin/echo"),
            &["literal $HOME".into()],
            (&config).into(),
        )
        .unwrap();
        for expected in ["wrapper arg", "allowed", "unset", "literal $HOME"] {
            assert_eq!(lines.recv().await.as_deref(), Some(expected));
        }
        process.shutdown().await;
    }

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
            while process.process.stderr_tail.lock().unwrap().back() != Some(&b'k') {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            process.process.stderr_tail.lock().unwrap().len(),
            MAX_STDERR_BYTES
        );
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
