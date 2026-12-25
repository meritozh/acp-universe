//! Transport-agnostic JSONL traffic recording middleware and deterministic replay agent.
//!
//! Works transparently across all four harnesses (Codex, Claude, Antigravity, Grok)
//! and both ACP v1 and ACP v2 connections because it operates directly on
//! [`TransportFrame`] / [`RawJsonRpcMessage`] over [`Channel::duplex`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::warn;

use crate::acp::{
    self, Agent, Channel, Client, ConnectTo, RawJsonRpcError, RawJsonRpcId, RawJsonRpcMessage,
    RawJsonRpcResponse, TransportFrame,
};
use crate::error::{CoreError, Result};

/// Direction of a recorded ACP JSON-RPC wire message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TrafficDirection {
    /// Sent by the ACP client to the ACP agent.
    #[serde(rename = "c2a")]
    ClientToAgent,
    /// Sent by the ACP agent to the ACP client.
    #[serde(rename = "a2c")]
    AgentToClient,
}

/// One JSONL record representing a single ACP JSON-RPC message on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrafficRecord {
    /// Monotonically increasing sequence number within this recording session.
    pub seq: u64,
    /// Unix epoch timestamp in milliseconds when the message was observed.
    pub ts_ms: u64,
    /// Message direction (`c2a` or `a2c`).
    pub dir: TrafficDirection,
    /// Raw JSON-RPC 2.0 wire object.
    pub message: Value,
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Sink receiving [`TrafficRecord`] entries from [`RecordingAgent`].
pub trait TrafficSink: Send + Sync + 'static {
    fn record(&self, entry: &TrafficRecord);
}

/// Thread-safe JSONL file sink that flushes every line immediately.
pub struct JsonlFileSink {
    writer: Mutex<BufWriter<File>>,
}

impl JsonlFileSink {
    /// Create or truncate a JSONL trace file at `path`.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let file = File::create(path)?;
        Ok(Self {
            writer: Mutex::new(BufWriter::new(file)),
        })
    }

    /// Open a JSONL trace file in append mode (creating it if missing).
    pub fn append(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            writer: Mutex::new(BufWriter::new(file)),
        })
    }
}

impl TrafficSink for JsonlFileSink {
    fn record(&self, entry: &TrafficRecord) {
        let Ok(mut writer) = self.writer.lock() else {
            return;
        };
        match serde_json::to_string(entry) {
            Ok(line) => {
                if let Err(err) = writeln!(writer, "{line}").and_then(|()| writer.flush()) {
                    warn!(%err, "failed writing JSONL traffic record");
                }
            }
            Err(err) => warn!(%err, "failed serializing JSONL traffic record"),
        }
    }
}

/// In-memory [`TrafficSink`] useful for tests, assertions, and programmatic inspection.
#[derive(Debug, Default, Clone)]
pub struct MemoryTrafficSink {
    records: Arc<Mutex<Vec<TrafficRecord>>>,
}

impl MemoryTrafficSink {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Snapshot all recorded entries.
    #[must_use]
    pub fn snapshot(&self) -> Vec<TrafficRecord> {
        self.records
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }
}

impl TrafficSink for MemoryTrafficSink {
    fn record(&self, entry: &TrafficRecord) {
        if let Ok(mut guard) = self.records.lock() {
            guard.push(entry.clone());
        }
    }
}

/// Load all [`TrafficRecord`] lines from a JSONL file on disk.
pub fn load_jsonl_records(path: impl AsRef<Path>) -> Result<Vec<TrafficRecord>> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut records = Vec::new();
    for (idx, line) in reader.lines().enumerate() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: TrafficRecord = serde_json::from_str(trimmed).map_err(|err| {
            CoreError::Protocol(format!("invalid JSONL record at line {}: {err}", idx + 1))
        })?;
        records.push(rec);
    }
    Ok(records)
}

fn frame_to_value(frame: &TransportFrame) -> Option<Value> {
    match frame {
        TransportFrame::Single(msg) => serde_json::to_value(msg).ok(),
        TransportFrame::Malformed { raw, error } => Some(serde_json::json!({
            "_malformed": true,
            "raw": raw,
            "error": error.to_string(),
        })),
        _ => None,
    }
}

/// Middleware wrapper implementing [`ConnectTo<Client>`] that records every
/// bidirectional ACP JSON-RPC frame passing between client and inner agent.
pub struct RecordingAgent<A> {
    inner: A,
    sink: Arc<dyn TrafficSink>,
}

impl<A: Clone> Clone for RecordingAgent<A> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            sink: Arc::clone(&self.sink),
        }
    }
}

impl<A> RecordingAgent<A> {
    #[must_use]
    pub fn new(inner: A, sink: Arc<dyn TrafficSink>) -> Self {
        Self { inner, sink }
    }

    /// Convenience constructor that records directly to a JSONL file on disk.
    pub fn to_file(inner: A, path: impl AsRef<Path>) -> Result<Self> {
        let sink = Arc::new(JsonlFileSink::create(path)?);
        Ok(Self::new(inner, sink))
    }
}

impl<A: ConnectTo<Client>> ConnectTo<Client> for RecordingAgent<A> {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        let (client_end, client_pump) = Channel::duplex();
        let (agent_end, agent_pump) = Channel::duplex();

        let (mut from_client_rx, to_client_tx) = client_pump.into_parts();
        let (mut from_agent_rx, to_agent_tx) = agent_pump.into_parts();

        let seq = Arc::new(AtomicU64::new(1));
        let sink_c2a = Arc::clone(&self.sink);
        let seq_c2a = Arc::clone(&seq);
        let c2a_task = async move {
            while let Some(frame) = from_client_rx.next().await {
                if let Some(value) = frame_to_value(&frame) {
                    sink_c2a.record(&TrafficRecord {
                        seq: seq_c2a.fetch_add(1, Ordering::Relaxed),
                        ts_ms: now_epoch_ms(),
                        dir: TrafficDirection::ClientToAgent,
                        message: value,
                    });
                }
                if to_agent_tx.unbounded_send(frame).is_err() {
                    break;
                }
            }
            drop(to_agent_tx);
        };

        let sink_a2c = Arc::clone(&self.sink);
        let seq_a2c = Arc::clone(&seq);
        let a2c_task = async move {
            while let Some(frame) = from_agent_rx.next().await {
                if let Some(value) = frame_to_value(&frame) {
                    sink_a2c.record(&TrafficRecord {
                        seq: seq_a2c.fetch_add(1, Ordering::Relaxed),
                        ts_ms: now_epoch_ms(),
                        dir: TrafficDirection::AgentToClient,
                        message: value,
                    });
                }
                if to_client_tx.unbounded_send(frame).is_err() {
                    break;
                }
            }
            drop(to_client_tx);
        };

        let client_fut = client.connect_to(client_end);
        let agent_fut = self.inner.connect_to(agent_end);

        let (client_res, agent_res, (), ()) =
            tokio::join!(client_fut, agent_fut, c2a_task, a2c_task);
        client_res?;
        agent_res
    }
}

/// Deterministic offline replay agent driven by a recorded JSONL trace.
///
/// Implements [`ConnectTo<Client>`], so a trace recorded from any of the four
/// harnesses can be replayed either as an ACP stdio server (`acp-universe replay`)
/// or in-process against `UniverseClient` for regression tests.
#[derive(Debug, Clone)]
pub struct ReplayAgent {
    records: Vec<TrafficRecord>,
    delay: Duration,
}

impl ReplayAgent {
    #[must_use]
    pub fn from_records(records: Vec<TrafficRecord>) -> Self {
        Self {
            records,
            delay: Duration::ZERO,
        }
    }

    pub fn from_jsonl_file(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::from_records(load_jsonl_records(path)?))
    }

    /// Optional per-message pacing delay during replay (defaults to `0ms`).
    #[must_use]
    pub fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    #[must_use]
    pub fn record_count(&self) -> usize {
        self.records.len()
    }
}

// Preserve the duplex timeline: a response may arrive after *another*
// request, including while the client is deciding a permission request.
enum Step {
    Request {
        method: String,
        recorded: RawJsonRpcId,
        live: Option<RawJsonRpcId>,
    },
    Reply(RawJsonRpcId),
    Send(RawJsonRpcMessage),
}

#[derive(Default)]
struct Replay {
    steps: VecDeque<Step>,
    ids: HashMap<RawJsonRpcId, RawJsonRpcId>,
    awaiting: HashSet<RawJsonRpcId>,
    replies: HashSet<RawJsonRpcId>,
}

impl Replay {
    fn new(records: Vec<TrafficRecord>) -> Self {
        let steps = records
            .into_iter()
            .filter_map(|rec| {
                let msg = serde_json::from_value(rec.message).ok()?;
                match (rec.dir, msg) {
                    (TrafficDirection::ClientToAgent, RawJsonRpcMessage::Request(req)) => {
                        Some(Step::Request {
                            method: req.method.to_string(),
                            recorded: req.id,
                            live: None,
                        })
                    }
                    (TrafficDirection::ClientToAgent, RawJsonRpcMessage::Response(resp)) => {
                        Some(Step::Reply(resp.id().clone()))
                    }
                    (TrafficDirection::ClientToAgent, RawJsonRpcMessage::Notification(_)) => None,
                    (TrafficDirection::AgentToClient, msg) => Some(Step::Send(msg)),
                }
            })
            .collect();
        Self {
            steps,
            ..Self::default()
        }
    }

    fn receive(&mut self, msg: RawJsonRpcMessage) -> Option<RawJsonRpcMessage> {
        match msg {
            RawJsonRpcMessage::Request(req) => {
                // A request can race a permission reply, but must not consume
                // a slot beyond another unmatched request. Waiting for that
                // earlier method could deadlock a sequential replay client.
                let next = self.steps.iter_mut().find_map(|step| match step {
                    Step::Request { method, live, .. } if live.is_none() => Some((method, live)),
                    _ => None,
                });
                if let Some((method, live)) = next
                    && method == req.method.as_ref()
                {
                    *live = Some(req.id);
                } else {
                    return Some(RawJsonRpcMessage::Response(RawJsonRpcResponse::Error {
                        id: req.id,
                        error: Box::new(RawJsonRpcError::new(
                            -32601,
                            format!("unexpected request in recording: {}", req.method),
                        )),
                    }));
                }
            }
            RawJsonRpcMessage::Response(resp) if self.awaiting.remove(resp.id()) => {
                self.replies.insert(resp.id().clone());
            }
            _ => {}
        }
        None
    }

    fn next_frame(&mut self) -> Option<RawJsonRpcMessage> {
        loop {
            match self.steps.front()? {
                Step::Request { live: None, .. } => return None,
                Step::Reply(id) if !self.replies.remove(id) => return None,
                _ => {}
            }
            match self.steps.pop_front()? {
                Step::Request { recorded, live, .. } => {
                    self.ids.insert(recorded, live.expect("matched request"));
                }
                Step::Reply(_) => {}
                Step::Send(RawJsonRpcMessage::Response(resp)) => {
                    if let Some(id) = self.ids.remove(resp.id()) {
                        return Some(RawJsonRpcMessage::Response(rewrite_response_id(resp, id)));
                    }
                    warn!("ignoring unmatched response in ACP recording");
                }
                Step::Send(msg) => {
                    if let RawJsonRpcMessage::Request(req) = &msg {
                        self.awaiting.insert(req.id.clone());
                    }
                    return Some(msg);
                }
            }
        }
    }
}

fn rewrite_response_id(resp: RawJsonRpcResponse, new_id: RawJsonRpcId) -> RawJsonRpcResponse {
    match resp {
        RawJsonRpcResponse::Result { result, .. } => {
            RawJsonRpcResponse::Result { id: new_id, result }
        }
        RawJsonRpcResponse::Error { error, .. } => RawJsonRpcResponse::Error { id: new_id, error },
    }
}

impl ConnectTo<Client> for ReplayAgent {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        let (client_end, server_side) = Channel::duplex();
        let (mut rx, tx) = server_side.into_parts();
        let mut replay = Replay::new(self.records);
        let delay = self.delay;

        let replay_loop = async move {
            while let Some(frame) = rx.next().await {
                let TransportFrame::Single(msg) = frame else {
                    continue;
                };
                if let Some(error) = replay.receive(msg)
                    && tx.unbounded_send(TransportFrame::Single(error)).is_err()
                {
                    return;
                }
                while let Some(out) = replay.next_frame() {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    if tx.unbounded_send(TransportFrame::Single(out)).is_err() {
                        return;
                    }
                }
            }
            drop(tx);
        };

        let (client_res, ()) = tokio::join!(client.connect_to(client_end), replay_loop);
        client_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn remaps_overlapping_requests_while_waiting_for_a_permission_reply() {
        use TrafficDirection::{AgentToClient as Out, ClientToAgent as In};
        let req = |id, method: &str| json!({"jsonrpc":"2.0","method":method,"id":id,"params":{}});
        let reply = |id| json!({"jsonrpc":"2.0","result":{},"id":id});
        let records = [
            (In, req(10, "session/prompt")),
            (Out, req(40, "session/request_permission")),
            (In, req(11, "session/list")),
            (Out, reply(11)),
            (In, reply(40)),
            (Out, reply(10)),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (dir, message))| TrafficRecord {
            seq: i as u64,
            ts_ms: 0,
            dir,
            message,
        })
        .collect();
        let mut replay = Replay::new(records);
        let skipped = serde_json::from_value(req(109, "session/list")).unwrap();
        let error = replay.receive(skipped).expect("must reject a skipped step");
        assert_eq!(serde_json::to_value(error).unwrap()["id"], 109);
        let mut step = |input, expected| {
            assert!(
                replay
                    .receive(serde_json::from_value(input).unwrap())
                    .is_none()
            );
            assert_eq!(
                serde_json::to_value(replay.next_frame().unwrap()).unwrap(),
                expected
            );
            assert!(replay.next_frame().is_none());
        };
        step(
            req(110, "session/prompt"),
            req(40, "session/request_permission"),
        );
        step(req(111, "session/list"), reply(111));
        step(reply(40), reply(110));
    }

    #[test]
    fn roundtrips_jsonl_file_sink() {
        let path = std::env::temp_dir().join(format!(
            "acp-universe-recorder-test-{}.jsonl",
            std::process::id()
        ));
        let sink = JsonlFileSink::create(&path).expect("create sink");
        sink.record(&TrafficRecord {
            seq: 1,
            ts_ms: 1000,
            dir: TrafficDirection::ClientToAgent,
            message: json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        });
        sink.record(&TrafficRecord {
            seq: 2,
            ts_ms: 1005,
            dir: TrafficDirection::AgentToClient,
            message: json!({"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}),
        });
        drop(sink);

        let loaded = load_jsonl_records(&path).expect("load records");
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].dir, TrafficDirection::ClientToAgent);
        assert_eq!(loaded[1].dir, TrafficDirection::AgentToClient);
        let _ = std::fs::remove_file(path);
    }
}
