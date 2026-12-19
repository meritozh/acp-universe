//! Transport-agnostic JSONL traffic recording middleware and deterministic replay agent.
//!
//! Works transparently across all four harnesses (Codex, Claude, Antigravity, Grok)
//! and both ACP v1 and ACP v2 connections because it operates directly on
//! [`TransportFrame`] / [`RawJsonRpcMessage`] over [`Channel::duplex`].

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{debug, warn};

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
/// or in-process against `UniverseClient` / `UniverseClientV2` for regression tests.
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

struct RecordedTurn {
    method: String,
    outgoing: Vec<RawJsonRpcMessage>,
    response: Option<RawJsonRpcResponse>,
}

fn build_replay_turns(records: &[TrafficRecord]) -> VecDeque<RecordedTurn> {
    let mut turns: VecDeque<RecordedTurn> = VecDeque::new();
    let mut current: Option<(String, RawJsonRpcId, Vec<RawJsonRpcMessage>)> = None;

    for rec in records {
        let Ok(msg) = serde_json::from_value::<RawJsonRpcMessage>(rec.message.clone()) else {
            continue;
        };

        match (rec.dir, msg) {
            (TrafficDirection::ClientToAgent, RawJsonRpcMessage::Request(req)) => {
                if let Some((method, _id, outgoing)) = current.take() {
                    turns.push_back(RecordedTurn {
                        method,
                        outgoing,
                        response: None,
                    });
                }
                current = Some((req.method.to_string(), req.id, Vec::new()));
            }
            (TrafficDirection::ClientToAgent, RawJsonRpcMessage::Notification(_))
            | (TrafficDirection::ClientToAgent, RawJsonRpcMessage::Response(_)) => {}
            (TrafficDirection::AgentToClient, RawJsonRpcMessage::Response(resp)) => {
                if let Some((method, expected_id, outgoing)) = current.take() {
                    if *resp.id() == expected_id {
                        turns.push_back(RecordedTurn {
                            method,
                            outgoing,
                            response: Some(resp),
                        });
                    } else {
                        // Response for an out-of-order request; keep current turn open.
                        current = Some((method, expected_id, outgoing));
                    }
                }
            }
            (TrafficDirection::AgentToClient, other) => {
                if let Some((_, _, outgoing)) = current.as_mut() {
                    outgoing.push(other);
                }
            }
        }
    }

    if let Some((method, _id, outgoing)) = current.take() {
        turns.push_back(RecordedTurn {
            method,
            outgoing,
            response: None,
        });
    }

    turns
}

fn rewrite_response_id(resp: RawJsonRpcResponse, new_id: RawJsonRpcId) -> RawJsonRpcResponse {
    match resp {
        RawJsonRpcResponse::Result { result, .. } => RawJsonRpcResponse::Result {
            id: new_id,
            result,
        },
        RawJsonRpcResponse::Error { error, .. } => RawJsonRpcResponse::Error { id: new_id, error },
    }
}

impl ConnectTo<Client> for ReplayAgent {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> acp::Result<()> {
        let (client_end, server_side) = Channel::duplex();
        let (mut rx, tx) = server_side.into_parts();
        let mut turns = build_replay_turns(&self.records);
        let delay = self.delay;

        let replay_loop = async move {
            while let Some(frame) = rx.next().await {
                let TransportFrame::Single(msg) = frame else {
                    continue;
                };
                match msg {
                    RawJsonRpcMessage::Request(req) => {
                        let method = req.method.as_ref();
                        let pos = turns.iter().position(|t| t.method == method);
                        if let Some(idx) = pos
                            && let Some(turn) = turns.remove(idx)
                        {
                            debug!(method, outgoing = turn.outgoing.len(), "replaying ACP turn");
                            for out in turn.outgoing {
                                if !delay.is_zero() {
                                    tokio::time::sleep(delay).await;
                                }
                                let is_agent_request =
                                    matches!(out, RawJsonRpcMessage::Request(_));
                                if tx.unbounded_send(TransportFrame::Single(out)).is_err() {
                                    return;
                                }
                                if is_agent_request {
                                    // Consume the live client's response to the replayed agent request
                                    // (e.g. `session/request_permission`) before continuing.
                                    while let Some(reply_frame) = rx.next().await {
                                        if matches!(
                                            reply_frame,
                                            TransportFrame::Single(RawJsonRpcMessage::Response(_))
                                        ) {
                                            break;
                                        }
                                    }
                                }
                            }
                            if let Some(resp) = turn.response {
                                if !delay.is_zero() {
                                    tokio::time::sleep(delay).await;
                                }
                                let rewritten = rewrite_response_id(resp, req.id);
                                if tx
                                    .unbounded_send(TransportFrame::Single(
                                        RawJsonRpcMessage::Response(rewritten),
                                    ))
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        } else {
                            let err = RawJsonRpcError::new(
                                -32601,
                                format!("no recorded replay turn remaining for method `{method}`"),
                            );
                            let resp = RawJsonRpcResponse::Error {
                                id: req.id,
                                error: Box::new(err),
                            };
                            let _ = tx.unbounded_send(TransportFrame::Single(
                                RawJsonRpcMessage::Response(resp),
                            ));
                        }
                    }
                    RawJsonRpcMessage::Notification(_) | RawJsonRpcMessage::Response(_) => {}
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
