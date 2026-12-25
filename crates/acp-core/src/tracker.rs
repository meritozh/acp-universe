//! ACP v2 foreground work state and independent background-work tracking.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::schema as v2;

/// High-level foreground execution state reported by an ACP v2 session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForegroundState {
    Idle,
    Running,
    RequiresAction,
    Unknown,
    Other(String),
}

/// Complete work snapshot for an ACP v2 session: foreground state + independent background work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionWorkSnapshot {
    pub foreground: ForegroundState,
    pub stop_reason: Option<v2::StopReason>,
    /// `None` means the agent has not reported background work; `Some(vec)` is the
    /// complete snapshot of currently running background items (`[]` = none running).
    pub background: Option<Vec<v2::BackgroundWork>>,
}

impl Default for SessionWorkSnapshot {
    fn default() -> Self {
        Self {
            foreground: ForegroundState::Idle,
            stop_reason: None,
            background: Some(Vec::new()),
        }
    }
}

impl SessionWorkSnapshot {
    #[must_use]
    pub fn is_idle(&self) -> bool {
        matches!(self.foreground, ForegroundState::Idle)
    }

    #[must_use]
    pub fn active_background_count(&self) -> usize {
        self.background.as_ref().map_or(0, Vec::len)
    }

    #[must_use]
    pub fn has_background_work(&self) -> bool {
        self.active_background_count() > 0
    }
}

/// Thread-safe tracker for ACP v2 foreground state & background work items
/// (`BackgroundWork::Terminal`, `BackgroundWork::ToolCall`, `BackgroundWork::Subagent`).
#[derive(Debug, Default, Clone)]
pub struct BackgroundWorkTracker {
    sessions: Arc<Mutex<HashMap<String, SessionWorkSnapshot>>>,
}

impl BackgroundWorkTracker {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply an incoming ACP v2 [`v2::StateUpdate`] notification for `session_id`.
    pub fn apply_state_update(&self, session_id: &str, update: &v2::StateUpdate) {
        let snapshot = match update {
            v2::StateUpdate::Running(s) => SessionWorkSnapshot {
                foreground: ForegroundState::Running,
                stop_reason: None,
                background: s.background.clone(),
            },
            v2::StateUpdate::Idle(s) => SessionWorkSnapshot {
                foreground: ForegroundState::Idle,
                stop_reason: s.stop_reason.clone(),
                background: s.background.clone(),
            },
            v2::StateUpdate::RequiresAction(s) => SessionWorkSnapshot {
                foreground: ForegroundState::RequiresAction,
                stop_reason: None,
                background: s.background.clone(),
            },
            v2::StateUpdate::Unknown(s) => SessionWorkSnapshot {
                foreground: ForegroundState::Unknown,
                stop_reason: None,
                background: s.background.clone(),
            },
            v2::StateUpdate::Other(o) => SessionWorkSnapshot {
                foreground: ForegroundState::Other(o.state.clone()),
                stop_reason: None,
                background: None,
            },
            _ => SessionWorkSnapshot {
                foreground: ForegroundState::Unknown,
                stop_reason: None,
                background: None,
            },
        };
        if let Ok(mut map) = self.sessions.lock() {
            map.insert(session_id.to_owned(), snapshot);
        }
    }

    /// Add a background work item (agent-side tracking) and return the updated list.
    pub fn register_background(
        &self,
        session_id: &str,
        item: v2::BackgroundWork,
    ) -> Vec<v2::BackgroundWork> {
        let mut map = self.sessions.lock().expect("background tracker poisoned");
        let entry = map.entry(session_id.to_owned()).or_default();
        let list = entry.background.get_or_insert_with(Vec::new);
        if !list.contains(&item) {
            list.push(item);
        }
        list.clone()
    }

    /// Remove a completed background work item and return the updated list.
    pub fn complete_background(
        &self,
        session_id: &str,
        item: &v2::BackgroundWork,
    ) -> Vec<v2::BackgroundWork> {
        let mut map = self.sessions.lock().expect("background tracker poisoned");
        let entry = map.entry(session_id.to_owned()).or_default();
        let list = entry.background.get_or_insert_with(Vec::new);
        list.retain(|existing| existing != item);
        list.clone()
    }

    /// Replace or remove any `BackgroundWork::Other` entry whose `kind` equals `kind`.
    pub fn upsert_other_background(
        &self,
        session_id: &str,
        kind: &str,
        item: Option<v2::BackgroundWork>,
    ) -> Vec<v2::BackgroundWork> {
        let mut map = self.sessions.lock().expect("background tracker poisoned");
        let entry = map.entry(session_id.to_owned()).or_default();
        let list = entry.background.get_or_insert_with(Vec::new);
        list.retain(|existing| !matches!(existing, v2::BackgroundWork::Other(o) if o.kind == kind));
        if let Some(new_item) = item {
            list.push(new_item);
        }
        list.clone()
    }

    /// Return current background work items for `session_id` (empty vec if none).
    #[must_use]
    pub fn background_items(&self, session_id: &str) -> Vec<v2::BackgroundWork> {
        self.sessions
            .lock()
            .ok()
            .and_then(|map| map.get(session_id).and_then(|snap| snap.background.clone()))
            .unwrap_or_default()
    }

    /// Snapshot current foreground + background state for `session_id`.
    #[must_use]
    pub fn snapshot(&self, session_id: &str) -> Option<SessionWorkSnapshot> {
        self.sessions
            .lock()
            .ok()
            .and_then(|map| map.get(session_id).cloned())
    }

    /// Forget the last snapshot once a session has closed.
    pub fn remove_session(&self, session_id: &str) {
        self.sessions
            .lock()
            .expect("background tracker poisoned")
            .remove(session_id);
    }

    /// Snapshot all tracked sessions.
    #[must_use]
    pub fn all_snapshots(&self) -> HashMap<String, SessionWorkSnapshot> {
        self.sessions
            .lock()
            .map(|map| map.clone())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_foreground_and_background_work_independently() {
        let tracker = BackgroundWorkTracker::new();
        let bg_tool =
            v2::BackgroundWork::ToolCall(v2::BackgroundToolCall::new(v2::ToolCallId::new("bg-1")));

        tracker.apply_state_update(
            "s1",
            &v2::StateUpdate::Running(
                v2::RunningStateUpdate::new().background(vec![bg_tool.clone()]),
            ),
        );
        let snap = tracker.snapshot("s1").expect("snapshot");
        assert!(!snap.is_idle());
        assert_eq!(snap.active_background_count(), 1);

        // Foreground finishes while background task keeps running!
        tracker.apply_state_update(
            "s1",
            &v2::StateUpdate::Idle(
                v2::IdleStateUpdate::new()
                    .stop_reason(v2::StopReason::EndTurn)
                    .background(vec![bg_tool.clone()]),
            ),
        );
        let snap = tracker.snapshot("s1").expect("snapshot");
        assert!(snap.is_idle());
        assert!(snap.has_background_work());
        assert_eq!(snap.stop_reason, Some(v2::StopReason::EndTurn));

        assert_eq!(
            tracker.upsert_other_background("s1", "_vendor/job", None),
            vec![bg_tool.clone()]
        );
        // Background task completes
        let remaining = tracker.complete_background("s1", &bg_tool);
        assert!(remaining.is_empty());
    }
}
