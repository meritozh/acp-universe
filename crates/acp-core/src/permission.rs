use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;

use crate::schema::{
    CancelledPermissionOutcome, PermissionOption, PermissionOptionId, PermissionOptionKind,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    SelectedPermissionOutcome, ToolCallUpdate, ToolKind,
};

/// Extract the tool-call update from a v2 permission request, if it carries a tool subject.
#[must_use]
pub fn tool_subject_update(request: &RequestPermissionRequest) -> Option<&ToolCallUpdate> {
    match &request.subject {
        Some(crate::schema::RequestPermissionSubject::ToolCall(subject)) => {
            Some(&subject.tool_call)
        }
        _ => None,
    }
}

/// Standard set of four permission options presented by translated ACP adapters.
#[must_use]
pub fn standard_permission_options() -> Vec<PermissionOption> {
    vec![
        PermissionOption::new(
            PermissionOptionId::new("allow_once"),
            "Allow once",
            PermissionOptionKind::AllowOnce,
        ),
        PermissionOption::new(
            PermissionOptionId::new("allow_always"),
            "Allow for session",
            PermissionOptionKind::AllowAlways,
        ),
        PermissionOption::new(
            PermissionOptionId::new("reject_once"),
            "Reject once",
            PermissionOptionKind::RejectOnce,
        ),
        PermissionOption::new(
            PermissionOptionId::new("reject_always"),
            "Reject always",
            PermissionOptionKind::RejectAlways,
        ),
    ]
}

/// Simplified semantic outcome extracted from an ACP `RequestPermissionResponse`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionDecision {
    AllowOnce,
    AllowAlways,
    RejectOnce,
    RejectAlways,
    Cancelled,
}

/// Interpret a `RequestPermissionResponse` against the originally offered `options`.
#[must_use]
pub fn interpret_permission_response(
    response: &RequestPermissionResponse,
    offered: &[PermissionOption],
) -> PermissionDecision {
    match &response.outcome {
        RequestPermissionOutcome::Cancelled(_) => PermissionDecision::Cancelled,
        RequestPermissionOutcome::Selected(selected) => {
            match offered
                .iter()
                .find(|opt| opt.option_id == selected.option_id)
                .map(|opt| opt.kind.clone())
            {
                Some(PermissionOptionKind::AllowOnce) => PermissionDecision::AllowOnce,
                Some(PermissionOptionKind::AllowAlways) => PermissionDecision::AllowAlways,
                Some(PermissionOptionKind::RejectOnce) => PermissionDecision::RejectOnce,
                Some(PermissionOptionKind::RejectAlways) => PermissionDecision::RejectAlways,
                _ => match selected.option_id.0.as_ref() {
                    "allow_once" => PermissionDecision::AllowOnce,
                    "allow_always" => PermissionDecision::AllowAlways,
                    "reject_once" => PermissionDecision::RejectOnce,
                    "reject_always" => PermissionDecision::RejectAlways,
                    _ => PermissionDecision::RejectOnce,
                },
            }
        }
        _ => PermissionDecision::Cancelled,
    }
}

/// Client-side policy for answering incoming ACP `session/request_permission` requests.
#[async_trait]
pub trait PermissionPolicy: Send + Sync {
    async fn decide(&self, request: &RequestPermissionRequest) -> RequestPermissionResponse;
}

/// Select the first matching option kind from `preferred_kinds`, falling back to `Cancelled`.
#[must_use]
pub fn select_by_kind(
    request: &RequestPermissionRequest,
    preferred_kinds: &[PermissionOptionKind],
) -> RequestPermissionResponse {
    for kind in preferred_kinds {
        if let Some(opt) = request.options.iter().find(|opt| opt.kind == *kind) {
            return RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
                SelectedPermissionOutcome::new(opt.option_id.clone()),
            ));
        }
    }
    RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled(
        CancelledPermissionOutcome::new(),
    ))
}

/// Always approve permission requests (preferring `AllowOnce` over `AllowAlways`).
#[derive(Debug, Default, Clone, Copy)]
pub struct AutoApprovePolicy;

#[async_trait]
impl PermissionPolicy for AutoApprovePolicy {
    async fn decide(&self, request: &RequestPermissionRequest) -> RequestPermissionResponse {
        select_by_kind(
            request,
            &[
                PermissionOptionKind::AllowOnce,
                PermissionOptionKind::AllowAlways,
            ],
        )
    }
}

/// Always reject permission requests (preferring `RejectOnce` over `Cancelled`).
#[derive(Debug, Default, Clone, Copy)]
pub struct AutoRejectPolicy;

#[async_trait]
impl PermissionPolicy for AutoRejectPolicy {
    async fn decide(&self, request: &RequestPermissionRequest) -> RequestPermissionResponse {
        select_by_kind(
            request,
            &[
                PermissionOptionKind::RejectOnce,
                PermissionOptionKind::RejectAlways,
            ],
        )
    }
}

/// Rule-based permission policy that auto-approves specified tool kinds or names
/// and delegates everything else to a fallback policy.
pub struct RuleBasedPolicy {
    allowed_kinds: Vec<ToolKind>,
    allowed_names: HashSet<String>,
    denied_names: HashSet<String>,
    fallback: Arc<dyn PermissionPolicy>,
}

impl RuleBasedPolicy {
    pub fn new(fallback: Arc<dyn PermissionPolicy>) -> Self {
        Self {
            allowed_kinds: Vec::new(),
            allowed_names: HashSet::new(),
            denied_names: HashSet::new(),
            fallback,
        }
    }

    /// Convenience preset: allow read/search/edit tool calls, reject everything else.
    #[must_use]
    pub fn accept_edits_preset() -> Self {
        Self::new(Arc::new(AutoRejectPolicy))
            .allow_kind(ToolKind::Read)
            .allow_kind(ToolKind::Search)
            .allow_kind(ToolKind::Edit)
    }

    #[must_use]
    pub fn allow_kind(mut self, kind: ToolKind) -> Self {
        if !self.allowed_kinds.contains(&kind) {
            self.allowed_kinds.push(kind);
        }
        self
    }

    #[must_use]
    pub fn allow_name(mut self, name: impl Into<String>) -> Self {
        self.allowed_names.insert(name.into());
        self
    }

    #[must_use]
    pub fn deny_name(mut self, name: impl Into<String>) -> Self {
        self.denied_names.insert(name.into());
        self
    }
}

#[async_trait]
impl PermissionPolicy for RuleBasedPolicy {
    async fn decide(&self, request: &RequestPermissionRequest) -> RequestPermissionResponse {
        if let Some(tc) = tool_subject_update(request) {
            if let Some(name) = tc.name.value() {
                if self.denied_names.contains(name) {
                    return select_by_kind(
                        request,
                        &[
                            PermissionOptionKind::RejectOnce,
                            PermissionOptionKind::RejectAlways,
                        ],
                    );
                }
                if self.allowed_names.contains(name) {
                    return select_by_kind(
                        request,
                        &[
                            PermissionOptionKind::AllowOnce,
                            PermissionOptionKind::AllowAlways,
                        ],
                    );
                }
            }
            if let Some(kind) = tc.kind.value()
                && self.allowed_kinds.contains(kind)
            {
                return select_by_kind(
                    request,
                    &[
                        PermissionOptionKind::AllowOnce,
                        PermissionOptionKind::AllowAlways,
                    ],
                );
            }
        }
        self.fallback.decide(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ToolCallId, ToolCallUpdate};

    fn tool_request(kind: Option<ToolKind>, name: Option<&str>) -> RequestPermissionRequest {
        let mut tc = ToolCallUpdate::new(ToolCallId::new("t1"));
        if let Some(k) = kind {
            tc = tc.kind(k);
        }
        if let Some(n) = name {
            tc = tc.name(n);
        }
        RequestPermissionRequest::new(
            crate::schema::SessionId::new("s1"),
            "Allow?",
            standard_permission_options(),
        )
        .subject(crate::schema::RequestPermissionSubject::from(tc))
    }

    #[tokio::test]
    async fn auto_approve_prefers_allow_once() {
        let req = tool_request(None, None);
        let resp = AutoApprovePolicy.decide(&req).await;
        assert_eq!(
            interpret_permission_response(&resp, &req.options),
            PermissionDecision::AllowOnce
        );
    }

    #[tokio::test]
    async fn rule_based_policy_allows_edit_and_denies_execute() {
        let policy = RuleBasedPolicy::accept_edits_preset();

        let edit_req = tool_request(Some(ToolKind::Edit), None);
        let edit_resp = policy.decide(&edit_req).await;
        assert_eq!(
            interpret_permission_response(&edit_resp, &edit_req.options),
            PermissionDecision::AllowOnce
        );

        let exec_req = tool_request(Some(ToolKind::Execute), None);
        let exec_resp = policy.decide(&exec_req).await;
        assert_eq!(
            interpret_permission_response(&exec_resp, &exec_req.options),
            PermissionDecision::RejectOnce
        );
    }
}
