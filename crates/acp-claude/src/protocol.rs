//! Claude Code `stream-json` NDJSON protocol builders and translators.

use acp_core::schema as v2;
use acp_core::schema::{
    ContentBlock, Meta, PlanEntry, PlanEntryPriority, PlanEntryStatus, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigSelectOption, StopReason, ToolCallContent,
    ToolCallId, ToolCallStatus, ToolCallUpdate, ToolKind,
};
use acp_core::session_model::{ModelChoice, include_model, model_config_option};
use acp_core::{HarnessConfig, PermissionMode, flatten_content_blocks};
use serde_json::{Map, Value, json};

/// Map normalized `PermissionMode` to Claude CLI `--permission-mode` values.
#[must_use]
pub const fn permission_mode_to_claude(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::Ask => "manual",
        PermissionMode::AcceptEdits => "acceptEdits",
        PermissionMode::AutoApprove => "bypassPermissions",
        PermissionMode::Plan => "plan",
    }
}

/// Infer ACP `ToolKind` from a Claude Code tool name.
#[must_use]
pub fn infer_tool_kind(name: &str) -> ToolKind {
    match name {
        "Bash" | "PowerShell" | "Shell" => ToolKind::Execute,
        "Read" | "NotebookRead" => ToolKind::Read,
        "Edit" | "MultiEdit" | "Write" | "NotebookEdit" => ToolKind::Edit,
        "Grep" | "Glob" | "LS" => ToolKind::Search,
        "WebFetch" | "WebSearch" => ToolKind::Fetch,
        "TodoWrite" | "Agent" | "Task" => ToolKind::Think,
        _ => ToolKind::Other,
    }
}

/// Resolve only structured path fields against the CLI directory. Preserve
/// parent components and symlinks for the host's filesystem policy to evaluate.
pub(crate) fn tool_locations(input: &Value, cwd: &std::path::Path) -> Vec<v2::ToolCallLocation> {
    fn collect(value: &Value, paths: &mut Vec<std::path::PathBuf>, cwd: &std::path::Path) {
        match value {
            Value::String(path) if !path.trim().is_empty() && !path.contains('\0') => {
                paths.push(cwd.join(path));
            }
            Value::Array(items) => {
                for item in items {
                    collect(item, paths, cwd);
                }
            }
            Value::Object(fields) => {
                for key in [
                    "file_path",
                    "path",
                    "notebook_path",
                    "target_file",
                    "old_path",
                    "new_path",
                    "source_path",
                    "destination_path",
                    "directory",
                    "file_paths",
                    "paths",
                    "target_files",
                    "files",
                    "directories",
                    "edits",
                    "changes",
                    "targets",
                ] {
                    if let Some(field) = fields.get(key) {
                        collect(field, paths, cwd);
                    }
                }
            }
            _ => {}
        }
    }
    let mut paths = Vec::new();
    if input.is_object() {
        collect(input, &mut paths, cwd);
    }
    let mut seen = std::collections::HashSet::new();
    paths
        .into_iter()
        .filter(|path| path.is_absolute() && seen.insert(path.clone()))
        .map(v2::ToolCallLocation::new)
        .collect()
}

/// Build CLI arguments for spawning a persistent Claude Code `stream-json` session.
#[must_use]
pub fn build_claude_args(
    base: &HarnessConfig,
    model: Option<&str>,
    resume_session_id: Option<&str>,
    session_uuid: Option<&str>,
    mcp_config_json: Option<&str>,
    bare: bool,
    forward_subagent_text: bool,
) -> Vec<String> {
    let mut args = vec![
        "-p".to_owned(),
        "--verbose".to_owned(),
        "--input-format".to_owned(),
        "stream-json".to_owned(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--include-partial-messages".to_owned(),
        "--permission-mode".to_owned(),
        permission_mode_to_claude(base.permission_mode).to_owned(),
    ];

    if base.permission_mode != PermissionMode::AutoApprove {
        args.extend([
            "--permission-prompts".to_owned(),
            "host".to_owned(),
            "--permission-prompt-tool".to_owned(),
            "stdio".to_owned(),
        ]);
    }
    if forward_subagent_text {
        args.push("--forward-subagent-text".to_owned());
    }

    if matches!(base.permission_mode, PermissionMode::AutoApprove) {
        args.push("--dangerously-skip-permissions".to_owned());
    }
    if bare {
        args.push("--bare".to_owned());
    }
    if let Some(model) = model {
        args.push("--model".to_owned());
        args.push(model.to_owned());
    }
    if let Some(effort) = &base.effort {
        args.push("--effort".to_owned());
        args.push(effort.clone());
    }
    for dir in &base.add_dirs {
        args.push("--add-dir".to_owned());
        args.push(dir.to_string_lossy().into_owned());
    }
    if let Some(resume) = resume_session_id {
        args.push("--resume".to_owned());
        args.push(resume.to_owned());
    } else if let Some(uuid) = session_uuid {
        args.push("--session-id".to_owned());
        args.push(uuid.to_owned());
    }
    if let Some(mcp_json) = mcp_config_json {
        args.push("--mcp-config".to_owned());
        args.push(mcp_json.to_owned());
    }

    args.extend(base.extra_args.iter().cloned());
    args
}

/// Convert ACP `ContentBlock` items into a Claude `stream-json` stdin user message.
#[must_use]
pub fn build_user_message(blocks: &[ContentBlock]) -> Value {
    let mut content = Vec::new();
    for block in blocks {
        match block {
            ContentBlock::Text(t) => {
                if !t.text.is_empty() {
                    content.push(json!({
                        "type": "text",
                        "text": t.text,
                    }));
                }
            }
            ContentBlock::Image(img) => {
                content.push(json!({
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": img.mime_type,
                        "data": img.data,
                    }
                }));
            }
            other => {
                let text = flatten_content_blocks(std::slice::from_ref(other));
                if !text.is_empty() {
                    content.push(json!({
                        "type": "text",
                        "text": text,
                    }));
                }
            }
        }
    }

    if content.is_empty() {
        content.push(json!({
            "type": "text",
            "text": "",
        }));
    }

    json!({
        "type": "user",
        "message": {
            "role": "user",
            "content": content,
        }
    })
}

#[derive(serde::Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
enum QuestionKind {
    #[default]
    Choice,
    Text,
    Number,
}

#[derive(serde::Deserialize)]
struct Choice {
    label: String,
    description: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Question {
    question: String,
    header: Option<String>,
    #[serde(default)]
    kind: QuestionKind,
    #[serde(default)]
    multi_select: bool,
    #[serde(default)]
    options: Vec<Choice>,
    minimum: Option<f64>,
    maximum: Option<f64>,
    default: Option<f64>,
}

pub(crate) struct Questions(Vec<Question>);

pub(crate) fn parse_questions(input: &Value) -> Option<Questions> {
    let questions: Vec<Question> = serde_json::from_value(input.get("questions")?.clone()).ok()?;
    if questions.is_empty()
        || questions
            .iter()
            .any(|q| q.kind == QuestionKind::Choice && q.options.is_empty())
    {
        return None;
    }
    Some(Questions(questions))
}

impl Question {
    fn property(&self) -> v2::ElicitationPropertySchema {
        let title = self.header.clone();
        let description = self.question.clone();
        match self.kind {
            QuestionKind::Number => v2::NumberPropertySchema::new()
                .title(title)
                .description(description)
                .minimum(self.minimum)
                .maximum(self.maximum)
                .default_value(self.default)
                .into(),
            QuestionKind::Text => v2::StringPropertySchema::new()
                .title(title)
                .description(description)
                .into(),
            QuestionKind::Choice => {
                let options: Vec<_> = self
                    .options
                    .iter()
                    .map(|option| {
                        v2::EnumOption::new(&option.label, &option.label)
                            .description(option.description.clone())
                    })
                    .collect();
                if self.multi_select {
                    v2::MultiSelectPropertySchema::titled(options)
                        .title(title)
                        .description(description)
                        .into()
                } else {
                    v2::StringPropertySchema::new()
                        .title(title)
                        .description(description)
                        .one_of(options)
                        .into()
                }
            }
        }
    }

    fn answer(
        &self,
        value: Option<&v2::ElicitationContentValue>,
        other: Option<&v2::ElicitationContentValue>,
    ) -> Option<String> {
        use v2::ElicitationContentValue as Field;
        fn text(value: Option<&Field>) -> Option<&str> {
            match value {
                Some(Field::String(s)) if !s.is_empty() => Some(s),
                _ => None,
            }
        }
        match self.kind {
            QuestionKind::Text => text(value).map(str::to_owned),
            QuestionKind::Number => match value? {
                Field::Number(n) => Some(n.to_string()),
                Field::Integer(n) => Some(n.to_string()),
                _ => None,
            },
            QuestionKind::Choice if self.multi_select => {
                let labels = match value {
                    Some(Field::StringArray(items)) => items.as_slice(),
                    _ => &[],
                };
                let selected: Vec<_> = labels
                    .iter()
                    .map(String::as_str)
                    .filter(|s| !s.is_empty())
                    .chain(text(other))
                    .collect();
                (!selected.is_empty()).then(|| selected.join(", "))
            }
            QuestionKind::Choice => text(other).or_else(|| text(value)).map(str::to_owned),
        }
    }
}

impl Questions {
    pub(crate) fn request(
        &self,
        session_id: &str,
        tool_use_id: &str,
    ) -> v2::CreateElicitationRequest {
        let mut schema = v2::ElicitationSchema::new();
        for (i, q) in self.0.iter().enumerate() {
            schema = schema.property(format!("q{i}"), q.property(), false);
            if q.kind == QuestionKind::Choice {
                schema = schema.property(
                    format!("q{i}_other"),
                    v2::StringPropertySchema::new().title("Other"),
                    false,
                );
            }
        }
        // Claude allows every question to be skipped.
        schema.required = Some(Vec::new());
        let scope =
            v2::ElicitationSessionScope::new(session_id).tool_call_id(ToolCallId::new(tool_use_id));
        let message = match self.0.as_slice() {
            [q] => q.question.clone(),
            many => format!("Claude asks {} questions", many.len()),
        };
        v2::CreateElicitationRequest::new(v2::ElicitationFormMode::new(scope, schema), message)
    }

    pub(crate) fn answers(&self, accepted: v2::ElicitationAcceptAction) -> Value {
        let content = accepted.content.unwrap_or_default();
        let mut answers = Map::new();
        for (i, q) in self.0.iter().enumerate() {
            if let Some(answer) = q.answer(
                content.get(&format!("q{i}")),
                content.get(&format!("q{i}_other")),
            ) {
                answers.insert(q.question.clone(), Value::String(answer));
            }
        }
        Value::Object(answers)
    }
}

/// Build a Claude `control_response` allowing a `can_use_tool` request.
#[must_use]
pub fn build_allow_control_response(request_id: &str, updated_input: Value) -> Value {
    json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": request_id,
            "response": {
                "behavior": "allow",
                "updatedInput": updated_input,
            }
        }
    })
}

/// Build a Claude `control_response` denying a `can_use_tool` request.
#[must_use]
pub fn build_deny_control_response(request_id: &str, message: &str, interrupt: bool) -> Value {
    json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": request_id,
            "response": {
                "behavior": "deny",
                "message": message,
                "interrupt": interrupt,
            }
        }
    })
}

/// Build an outbound Claude `control_request` (e.g., `interrupt`, `set_permission_mode`).
#[must_use]
pub fn build_control_request(request_id: &str, request: Value) -> Value {
    json!({
        "type": "control_request",
        "request_id": request_id,
        "request": request,
    })
}

/// Build an ACP v2 `ToolCallUpdate` from a Claude `tool_use` content block.
#[must_use]
pub fn claude_tool_use_to_acp(block: &Value) -> Option<ToolCallUpdate> {
    let id = block.get("id")?.as_str()?;
    let name = block.get("name")?.as_str()?;
    let input = block.get("input").cloned();
    let title = format_tool_title(name, input.as_ref());

    let mut update = ToolCallUpdate::new(ToolCallId::new(id.to_owned()))
        .title(title)
        .name(name.to_owned())
        .kind(infer_tool_kind(name))
        .status(ToolCallStatus::InProgress);
    if let Some(raw_input) = input {
        update = update.raw_input(raw_input);
    }
    Some(update)
}

/// Build an ACP v2 `ToolCallUpdate` from a Claude `tool_result` content block.
#[must_use]
pub fn claude_tool_result_to_acp(block: &Value) -> Option<ToolCallUpdate> {
    let tool_use_id = block.get("tool_use_id")?.as_str()?;
    let is_error = block
        .get("is_error")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let status = if is_error {
        ToolCallStatus::Failed
    } else {
        ToolCallStatus::Completed
    };

    let mut update = ToolCallUpdate::new(ToolCallId::new(tool_use_id.to_owned()))
        .status(status)
        .raw_output(block.clone());

    if let Some(content_text) = extract_tool_result_text(block.get("content"))
        && !content_text.is_empty()
    {
        update = update.content(vec![ToolCallContent::from(content_text)]);
    }

    Some(update)
}

fn extract_tool_result_text(value: Option<&Value>) -> Option<String> {
    let val = value?;
    if let Some(s) = val.as_str() {
        return Some(s.to_owned());
    }
    if let Some(arr) = val.as_array() {
        let parts: Vec<String> = arr
            .iter()
            .filter_map(|item| {
                item.get("text")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            })
            .collect();
        if !parts.is_empty() {
            return Some(parts.join("\n"));
        }
    }
    None
}

fn format_tool_title(name: &str, input: Option<&Value>) -> String {
    if let Some(obj) = input.and_then(Value::as_object) {
        if let Some(cmd) = obj.get("command").and_then(Value::as_str) {
            return format!("{name}: `{cmd}`");
        }
        if let Some(path) = obj
            .get("file_path")
            .or_else(|| obj.get("path"))
            .and_then(Value::as_str)
        {
            return format!("{name}: {path}");
        }
        if let Some(pattern) = obj.get("pattern").and_then(Value::as_str) {
            return format!("{name}: {pattern}");
        }
    }
    name.to_owned()
}

/// Several aliases may resolve to the same model. Only `value` identifies
/// the choice that Claude accepts in a subsequent `set_model` request.
pub(crate) fn claude_models(response: &Value, current: &str) -> Vec<ModelChoice> {
    let mut seen = std::collections::HashSet::new();
    let mut models = Vec::new();
    for entry in response["models"].as_array().into_iter().flatten() {
        let Some(id) = entry["value"].as_str().filter(|s| !s.is_empty()) else {
            continue;
        };
        if !seen.insert(id) {
            continue;
        }
        let name = entry["displayName"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(id);
        let description = entry["description"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        models.push(ModelChoice {
            id: id.to_owned(),
            name: name.to_owned(),
            description,
        });
    }
    include_model(&mut models, current);
    models
}

/// Build standard ACP `SessionConfigOption` list for a Claude Code session:
/// - `model` when the CLI provided choices at initialization
/// - `thought_level` (`low` | `medium` | `high` | `xhigh` | `max`)
/// - `ultracode` (boolean, Claude-only independent toggle for Dynamic Workflows)
#[must_use]
pub fn claude_config_options(
    effort: &str,
    ultracode: bool,
    current_model: &str,
    models: &[ModelChoice],
) -> Vec<SessionConfigOption> {
    let effort_choices = vec![
        SessionConfigSelectOption::new("low", "Low"),
        SessionConfigSelectOption::new("medium", "Medium"),
        SessionConfigSelectOption::new("high", "High"),
        SessionConfigSelectOption::new("xhigh", "Extra High"),
        SessionConfigSelectOption::new("max", "Max"),
    ];
    let current_effort = if matches!(effort, "low" | "medium" | "high" | "xhigh" | "max") {
        effort
    } else {
        "high"
    };

    let mut options = Vec::new();
    if let Some(option) = model_config_option(current_model, models) {
        options.push(option);
    }
    options.extend([
        SessionConfigOption::select(
            "thought_level",
            "Reasoning Effort",
            current_effort.to_owned(),
            effort_choices,
        )
        .category(SessionConfigOptionCategory::ThoughtLevel)
        .description("Controls Claude Code reasoning depth and step budget".to_owned()),
        SessionConfigOption::boolean("ultracode", "Ultracode (Dynamic Workflows)", ultracode)
            .description(
                "Claude-only toggle enabling Dynamic Workflows (parallel subagent orchestration) independently of effort level"
                    .to_owned(),
            ),
    ]);
    options
}

/// Translated representation of a Claude Dynamic Workflow / Task progress event
/// mapped strictly to standard ACP v2 primitives (`ToolCallUpdate`, `PlanEntry`,
/// `SubagentUpdate`, and `BackgroundWork`).
pub struct WorkflowEventTranslation {
    pub workflow_tool_id: Option<String>,
    pub workflow_active: bool,
    pub tool_update: Option<ToolCallUpdate>,
    pub plan: Option<Vec<PlanEntry>>,
    pub subagent_updates: Vec<(String, v2::SubagentUpdate, bool)>,
}

/// Translate Claude `workflow_progress` / `task_progress` / `system:task_*` NDJSON events
/// into standard ACP updates + lossless `_meta["anthropic/workflow"]`.
#[must_use]
pub fn translate_workflow_event(event: &Value) -> Option<WorkflowEventTranslation> {
    let event_type = event.get("type").and_then(Value::as_str).unwrap_or("");
    let subtype = event.get("subtype").and_then(Value::as_str).unwrap_or("");

    let is_workflow_or_task = matches!(
        event_type,
        "workflow_progress" | "task_progress" | "task_started" | "task_notification"
    ) || (event_type == "system"
        && matches!(
            subtype,
            "task_started"
                | "task_progress"
                | "task_notification"
                | "workflow_started"
                | "workflow_progress"
                | "workflow_completed"
        ));

    if !is_workflow_or_task {
        return None;
    }

    let status_str =
        event
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or(if subtype == "workflow_completed" {
                "completed"
            } else {
                "running"
            });
    let is_terminal = matches!(
        status_str,
        "completed" | "failed" | "stopped" | "cancelled" | "done" | "error"
    );

    let mut subagent_updates = Vec::new();
    let mut plan_entries = Vec::new();

    // 1. Subagent fan-out nodes (if `tasks` / `nodes` / `agents` list is present)
    if let Some(items) = event
        .get("tasks")
        .or_else(|| event.get("nodes"))
        .or_else(|| event.get("agents"))
        .and_then(Value::as_array)
    {
        for item in items {
            let Some(id) = item
                .get("id")
                .or_else(|| item.get("task_id"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            let title = item
                .get("title")
                .or_else(|| item.get("name"))
                .or_else(|| item.get("description"))
                .and_then(Value::as_str)
                .unwrap_or(id);
            let node_status = item
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("running");
            let active = !matches!(
                node_status,
                "completed" | "failed" | "stopped" | "cancelled" | "done"
            );

            let state = if active {
                v2::StateUpdate::Running(v2::RunningStateUpdate::new())
            } else {
                let stop = match node_status {
                    "stopped" | "cancelled" => v2::StopReason::Cancelled,
                    "failed" => v2::StopReason::Refusal,
                    _ => v2::StopReason::EndTurn,
                };
                v2::StateUpdate::Idle(v2::IdleStateUpdate::new().stop_reason(stop))
            };

            let sub = v2::SubagentUpdate::new(v2::SessionId::new(id.to_owned()))
                .title(title.to_owned())
                .capabilities(
                    v2::SubagentSessionCapabilities::new()
                        .cancel(v2::SessionCancelCapabilities::new()),
                )
                .state(state);
            subagent_updates.push((id.to_owned(), sub, active));

            let plan_status = match node_status {
                "completed" | "done" => PlanEntryStatus::Completed,
                "pending" | "queued" => PlanEntryStatus::Pending,
                _ => PlanEntryStatus::InProgress,
            };
            plan_entries.push(PlanEntry::new(
                title.to_owned(),
                PlanEntryPriority::Medium,
                plan_status,
            ));
        }
    } else if let Some(task_id) = event
        .get("task_id")
        .or_else(|| event.get("agent_id"))
        .and_then(Value::as_str)
    {
        // Single task_started / task_progress / task_notification event
        let title = event
            .get("description")
            .or_else(|| event.get("summary"))
            .or_else(|| event.get("title"))
            .and_then(Value::as_str)
            .unwrap_or(task_id);
        let active = !is_terminal;
        let state = if active {
            v2::StateUpdate::Running(v2::RunningStateUpdate::new())
        } else {
            let stop = match status_str {
                "stopped" | "cancelled" => v2::StopReason::Cancelled,
                "failed" | "error" => v2::StopReason::Refusal,
                _ => v2::StopReason::EndTurn,
            };
            v2::StateUpdate::Idle(v2::IdleStateUpdate::new().stop_reason(stop))
        };
        let sub = v2::SubagentUpdate::new(v2::SessionId::new(task_id.to_owned()))
            .title(title.to_owned())
            .capabilities(
                v2::SubagentSessionCapabilities::new().cancel(v2::SessionCancelCapabilities::new()),
            )
            .state(state);
        subagent_updates.push((task_id.to_owned(), sub, active));
    }

    // 2. Main workflow orchestrator ToolCallUpdate + lossless `_meta["anthropic/workflow"]`
    let workflow_id = event
        .get("workflow_id")
        .or_else(|| event.get("tool_use_id"))
        .or_else(|| event.get("task_id"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);

    let tool_update = workflow_id.as_ref().map(|wf_id| {
        let mut meta_map: Meta = Map::new();
        meta_map.insert("anthropic/workflow".to_owned(), event.clone());
        let title = event
            .get("title")
            .or_else(|| event.get("phase"))
            .or_else(|| event.get("description"))
            .and_then(Value::as_str)
            .map(|s| format!("Workflow: {s}"))
            .unwrap_or_else(|| "Dynamic Workflow".to_owned());
        let tc_status = match status_str {
            "completed" | "done" => ToolCallStatus::Completed,
            "failed" | "error" | "stopped" | "cancelled" => ToolCallStatus::Failed,
            _ => ToolCallStatus::InProgress,
        };
        ToolCallUpdate::new(ToolCallId::new(wf_id.clone()))
            .title(title)
            .name("dynamic_workflow".to_owned())
            .kind(ToolKind::Think)
            .status(tc_status)
            .raw_output(event.clone())
            .meta(meta_map)
    });

    let plan = (!plan_entries.is_empty()).then_some(plan_entries);

    Some(WorkflowEventTranslation {
        workflow_tool_id: workflow_id,
        workflow_active: !is_terminal,
        tool_update,
        plan,
        subagent_updates,
    })
}

/// Map Claude `result` event fields to an ACP `StopReason`.
#[must_use]
pub fn claude_result_stop_reason(event: &Value, was_cancelled: bool) -> StopReason {
    if was_cancelled {
        return StopReason::Cancelled;
    }
    match event.get("subtype").and_then(Value::as_str) {
        Some("error_max_turns") => StopReason::MaxTurnRequests,
        Some("error_max_tokens") => StopReason::MaxTokens,
        Some("interrupted") => StopReason::Cancelled,
        _ => match event.get("stop_reason").and_then(Value::as_str) {
            Some("max_tokens") => StopReason::MaxTokens,
            Some("refusal") => StopReason::Refusal,
            _ => StopReason::EndTurn,
        },
    }
}

/// Claude reports cumulative counters within a message. Deltas often contain
/// only output_tokens. The result may aggregate many model calls in one turn.
#[derive(Default)]
pub(crate) struct ClaudeUsage {
    model: Option<String>,
    tokens: [Option<u64>; 4],
}

impl ClaudeUsage {
    fn apply(&mut self, usage: &Value) -> Option<u64> {
        let mut changed = false;
        for (slot, key) in self.tokens.iter_mut().zip([
            "input_tokens",
            "cache_creation_input_tokens",
            "cache_read_input_tokens",
            "output_tokens",
        ]) {
            if let Some(n) = usage[key].as_u64() {
                *slot = Some(n);
                changed = true;
            }
        }
        if !changed {
            return None;
        }
        self.tokens
            .iter()
            .flatten()
            .copied()
            .try_fold(0u64, u64::checked_add)
    }

    pub(crate) fn update(&mut self, event: &Value) -> Option<v2::UsageUpdate> {
        if !event["parent_tool_use_id"].is_null() {
            return None;
        }
        let inner = if event["type"] == "stream_event" {
            &event["event"]
        } else {
            event
        };
        let kind = inner["type"].as_str()?;
        let body = match kind {
            "message_start" | "assistant" => &inner["message"],
            "message_delta" | "result" => inner,
            _ => return None,
        };
        if kind == "message_start" {
            *self = Self::default();
        }
        if let Some(model) = body["model"].as_str() {
            self.model = Some(model.to_owned());
        }

        let usage = &body["usage"];
        let window = &body["context_window"];
        let used = if let Some(current) = window.get("current_usage") {
            Self::default().apply(current)
        } else if kind == "result"
            && (self.tokens.iter().any(Option::is_some)
                || body["num_turns"].as_u64().is_some_and(|n| n > 1))
        {
            None
        } else {
            self.apply(usage)
        };
        let size = window["context_window_size"]
            .as_u64()
            .or_else(|| window.as_u64())
            .or_else(|| body["contextWindow"].as_u64())
            .or_else(|| usage["context_window"].as_u64())
            .or_else(|| self.model_window(&body["modelUsage"]))
            .filter(|n| *n > 0);
        let cost = body["total_cost_usd"].as_f64().filter(|n| *n >= 0.0);
        let totals = kind == "result" && usage.as_object().is_some_and(|map| !map.is_empty());
        if used.is_none() && size.is_none() && cost.is_none() && !totals {
            return None;
        }
        let mut update = v2::UsageUpdate::new();
        if let Some(used) = used {
            update = update.used(used);
        }
        if let Some(size) = size {
            update = update.size(size);
        }
        if let Some(cost) = cost {
            update = update.cost(v2::Cost::new(cost, "USD"));
        }
        if totals {
            update = update.meta(Meta::from_iter([("anthropic/usage".into(), usage.clone())]));
        }
        Some(update)
    }

    fn model_window(&self, models: &Value) -> Option<u64> {
        let models = models.as_object()?;
        let model = if models.len() == 1 {
            models.values().next()?
        } else {
            models.get(self.model.as_ref()?)?
        };
        model["contextWindow"].as_u64()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use acp_core::schema::TextContent;

    fn sample_questions() -> Questions {
        parse_questions(&json!({"questions":[
            {"question":"Color?","header":"Color","options":[{"label":"Red","description":"Warm"}]},
            {"question":"Parts?","kind":"choice","multiSelect":true,"options":[{"label":"A"},{"label":"B"}]},
            {"question":"Why?","kind":"text"},
            {"question":"How many?","kind":"number","minimum":0,"maximum":5,"default":2}
        ]})).unwrap()
    }

    #[test]
    fn question_forms_have_titled_choices_other_fields_and_optional_numbers() {
        let req = sample_questions().request("session", "tool");
        let v2::ElicitationMode::Form(form) = req.mode else {
            panic!()
        };
        let schema = form.requested_schema;
        assert_eq!(
            schema
                .properties
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["q0", "q0_other", "q1", "q1_other", "q2", "q3"]
        );
        assert_eq!(schema.required, Some(vec![]));
        let fields = json!(schema.properties);
        assert_eq!(
            fields["q0"],
            json!({"type":"string","title":"Color","description":"Color?","oneOf":[{"const":"Red","title":"Red","description":"Warm"}]})
        );
        assert_eq!(fields["q0_other"], json!({"type":"string","title":"Other"}));
        assert_eq!(fields["q1"]["type"], "array");
        assert_eq!(
            fields["q1"]["items"]["anyOf"],
            json!([{"const":"A","title":"A"},{"const":"B","title":"B"}])
        );
        assert_eq!(fields["q2"]["type"], "string");
        assert_eq!(
            fields["q3"],
            json!({"type":"number","minimum":0.0,"maximum":5.0,"default":2.0,"description":"How many?"})
        );
    }

    #[test]
    fn answers_use_question_text_and_omit_skipped_fields() {
        let qs = sample_questions();
        let answers = |content: Value| {
            qs.answers(serde_json::from_value(json!({"content":content})).unwrap())
        };
        assert_eq!(
            answers(json!({"q0":"Red","q1":["A","B"],"q2":"Because","q3":3})),
            json!({"Color?":"Red","Parts?":"A, B","Why?":"Because","How many?":"3"})
        );
        assert_eq!(
            answers(
                json!({"q0":"Red","q0_other":"Blue","q1":["A"],"q1_other":"C","q2":"","q3":1.5})
            ),
            json!({"Color?":"Blue","Parts?":"A, C","How many?":"1.5"})
        );
        assert_eq!(answers(json!({"q1_other":"C"})), json!({"Parts?":"C"}));
        assert_eq!(answers(json!({"q1":[],"q2_other":"ignored"})), json!({}));
    }

    #[test]
    fn malformed_or_unknown_questions_fall_back_as_a_group() {
        for questions in [
            json!([]),
            json!([{"question":"?"}]),
            json!([{"kind":"text"}]),
            json!([{"kind":"text","question":"OK?"},{"question":"Unknown?","kind":"date"}]),
            json!([{"question":"Bad?","options":[{"label":false}]}]),
        ] {
            assert!(parse_questions(&json!({"questions":questions})).is_none());
        }
    }

    #[test]
    fn model_values_keep_distinct_aliases_and_the_custom_launch_id() {
        let response = json!({"models":[
            {"value":"default","displayName":"Default","resolvedModel":"claude-full"},
            {"value":"opus","displayName":"Opus","description":"Large","resolvedModel":"claude-full"},
            {"value":"claude-full","resolvedModel":"claude-full"},
            {"value":"opus"}, {"resolvedModel":"ignore"}, {"value":""}
        ]});
        let models = claude_models(&response, "custom");
        assert_eq!(
            models.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            ["default", "opus", "claude-full", "custom"]
        );
        assert_eq!(models[1].name, "Opus");
        assert_eq!(models[1].description.as_deref(), Some("Large"));
        assert_eq!(models[3].name, "custom");
        assert!(claude_models(&json!({"models":[]}), "custom").is_empty());
        assert!(claude_models(&Value::Null, "default").is_empty());
    }

    #[test]
    fn usage_merges_partial_counts_and_resets_for_the_next_message() {
        let mut state = ClaudeUsage::default();
        let start = json!({"type":"message_start","message":{"model":"a","usage":{
            "input_tokens":10,"cache_creation_input_tokens":2,"cache_read_input_tokens":5,"output_tokens":1}}});
        assert_eq!(state.update(&start).unwrap().used.value(), Some(&18));
        for n in [4, 8] {
            let delta = json!({"type":"message_delta","usage":{"output_tokens":n}});
            assert_eq!(state.update(&delta).unwrap().used.value(), Some(&(17 + n)));
        }
        let result = state
            .update(&json!({"type":"result","usage":{"input_tokens":999},
            "modelUsage":{"a":{"contextWindow":500},"b":{"contextWindow":700}}}))
            .unwrap();
        assert!(result.used.is_undefined());
        assert_eq!(result.size.value(), Some(&500));
        let next = json!({"type":"message_start","message":{"usage":{"input_tokens":3}}});
        assert_eq!(state.update(&next).unwrap().used.value(), Some(&3));
        assert!(
            state
                .update(&json!({"type":"message_delta","usage":{}}))
                .is_none()
        );
        let result = ClaudeUsage::default()
            .update(&json!({"type":"result","usage":{
            "input_tokens":9,"output_tokens":4},"total_cost_usd":0.75}))
            .unwrap();
        assert_eq!(result.used.value(), Some(&13));
        assert_eq!(result.cost.value().unwrap().amount, 0.75);
    }

    #[test]
    fn permission_paths_preserve_both_rename_targets_and_ignore_free_text() {
        let input = json!({
            "notebook_path": "note.ipynb", "target_file": "/absolute",
            "paths": ["a", "b", "", 42, {"path": "a"}],
            "files": [{"file_path": "a"}, {"path": "dir"}],
            "edits": [{"old_path": "../old", "new_path": "new", "content": {"path": "decoy"}}],
            "command": "cat shell.txt", "_meta": {"file_path":"fake"}
        });
        let paths: Vec<_> = tool_locations(&input, std::path::Path::new("/work"))
            .into_iter()
            .map(|l| l.path.0)
            .collect();
        assert_eq!(
            paths,
            [
                "/work/note.ipynb",
                "/absolute",
                "/work/a",
                "/work/b",
                "/work/dir",
                "/work/../old",
                "/work/new"
            ]
            .map(std::path::PathBuf::from)
        );
        assert!(
            tool_locations(
                &json!({"command":"cat /etc/passwd"}),
                std::path::Path::new("/")
            )
            .is_empty()
        );
    }

    #[test]
    fn builds_stream_json_cli_args() {
        let base = HarnessConfig::new()
            .with_model("sonnet")
            .with_effort("high")
            .with_permission_mode(PermissionMode::AcceptEdits);
        let args = build_claude_args(
            &base,
            Some("opus"),
            None,
            Some("1111-2222"),
            None,
            false,
            true,
        );
        assert!(args.contains(&"--input-format".to_owned()));
        assert!(args.contains(&"stream-json".to_owned()));
        assert!(args.contains(&"--include-partial-messages".to_owned()));
        assert!(args.contains(&"--forward-subagent-text".to_owned()));
        assert!(args.contains(&"acceptEdits".to_owned()));
        assert!(args.contains(&"--model".to_owned()));
        assert!(args.windows(2).any(|pair| pair == ["--model", "opus"]));
        assert!(!args.contains(&"sonnet".to_owned()));

        for mode in [
            PermissionMode::Ask,
            PermissionMode::Plan,
            PermissionMode::AcceptEdits,
        ] {
            let base = HarnessConfig::new().with_permission_mode(mode);
            let args = build_claude_args(&base, None, None, None, None, false, false);
            for (flag, value) in [
                ("--permission-prompts", "host"),
                ("--permission-prompt-tool", "stdio"),
            ] {
                assert_eq!(args.iter().filter(|arg| *arg == flag).count(), 1);
                assert!(args.windows(2).any(|pair| pair == [flag, value]));
            }
            assert!(
                !args
                    .iter()
                    .any(|arg| arg == "--dangerously-skip-permissions")
            );
        }
        let base = HarnessConfig::new().with_permission_mode(PermissionMode::AutoApprove);
        let args = build_claude_args(&base, None, None, None, None, false, false);
        assert!(!args.iter().any(|arg| arg == "--permission-prompt-tool"));
    }

    #[test]
    fn translates_dynamic_workflow_progress_to_standard_acp_primitives() {
        let ev = json!({
            "type": "workflow_progress",
            "workflow_id": "wf_1",
            "phase": "fan-out audit",
            "status": "running",
            "tasks": [
                { "id": "sub_a", "title": "Audit auth", "status": "running" },
                { "id": "sub_b", "title": "Audit db", "status": "completed" }
            ]
        });
        let translated = translate_workflow_event(&ev).expect("should translate workflow event");
        assert_eq!(translated.workflow_tool_id.as_deref(), Some("wf_1"));
        assert!(translated.workflow_active);
        assert_eq!(translated.subagent_updates.len(), 2);
        assert!(translated.subagent_updates[0].2);
        assert!(!translated.subagent_updates[1].2);
        let plan = translated.plan.expect("expected plan");
        assert_eq!(plan.len(), 2);
        let tc = translated.tool_update.expect("expected tool_update");
        assert!(tc.meta.value().unwrap().contains_key("anthropic/workflow"));
    }

    #[test]
    fn formats_user_message_ndjson() {
        let msg = build_user_message(&[ContentBlock::Text(TextContent::new("hello claude"))]);
        assert_eq!(msg["type"], "user");
        assert_eq!(msg["message"]["role"], "user");
        assert_eq!(msg["message"]["content"][0]["text"], "hello claude");
    }

    #[test]
    fn translates_tool_use_and_result() {
        let tool_use = json!({
            "type": "tool_use",
            "id": "toolu_123",
            "name": "Bash",
            "input": { "command": "ls -la" }
        });
        let call = claude_tool_use_to_acp(&tool_use).expect("expected tool call");
        assert_eq!(call.kind.value(), Some(&ToolKind::Execute));
        assert_eq!(
            call.title.value().map(String::as_str),
            Some("Bash: `ls -la`")
        );

        let tool_result = json!({
            "type": "tool_result",
            "tool_use_id": "toolu_123",
            "content": "Cargo.toml",
            "is_error": false
        });
        let update = claude_tool_result_to_acp(&tool_result).expect("expected update");
        assert_eq!(update.status.value(), Some(&ToolCallStatus::Completed));
    }
}
