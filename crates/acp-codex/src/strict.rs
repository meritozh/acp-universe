//! Codex app-server (checked on 0.178.0) has no RPC for the complete model tool
//! inventory. Verify the tool registration inputs, including the startup model catalog.
use super::*;
use std::path::Path;
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::time::timeout;

const FEATURES: &[&str] = &[
    "apps",
    "plugins",
    "skill_mcp_dependency_install",
    "shell_tool",
    "multi_agent",
    "multi_agent_v2",
    "multi_agent_v2_dynamic_tools",
    "agent_message_board",
    "agent_message_board_mcp",
    "code_mode",
    "code_mode_only",
    "code_mode_host",
    "view_image",
    "image_generation",
    "current_time_reminder",
    "sleep_tool",
    "goals",
    "request_permissions_tool",
    "send_message_to_user_async",
    "deferred_executor",
    "defer_environment_context",
    "multi_env_copy_file",
    "skill_search",
    "host_skills_read",
    "memories",
    "tool_suggest",
    "token_budget",
];

fn direct_tools(form: bool) -> [(&'static str, bool); 2] {
    [
        ("experimental_request_user_input", form),
        ("update_plan", false),
    ]
}

fn mismatch(reason: &str) -> CoreError {
    CoreError::Protocol(format!("Codex tool posture check failed: {reason}"))
}

fn restrict_catalog(catalog: &mut Value, marker: &str) -> Result<(), CoreError> {
    let models = catalog["models"]
        .as_array_mut()
        .filter(|m| !m.is_empty())
        .ok_or_else(|| mismatch("missing model catalog"))?;
    for model in models {
        if model["slug"].as_str().is_none_or(str::is_empty) {
            return Err(mismatch("missing model slug"));
        }
        // Catalog mode takes precedence over features.code_mode*. The host
        // flag alone leaves a callable exec and wait in the model schema.
        model["tool_mode"] = json!("direct");
        model["multi_agent_version"] = json!("disabled");
        model["experimental_supported_tools"] = json!([]);
        model["supports_search_tool"] = json!(false);
        // model/list omits tool_mode. Bind its selected record to this
        // private file, so a silently ignored startup override fails closed.
        model["description"] = json!(marker);
    }
    Ok(())
}

pub(super) async fn configure(
    binary: &Path,
    base: &HarnessConfig,
    args: &mut Vec<String>,
    form: bool,
) -> Result<NamedTempFile, CoreError> {
    let output = acp_core::SpawnOptions::from(base)
        .output(
            binary,
            &["debug".into(), "models".into()],
            Duration::from_secs(30),
        )
        .await?;
    if !output.status.success() {
        let tail = String::from_utf8_lossy(&output.stderr);
        return Err(mismatch(&format!(
            "cannot read model catalog: {}",
            tail.trim()
        )));
    }
    let mut catalog: Value =
        serde_json::from_slice(&output.stdout).map_err(|_| mismatch("invalid model catalog"))?;
    let file = NamedTempFile::new()?;
    restrict_catalog(&mut catalog, &marker(file.path()))?;
    serde_json::to_writer(file.as_file(), &catalog)?;
    for key in FEATURES {
        args.extend(["--disable".into(), (*key).to_owned()]);
    }
    for (key, enabled) in direct_tools(form) {
        args.extend(["-c".into(), format!("tools.{key}.enabled={enabled}")]);
    }
    for setting in [
        "agents.enabled=false",
        "features.unified_exec=false",
        r#"web_search="disabled""#,
    ] {
        args.extend(["-c".into(), setting.into()]);
    }
    args.extend([
        "-c".into(),
        format!("model_catalog_json={}", json!(file.path())),
    ]);
    Ok(file)
}

fn marker(path: &Path) -> String {
    format!(
        "ACP direct tools {}",
        path.file_name().unwrap().to_string_lossy()
    )
}

pub(super) fn check_config(reply: &Value, path: &Path, form: bool) -> Result<(), CoreError> {
    let config = &reply["config"];
    if !FEATURES.iter().all(|key| config["features"][*key] == false)
        || config["features"]["unified_exec"] != false
        || config["agents"]["enabled"] != false
        || config["web_search"] != "disabled"
    {
        return Err(mismatch("features not disabled"));
    }
    // The merged tools object only serializes web_search in 0.178.0.
    let Some(layers) = reply["layers"].as_array() else {
        return Err(mismatch("missing direct tool configuration"));
    };
    let expected = direct_tools(form);
    let mut session_flags = HashSet::new();
    for layer in layers {
        let Some(origin) = layer["name"]["type"].as_str() else {
            return Err(mismatch("missing direct tool configuration"));
        };
        for (key, enabled) in expected {
            let value = &layer["config"]["tools"][key]["enabled"];
            if value.is_null() {
                continue;
            }
            if origin != "sessionFlags" || value != enabled {
                return Err(mismatch("missing direct tool configuration"));
            }
            session_flags.insert(key);
        }
    }
    if config["model_catalog_json"] != json!(path) || session_flags.len() != expected.len() {
        return Err(mismatch("missing direct tool configuration"));
    }
    Ok(())
}

pub(super) fn is_direct_model(entry: &Value, path: &Path) -> bool {
    entry["multiAgentVersion"] == "disabled" && entry["description"] == marker(path)
}

impl AppServerHandle {
    pub(super) async fn verify_tools(&self, thread: &str, model: &Value) -> acp::Result<()> {
        let file = self
            .catalog
            .as_ref()
            .ok_or_else(|| mismatch("missing catalog"))?;
        let models = self
            .request("model/list", json!({"includeHidden":true}))
            .await?;
        if model.as_str().is_none()
            || !models["data"].as_array().is_some_and(|list| {
                list.iter()
                    .any(|m| m["model"] == *model && is_direct_model(m, file.path()))
            })
        {
            return Err(mismatch("direct model catalog not loaded").into());
        }
        // unified_exec is forced on by the CLI. shell_tool gates registration
        // of both exec_command and write_stdin, regardless of unified_exec.
        let reply = self
            .request(
                "experimentalFeature/list",
                json!({"threadId":thread,"limit":500}),
            )
            .await?;
        let mut missing: HashSet<_> = FEATURES.iter().copied().collect();
        for feature in reply["data"]
            .as_array()
            .ok_or_else(|| mismatch("missing thread features"))?
        {
            if let Some(name) = feature["name"].as_str()
                && FEATURES.contains(&name)
                && (feature["enabled"] != false || !missing.remove(name))
            {
                return Err(mismatch(&format!("unexpected thread feature {name}")).into());
            }
        }
        if !missing.is_empty() || reply.get("nextCursor") != Some(&Value::Null) {
            return Err(mismatch("incomplete thread features").into());
        }
        Ok(())
    }
}

pub(super) const FOREIGN: &str =
    "Codex tool posture violation: unexpected foreign thread. Session closed.";

pub(super) fn foreign_thread<'a>(params: &'a Value, owner: Option<&str>) -> Option<&'a str> {
    // Only inspect protocol fields, never arbitrary tool inputs or outputs.
    let item = &params["item"];
    [
        &params["threadId"],
        &params["conversationId"],
        &params["thread"]["id"],
        &item["agentThreadId"],
        &item["senderThreadId"],
    ]
    .into_iter()
    .chain(item["receiverThreadIds"].as_array().into_iter().flatten())
    .filter_map(Value::as_str)
    .find(|id| Some(*id) != owner)
}

pub(super) async fn interrupt(
    process: &JsonLinesProcess,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
    thread: &str,
    params: &Value,
) {
    // Empty turnId is Codex's startup interrupt (thread/started has no turn).
    let turn = if params["threadId"] == thread {
        params["turnId"]
            .as_str()
            .or_else(|| params["turn"]["id"].as_str())
    } else {
        None
    };
    let _ = process.send_json(&json!({"jsonrpc":"2.0","id":-1,"method":"turn/interrupt",
        "params":{"threadId":thread,"turnId":turn.unwrap_or_default()}}));
    // Allow the queued interrupt to reach stdin before group teardown. Never
    // service another request or wait indefinitely for a targeted interrupt.
    let _ = timeout(Duration::from_millis(200), async {
        while let Some(line) = rx.recv().await {
            if let Ok(msg) = serde_json::from_str::<IncomingRpcMessage>(&line)
                && msg.method.is_none()
                && msg.id == Some(json!(-1))
            {
                break;
            }
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_tools_require_the_negotiated_input_flag_and_no_plan() {
        let path = Path::new("/tmp/catalog");
        let mut features = json!({"unified_exec":false});
        for key in FEATURES {
            features[*key] = json!(false);
        }
        for form in [false, true] {
            let mut reply = json!({
                "config":{"features":features,"agents":{"enabled":false},"web_search":"disabled","model_catalog_json":path},
                "layers":[{"name":{"type":"sessionFlags"},"config":{"tools":{
                    "experimental_request_user_input":{"enabled":form},"update_plan":{"enabled":false}
                }}}]
            });
            check_config(&reply, path, form).unwrap();
            assert!(check_config(&reply, path, !form).is_err());
            reply["layers"][0]["config"]["tools"]["update_plan"]["enabled"] = json!(true);
            assert!(check_config(&reply, path, form).is_err());
        }
    }

    #[test]
    fn picker_only_exposes_direct_models_and_removes_the_private_marker() {
        let path = Path::new("/tmp/catalog");
        let mut models = CodexModels::default();
        models
            .add_page(
                &json!({"data":[
                    {"model":"safe","description":marker(path),"multiAgentVersion":"disabled"},
                    {"model":"enabled","description":marker(path),"multiAgentVersion":"v2"},
                    {"model":"foreign","description":"other","multiAgentVersion":"disabled"}
                ]}),
                Some(path),
            )
            .unwrap();
        assert_eq!(models.choices.len(), 1);
        assert_eq!(models.choices[0].id, "safe");
        assert_eq!(models.choices[0].description, None);
    }

    #[test]
    fn catalog_preserves_model_and_instructions_but_removes_indirect_tools() {
        let mut catalog = json!({"models":[{"slug":"a","base_instructions":"keep","tool_mode":"code_mode_only","experimental_supported_tools":["clock"],"multi_agent_version":"v2"},{"slug":"b"}]});
        restrict_catalog(&mut catalog, "test").unwrap();
        assert_eq!(catalog["models"][0]["base_instructions"], "keep");
        for (model, slug) in catalog["models"].as_array().unwrap().iter().zip(["a", "b"]) {
            assert_eq!(model["slug"], slug);
            assert_eq!(model["tool_mode"], "direct");
            assert_eq!(model["multi_agent_version"], "disabled");
            assert_eq!(model["experimental_supported_tools"], json!([]));
            assert_eq!(model["supports_search_tool"], false);
        }
        for mut invalid in [json!({}), json!({"models":[]}), json!({"models":[null]})] {
            assert!(restrict_catalog(&mut invalid, "test").is_err());
        }
    }

    #[test]
    fn foreign_identity_is_checked_only_in_protocol_fields() {
        for params in [
            json!({"threadId":"other"}),
            json!({"thread":{"id":"other"}}),
            json!({"conversationId":"other"}),
            json!({"threadId":"own","item":{"agentThreadId":"other"}}),
            json!({"threadId":"own","item":{"receiverThreadIds":["own","other"]}}),
        ] {
            assert_eq!(foreign_thread(&params, Some("own")), Some("other"));
        }
        for params in [
            json!({}),
            json!({"threadId":"own","item":{"arguments":{"threadId":"other"}}}),
        ] {
            assert_eq!(foreign_thread(&params, Some("own")), None);
        }
    }
}
