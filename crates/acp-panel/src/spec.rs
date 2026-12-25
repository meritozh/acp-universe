use acp_core::acp::{Client, DynConnectTo};
use serde::Serialize;
use std::{
    collections::HashMap,
    env,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::process::Command;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AgentInfo {
    pub id: String,
    pub label: String,
}
pub type LaunchFuture = Pin<Box<dyn Future<Output = Result<DynConnectTo<Client>, String>>>>;
#[derive(Clone)]
pub struct AgentSpec {
    pub info: AgentInfo,
    launch: Arc<dyn Fn(PathBuf) -> LaunchFuture + Send + Sync>,
}
impl AgentSpec {
    pub fn new(
        id: impl Into<String>,
        label: impl Into<String>,
        launch: impl Fn(PathBuf) -> LaunchFuture + Send + Sync + 'static,
    ) -> Self {
        Self {
            info: AgentInfo {
                id: id.into(),
                label: label.into(),
            },
            launch: Arc::new(launch),
        }
    }
    pub fn custom(
        id: impl Into<String>,
        label: impl Into<String>,
        f: impl Fn() -> DynConnectTo<Client> + Send + Sync + 'static,
    ) -> Self {
        Self::new(id, label, move |_| Box::pin(std::future::ready(Ok(f()))))
    }
    pub(crate) fn launch(&self, cwd: PathBuf) -> LaunchFuture {
        (self.launch)(cwd)
    }
}

pub async fn resolve_cli(name: &str) -> Result<PathBuf, String> {
    static CACHE: OnceLock<Mutex<HashMap<String, PathBuf>>> = OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    if let Some(path) = cache.lock().unwrap().get(name).cloned() {
        return Ok(path);
    }
    let path = find_cli(name)
        .await
        .ok_or_else(|| format!("{name} CLI not found"))?;
    cache.lock().unwrap().insert(name.into(), path.clone());
    Ok(path)
}

#[cfg(unix)]
fn executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    path.is_absolute()
        && path
            .metadata()
            .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn executable(path: &Path) -> bool {
    path.is_absolute() && path.is_file()
}

pub async fn find_cli(name: &str) -> Option<PathBuf> {
    if name.is_empty()
        || name.starts_with('-')
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-+".contains(&c))
    {
        return None;
    }
    let inherited = env::var_os("PATH").unwrap_or_default();
    if let Some(path) = env::split_paths(&inherited)
        .map(|dir| dir.join(name))
        .find(|path| executable(path))
    {
        return Some(path);
    }
    let output = Command::new(env::var_os("SHELL")?)
        .args(["-lic", &format!("command -v {name}")])
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let path = PathBuf::from(
        std::str::from_utf8(&output.stdout)
            .ok()?
            .lines()
            .last()?
            .trim(),
    );
    executable(&path).then_some(path)
}

#[cfg(feature = "claude")]
pub fn claude(
    id: impl Into<String>,
    label: impl Into<String>,
    cfg: impl Fn(PathBuf, PathBuf) -> acp_claude::ClaudeConfig + Send + Sync + 'static,
) -> AgentSpec {
    let cfg = Arc::new(cfg);
    AgentSpec::new(id, label, move |cwd| {
        let cfg = cfg.clone();
        Box::pin(async move {
            let bin = resolve_cli("claude").await?;
            Ok(DynConnectTo::new(acp_claude::ClaudeAgent::new(cfg(
                bin, cwd,
            ))))
        })
    })
}

#[cfg(feature = "codex")]
pub fn codex(
    id: impl Into<String>,
    label: impl Into<String>,
    cfg: impl Fn(PathBuf, PathBuf) -> acp_codex::CodexConfig + Send + Sync + 'static,
) -> AgentSpec {
    let cfg = Arc::new(cfg);
    AgentSpec::new(id, label, move |cwd| {
        let cfg = cfg.clone();
        Box::pin(async move {
            let bin = resolve_cli("codex").await?;
            Ok(DynConnectTo::new(acp_codex::CodexAgent::new(cfg(bin, cwd))))
        })
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Handle, PanelHost};
    use acp_core::schema::{Implementation, McpServer};
    struct Host;
    impl PanelHost for Host {
        type Session = ();
        fn client_info(&self) -> Implementation {
            unreachable!()
        }
        fn cwd(&self, _: &AgentInfo) -> Result<PathBuf, String> {
            unreachable!()
        }
        fn open_session(&self, _: &AgentInfo, _: &Path) -> Result<((), Vec<McpServer>), String> {
            unreachable!()
        }
    }
    #[test]
    fn rejects_invalid_ids() {
        let spec = |id| AgentSpec::custom(id, "Test", || unreachable!());
        assert!(Handle::new(Host, []).is_err());
        assert!(Handle::new(Host, [spec("")]).is_err());
        assert!(Handle::new(Host, [spec("x"), spec("x")]).is_err());
    }
    #[tokio::test]
    async fn cli_lookup() {
        assert!(find_cli("").await.is_none());
        assert!(find_cli("sh; echo bad").await.is_none());
        assert!(!executable(Path::new(".")));
        #[cfg(unix)]
        assert!(executable(&resolve_cli("sh").await.unwrap()));
    }
}
