use crate::AgentInfo;
use acp_core::schema::{Implementation, McpServer, RequestPermissionRequest};
use std::path::{Path, PathBuf};

/// Callbacks are synchronous. Keep them short and do not reenter the handle.
/// Session resources stay on the worker and must release on drop, including forced quit.
pub trait PanelHost: Send + Sync + 'static {
    type Session: 'static;
    fn client_info(&self) -> Implementation;
    fn cwd(&self, agent: &AgentInfo) -> Result<PathBuf, String>;
    fn open_session(
        &self,
        agent: &AgentInfo,
        cwd: &Path,
    ) -> Result<(Self::Session, Vec<McpServer>), String>;
    fn begin_turn(&self, _session: &Self::Session) -> Result<(), String> {
        Ok(())
    }
    fn end_turn(&self, _session: &Self::Session) {}
    fn on_stop(&self) {}
    fn on_shutdown(&self) {}
    fn auto_allow(&self, _agent: &AgentInfo, _req: &RequestPermissionRequest) -> bool {
        false
    }
}
