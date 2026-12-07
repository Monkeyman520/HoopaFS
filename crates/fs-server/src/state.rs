use fs_core::HoopaCore;
use std::sync::Arc;

use crate::auth::TokenStore;
use crate::fuse_mgr::FuseMountManager;
use crate::runtime::BlockingDispatcher;
use crate::workspace_registry::WorkspaceRegistry;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub max_blocking_ops: usize,
    pub admin_token: String,
    pub bind_addr: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_blocking_ops: 64,
            admin_token: "hoopa_admin_dev_token".to_string(),
            bind_addr: "127.0.0.1:8080".to_string(),
        }
    }
}

/// Shared authoritative state for `StandaloneDaemon` (`fs-server`), owning a single
/// `HoopaCore` writer and unified cache shared across `MCP`, `Linux FUSE`, and `HTTP` (`INV-013`).
pub struct DaemonState {
    pub core: Arc<HoopaCore>,
    pub dispatcher: Arc<BlockingDispatcher>,
    pub workspaces: Arc<WorkspaceRegistry>,
    pub tokens: Arc<TokenStore>,
    pub fuse_mgr: Arc<FuseMountManager>,
}

impl DaemonState {
    pub fn new(core: Arc<HoopaCore>, cfg: &ServerConfig) -> Arc<Self> {
        let dispatcher = Arc::new(BlockingDispatcher::new(cfg.max_blocking_ops));
        let workspaces = Arc::new(WorkspaceRegistry::new(core.clone()));
        let tokens = Arc::new(TokenStore::new(core.caps().clone(), &cfg.admin_token));
        let fuse_mgr = Arc::new(FuseMountManager::new(core.clone(), workspaces.clone()));
        Arc::new(Self {
            core,
            dispatcher,
            workspaces,
            tokens,
            fuse_mgr,
        })
    }
}
