use fs_core::{AuditSink, HoopaCore, RegisteredBufferConfig, RegisteredBufferPool};
use fs_crypto::MemoryAuditSink;
use fs_platform::{DesktopMountManager, probe_fuse_passthrough};
use fs_sync::{InMemorySyncCheckpointStore, MergeDriverRegistry, MergeEngine};
use fs_cluster::{
    ChunkNodeStore, ClusterPoolHandle, FencedGc, LeaseManager, ShardNodeMux, ShardedMetadataRouter,
};
use fs_core::NodeId;
use fs_sync::AutoSyncScheduler;
use parking_lot::Mutex;
use serde_json::json;
use std::sync::Arc;

use crate::auth::TokenStore;
use crate::fuse_mgr::FuseMountManager;
use crate::runtime::BlockingDispatcher;
use crate::workspace_registry::WorkspaceRegistry;

pub const DEFAULT_AUDIT_RING_CAPACITY: usize = 2048;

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
/// `HoopaCore` writer and unified cache shared across `MCP`, `Linux FUSE`, `DesktopMount`,
/// and `HTTP` (`INV-013`).
pub struct DaemonState {
    pub core: Arc<HoopaCore>,
    pub dispatcher: Arc<BlockingDispatcher>,
    pub workspaces: Arc<WorkspaceRegistry>,
    pub tokens: Arc<TokenStore>,
    pub fuse_mgr: Arc<FuseMountManager>,
    pub desktop_mounts: Arc<DesktopMountManager>,
    pub audit: Arc<dyn AuditSink>,
    pub merge_drivers: Arc<MergeDriverRegistry>,
    pub sync_checkpoints: Arc<InMemorySyncCheckpointStore>,
    pub registered_io_pool: Arc<RegisteredBufferPool>,
    pub cluster: Option<Arc<ClusterServerRuntime>>,
}

/// Optional Stage 7 cluster runtime attached only when `fs-server` starts in cluster mode;
/// `None` in Standalone mode so Standalone imposes zero Raft/network overhead (`T0007`).
pub struct ClusterServerRuntime {
    pub node_id: NodeId,
    pub mux: Arc<ShardNodeMux>,
    pub router: Arc<ShardedMetadataRouter>,
    pub leases: Arc<LeaseManager>,
    pub chunk_store: Option<Arc<ChunkNodeStore>>,
    pub fenced_gc: Option<Arc<FencedGc>>,
    pub auto_sync: Mutex<Option<Arc<AutoSyncScheduler>>>,
}

impl ClusterServerRuntime {
    pub fn from_handle(node_id: NodeId, handle: &ClusterPoolHandle) -> Arc<Self> {
        Arc::new(Self {
            node_id,
            mux: Arc::clone(&handle.mux),
            router: Arc::clone(&handle.router),
            leases: Arc::clone(&handle.leases),
            chunk_store: handle.chunk_store.clone(),
            fenced_gc: Some(Arc::clone(&handle.fenced_gc)),
            auto_sync: Mutex::new(None),
        })
    }
}

impl DaemonState {
    pub fn new(core: Arc<HoopaCore>, cfg: &ServerConfig) -> Arc<Self> {
        let audit: Arc<dyn AuditSink> = Arc::new(MemoryAuditSink::new(DEFAULT_AUDIT_RING_CAPACITY));
        Self::new_with_audit(core, cfg, audit)
    }

    pub fn new_with_audit(
        core: Arc<HoopaCore>,
        cfg: &ServerConfig,
        audit: Arc<dyn AuditSink>,
    ) -> Arc<Self> {
        Self::build_state(core, cfg, audit, None)
    }

    pub fn new_with_cluster(
        core: Arc<HoopaCore>,
        cfg: &ServerConfig,
        cluster: Arc<ClusterServerRuntime>,
    ) -> Arc<Self> {
        let audit: Arc<dyn AuditSink> = Arc::new(MemoryAuditSink::new(DEFAULT_AUDIT_RING_CAPACITY));
        Self::build_state(core, cfg, audit, Some(cluster))
    }

    fn build_state(
        core: Arc<HoopaCore>,
        cfg: &ServerConfig,
        audit: Arc<dyn AuditSink>,
        cluster: Option<Arc<ClusterServerRuntime>>,
    ) -> Arc<Self> {
        let dispatcher = Arc::new(BlockingDispatcher::new(cfg.max_blocking_ops));
        let workspaces = Arc::new(WorkspaceRegistry::new(core.clone()));
        let tokens = Arc::new(TokenStore::new(core.caps().clone(), &cfg.admin_token));
        let fuse_mgr = Arc::new(FuseMountManager::new(core.clone(), workspaces.clone()));
        let desktop_mounts = Arc::new(DesktopMountManager::with_audit_sink(audit.clone()));
        let merge_drivers = Arc::new(MergeDriverRegistry::new());
        let sync_checkpoints = Arc::new(InMemorySyncCheckpointStore::new());
        let registered_io_pool = Arc::new(
            RegisteredBufferPool::new(RegisteredBufferConfig::default())
                .expect("valid default RegisteredBufferConfig"),
        );
        Arc::new(Self {
            core,
            dispatcher,
            workspaces,
            tokens,
            fuse_mgr,
            desktop_mounts,
            audit,
            merge_drivers,
            sync_checkpoints,
            registered_io_pool,
            cluster,
        })
    }

    pub fn stage6_capabilities_json(&self) -> serde_json::Value {
        let pt_probe = probe_fuse_passthrough();
        json!({
            "meta_capabilities": self.core.meta().capabilities(),
            "blob_capabilities": self.core.blob().capabilities(),
            "registered_io": self.registered_io_pool.stats(),
            "fuse_passthrough_probe": pt_probe,
        })
    }

    pub fn stage6_metrics_json(&self) -> serde_json::Value {
        json!({
            "capabilities": self.stage6_capabilities_json(),
            "capacity": self.core.blob().capacity_stats(),
            "workspaces": self.workspaces.list(),
            "fuse_mounts": self.fuse_mgr.list(),
        })
    }

    pub fn merge_engine(&self) -> MergeEngine {
        MergeEngine::new(self.core.meta().clone(), self.core.blob().clone())
            .with_audit_sink(self.audit.clone())
    }

    /// Returns the minimum bounded wait deadline configured on either workspace or pool
    /// when `IoThrottle` is in `BoundedThrottle` mode.
    pub fn effective_bounded_throttle_deadline(
        &self,
        ws_id: fs_core::WorkspaceId,
    ) -> Option<std::time::Duration> {
        let mut best: Option<u64> = None;
        for cfg in [
            self.core.throttle().workspace_config(ws_id),
            self.core.throttle().pool_config(),
        ]
        .into_iter()
        .flatten()
        {
            if let fs_core::ThrottleMode::BoundedThrottle { deadline_ms } = cfg.mode {
                best = Some(match best {
                    Some(prev) => prev.min(deadline_ms),
                    None => deadline_ms,
                });
            }
        }
        best.map(std::time::Duration::from_millis)
    }
}
