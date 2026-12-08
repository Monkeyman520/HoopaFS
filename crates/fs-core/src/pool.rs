use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::cache::{DirtyBufferManager, L1ImmutableBlobCache};
use crate::error::FsResult;
use crate::io::{HandleFastPath, HandleRegistry};
use crate::isolation::{
    CapabilityRegistry, CapabilitySet, DualTrackQuota, IoThrottle, Namespace, QuotaConfig, Session,
    Workspace,
};
use crate::layout::{FileLayoutEngine, LayoutConfig, OverlayCopyUpMode};
use crate::maintenance::{HybridGc, PackCompactor, ReaderPinRegistry, ScrubEngine};
use crate::profile::{FilesystemProfile, PortabilityProfile};
use crate::provider::{FrozenLower, ManagedProvider, OverlayProvider};
use crate::traits::{SharedBlobStore, SharedMetadataStore};
use crate::transaction::{TxgConfig, TxgCoordinator};
use crate::types::{
    BranchId, CommitId, DurabilityMode, InodeId, SessionId, VolumeId, WorkspaceId,
};
use crate::version::VersionEngine;

pub fn now_unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
pub struct CoreConfig {
    pub profile: FilesystemProfile,
    pub durability: DurabilityMode,
    pub layout: LayoutConfig,
    pub l1_cache_bytes: usize,
    pub max_concurrent_ops: usize,
}

impl Default for CoreConfig {
    fn default() -> Self {
        Self {
            profile: FilesystemProfile::DurableStorage,
            durability: DurabilityMode::Durable,
            layout: LayoutConfig::default(),
            l1_cache_bytes: 16 * 1024 * 1024,
            max_concurrent_ops: 128,
        }
    }
}

/// Daemon-free embedded HoopaFS Core Kernel assembling all P0 Stage 1 subsystems
/// behind `MetadataStore` and `BlobStore` trait seams (`ADR-0001`).
pub struct HoopaCore {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
    txg: Arc<TxgCoordinator>,
    layout: Arc<FileLayoutEngine>,
    dirty: Arc<DirtyBufferManager>,
    cache: Arc<L1ImmutableBlobCache>,
    pins: Arc<ReaderPinRegistry>,
    caps: Arc<CapabilityRegistry>,
    quota: Arc<DualTrackQuota>,
    throttle: Arc<IoThrottle>,
    handles: Arc<HandleRegistry>,
    fs: Arc<ManagedProvider>,
    ver: Arc<VersionEngine>,
    gc: Arc<HybridGc>,
    compactor: Arc<PackCompactor>,
    scrub: Arc<ScrubEngine>,
}

impl HoopaCore {
    pub fn new(
        meta: SharedMetadataStore,
        blob: SharedBlobStore,
        cfg: CoreConfig,
    ) -> FsResult<Self> {
        let txg = Arc::new(TxgCoordinator::new(
            meta.clone(),
            blob.clone(),
            TxgConfig {
                profile: cfg.profile,
                default_durability: cfg.durability,
                ..Default::default()
            },
        )?);
        let quota = Arc::new(DualTrackQuota::new(cfg.max_concurrent_ops));
        let caps = Arc::new(CapabilityRegistry::new());
        let dirty = Arc::new(DirtyBufferManager::new(quota.clone()));
        let cache = Arc::new(L1ImmutableBlobCache::new(cfg.l1_cache_bytes));
        let pins = Arc::new(ReaderPinRegistry::new());
        let layout = Arc::new(FileLayoutEngine::new(
            cfg.layout,
            meta.clone(),
            blob.clone(),
            cache.clone(),
            pins.clone(),
        )?);
        let handles = Arc::new(HandleRegistry::new());
        let throttle = Arc::new(IoThrottle::new());
        let fast_path = Arc::new(HandleFastPath::new(
            meta.clone(),
            txg.clone(),
            layout.clone(),
            dirty.clone(),
            caps.clone(),
            quota.clone(),
            handles.clone(),
        )
        .with_throttle(throttle.clone()));
        let fs = Arc::new(ManagedProvider::new(
            meta.clone(),
            txg.clone(),
            layout.clone(),
            fast_path.clone(),
            dirty.clone(),
            caps.clone(),
            quota.clone(),
            handles.clone(),
        ));
        let ver = Arc::new(VersionEngine::new(
            meta.clone(),
            txg.clone(),
            fast_path,
            dirty.clone(),
            handles.clone(),
        ));
        let gc = Arc::new(HybridGc::new(
            meta.clone(),
            blob.clone(),
            pins.clone(),
            handles.clone(),
            quota.clone(),
        ));
        let compactor = Arc::new(PackCompactor::new(
            meta.clone(),
            blob.clone(),
            pins.clone(),
            handles.clone(),
        ));
        let scrub = Arc::new(ScrubEngine::new(meta.clone(), blob.clone()));

        Ok(Self {
            meta,
            blob,
            txg,
            layout,
            dirty,
            cache,
            pins,
            caps,
            quota,
            throttle,
            handles,
            fs,
            ver,
            gc,
            compactor,
            scrub,
        })
    }

    pub fn init_volume(&self, volume_id: VolumeId, root_mode: u32) -> FsResult<(BranchId, CommitId)> {
        self.meta.init_volume(volume_id, root_mode, now_unix_ns())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_workspace(
        &self,
        workspace_id: WorkspaceId,
        volume_id: VolumeId,
        branch_id: BranchId,
        root_inode: InodeId,
        portability: PortabilityProfile,
        capabilities: CapabilitySet,
        quota_cfg: QuotaConfig,
        ephemeral: bool,
    ) -> Workspace {
        self.quota.register_workspace(workspace_id, quota_cfg);
        Workspace {
            id: workspace_id,
            volume_id,
            branch_id,
            namespace: Namespace::new(root_inode, portability),
            capabilities,
            quota: quota_cfg,
            ephemeral,
        }
    }

    pub fn new_session(
        &self,
        session_id: SessionId,
        workspace_id: WorkspaceId,
        caller: impl Into<String>,
    ) -> Session {
        Session {
            id: session_id,
            workspace_id,
            caller_identity: caller.into(),
        }
    }

    /// Creates a `FrozenLowerOverlay` provider bound to `upper_branch_id` and registers its
    /// `FrozenLower` with `HandleFastPath` so read-only lower reads and `Extent Copy-up`
    /// share the Core kernel's unified cache and `BranchEpoch` `ESTALE` enforcement (`ADR-0013`).
    pub fn open_overlay_provider(
        &self,
        upper_branch_id: BranchId,
        lower: Arc<dyn FrozenLower>,
        copy_up_mode: OverlayCopyUpMode,
    ) -> Arc<OverlayProvider> {
        self.fast_path()
            .register_branch_lower(upper_branch_id, lower.clone(), copy_up_mode);
        Arc::new(OverlayProvider::new(
            self.meta.clone(),
            self.txg.clone(),
            self.layout.clone(),
            self.fast_path().clone(),
            self.dirty.clone(),
            self.caps.clone(),
            self.quota.clone(),
            self.handles.clone(),
            lower,
            copy_up_mode,
        ))
    }

    pub fn meta(&self) -> &SharedMetadataStore {
        &self.meta
    }
    pub fn blob(&self) -> &SharedBlobStore {
        &self.blob
    }
    pub fn txg(&self) -> &Arc<TxgCoordinator> {
        &self.txg
    }
    pub fn layout(&self) -> &Arc<FileLayoutEngine> {
        &self.layout
    }
    pub fn dirty(&self) -> &Arc<DirtyBufferManager> {
        &self.dirty
    }
    pub fn cache(&self) -> &Arc<L1ImmutableBlobCache> {
        &self.cache
    }
    pub fn pins(&self) -> &Arc<ReaderPinRegistry> {
        &self.pins
    }
    pub fn caps(&self) -> &Arc<CapabilityRegistry> {
        &self.caps
    }
    pub fn quota(&self) -> &Arc<DualTrackQuota> {
        &self.quota
    }
    pub fn throttle(&self) -> &Arc<IoThrottle> {
        &self.throttle
    }
    pub fn locks(&self) -> &Arc<crate::provider::AdvisoryLockManager> {
        self.handles.locks()
    }
    pub fn handles(&self) -> &Arc<HandleRegistry> {
        &self.handles
    }
    pub fn fs(&self) -> &Arc<ManagedProvider> {
        &self.fs
    }
    pub fn fast_path(&self) -> &Arc<HandleFastPath> {
        self.fs.fast_path()
    }
    pub fn ver(&self) -> &Arc<VersionEngine> {
        &self.ver
    }
    pub fn feed_hub(&self) -> &Arc<crate::version::ChangeFeedHub> {
        self.ver.feed_hub()
    }
    pub fn gc(&self) -> &Arc<HybridGc> {
        &self.gc
    }
    pub fn compactor(&self) -> &Arc<PackCompactor> {
        &self.compactor
    }
    pub fn scrub(&self) -> &Arc<ScrubEngine> {
        &self.scrub
    }
}
