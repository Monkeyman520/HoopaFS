use fs_core::{
    BranchId, CapabilitySet, CommitId, ContainmentLevel, ContainmentPolicy, DurabilityMode,
    FilesystemProvider, FrozenLower, FsError, FsResult, HoopaCore, LowerOrigin, OverlayCopyUpMode,
    PoolReservesConfig, PortabilityProfile, ProviderCapabilities, QuotaConfig, ROOT_INODE_ID,
    SnapshotLower, ThrottleConfig, VolumeId, Workspace, WorkspaceId,
};
use fs_image::{
    DiskBlockCache, HttpRangeSource, ImageViewSelector, OpenDalRangeSource, PfsByteSource,
    PortableImageLower,
};
use fs_platform::{PassthroughConfig, PassthroughProvider};
use fs_storage::{
    ExternalMountBackend, ExternalMountFrozenLower, ExternalMountProtocol, HostDirFrozenLower,
    OpenDalServiceConfig, TarFrozenLower, ZipFrozenLower,
};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OverlayLowerSpec {
    SnapshotCommit {
        volume_id: u64,
        commit_id: u64,
    },
    HostDirectory {
        path: PathBuf,
    },
    PortableImage {
        path: PathBuf,
        #[serde(default)]
        selector: Option<ImageViewSelector>,
    },
    ZipArchive {
        path: PathBuf,
    },
    TarArchive {
        path: PathBuf,
    },
    ExternalMount {
        root: PathBuf,
        #[serde(default = "default_nfs_protocol")]
        protocol: ExternalMountProtocol,
    },
    RemotePortableImage {
        url: Option<String>,
        s3_endpoint: Option<String>,
        bucket: Option<String>,
        key: Option<String>,
        region: Option<String>,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        #[serde(default)]
        selector: Option<ImageViewSelector>,
        disk_cache_dir: Option<PathBuf>,
    },
}

fn default_nfs_protocol() -> ExternalMountProtocol {
    ExternalMountProtocol::Nfs
}

#[derive(Debug, Clone)]
pub struct CreateManagedWorkspaceReq {
    pub workspace_id: Option<u64>,
    pub volume_id: u64,
    pub branch_id: u64,
    pub portability: PortabilityProfile,
    pub capabilities: CapabilitySet,
    pub quota: QuotaConfig,
    pub ephemeral: bool,
}

#[derive(Debug, Clone)]
pub struct CreateOverlayWorkspaceReq {
    pub workspace_id: Option<u64>,
    pub upper_volume_id: Option<u64>,
    pub lower: OverlayLowerSpec,
    pub copy_up_mode: OverlayCopyUpMode,
    pub portability: PortabilityProfile,
    pub capabilities: CapabilitySet,
    pub quota: QuotaConfig,
    pub ephemeral: bool,
}

#[derive(Debug, Clone)]
pub struct CreatePortableRoWorkspaceReq {
    pub workspace_id: Option<u64>,
    pub upper_volume_id: Option<u64>,
    pub path: PathBuf,
    pub selector: Option<ImageViewSelector>,
    pub portability: PortabilityProfile,
    pub quota: QuotaConfig,
}
#[derive(Debug, Clone)]
pub struct CreatePassthroughWorkspaceReq {
    pub workspace_id: Option<u64>,
    pub host_root: PathBuf,
    pub containment_policy: ContainmentPolicy,
    pub portability: PortabilityProfile,
    pub capabilities: CapabilitySet,
    pub quota: QuotaConfig,
    pub throttle: Option<ThrottleConfig>,
    pub ephemeral: bool,
}

#[derive(Clone)]
pub struct WorkspaceEntry {
    pub workspace: Workspace,
    pub provider: Arc<dyn FilesystemProvider>,
    pub lower_origin: Option<LowerOrigin>,
    pub is_passthrough: bool,
    pub containment_level: Option<ContainmentLevel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceSummary {
    pub workspace_id: u64,
    pub volume_id: u64,
    pub branch_id: u64,
    pub is_overlay: bool,
    pub is_passthrough: bool,
    pub containment_level: Option<ContainmentLevel>,
    pub capabilities: ProviderCapabilities,
    pub lower_origin: Option<LowerOrigin>,
}

/// Manages `Managed` and `FrozenLowerOverlay` workspaces over one authoritative `HoopaCore`
/// (`CONSTITUTION.md` Article 1 §3).
pub struct WorkspaceRegistry {
    core: Arc<HoopaCore>,
    entries: RwLock<HashMap<WorkspaceId, WorkspaceEntry>>,
    next_ws_id: AtomicU64,
    next_vol_id: AtomicU64,
}

impl WorkspaceRegistry {
    pub fn new(core: Arc<HoopaCore>) -> Self {
        Self {
            core,
            entries: RwLock::new(HashMap::new()),
            next_ws_id: AtomicU64::new(100),
            next_vol_id: AtomicU64::new(1000),
        }
    }

    pub fn create_managed(&self, req: CreateManagedWorkspaceReq) -> FsResult<WorkspaceEntry> {
        let ws_id = WorkspaceId(
            req.workspace_id
                .unwrap_or_else(|| self.next_ws_id.fetch_add(1, Ordering::Relaxed)),
        );
        if self.entries.read().contains_key(&ws_id) {
            return Err(FsError::AlreadyExists);
        }
        let branch_id = BranchId(req.branch_id);
        let _ = self
            .core
            .meta()
            .get_branch(branch_id)?
            .ok_or(FsError::NotFound)?;

        let ws = self.core.open_workspace(
            ws_id,
            VolumeId(req.volume_id),
            branch_id,
            ROOT_INODE_ID,
            req.portability,
            req.capabilities,
            req.quota,
            req.ephemeral,
        );
        let entry = WorkspaceEntry {
            workspace: ws,
            provider: self.core.fs().clone(),
            lower_origin: None,
            is_passthrough: false,
            containment_level: None,
        };
        self.entries.write().insert(ws_id, entry.clone());
        Ok(entry)
    }

    pub fn create_overlay(&self, req: CreateOverlayWorkspaceReq) -> FsResult<WorkspaceEntry> {
        let ws_id = WorkspaceId(
            req.workspace_id
                .unwrap_or_else(|| self.next_ws_id.fetch_add(1, Ordering::Relaxed)),
        );
        if self.entries.read().contains_key(&ws_id) {
            return Err(FsError::AlreadyExists);
        }

        let lower: Arc<dyn FrozenLower> = match req.lower {
            OverlayLowerSpec::SnapshotCommit {
                volume_id,
                commit_id,
            } => Arc::new(SnapshotLower::new(
                self.core.meta().clone(),
                self.core.layout().clone(),
                VolumeId(volume_id),
                CommitId(commit_id),
            )?),
            OverlayLowerSpec::HostDirectory { path } => {
                Arc::new(HostDirFrozenLower::open(&path)?)
            }
            OverlayLowerSpec::PortableImage { path, selector } => Arc::new(
                PortableImageLower::open(&path, selector.unwrap_or_default())?,
            ),
            OverlayLowerSpec::ZipArchive { path } => Arc::new(ZipFrozenLower::open(&path)?),
            OverlayLowerSpec::TarArchive { path } => Arc::new(TarFrozenLower::open(&path)?),
            OverlayLowerSpec::ExternalMount { root, protocol } => {
                let backend = ExternalMountBackend::open(
                    &root,
                    protocol,
                    DurabilityMode::Writeback,
                    PoolReservesConfig::default(),
                    false,
                )?;
                Arc::new(ExternalMountFrozenLower::open(&backend)?)
            }
            OverlayLowerSpec::RemotePortableImage {
                url,
                s3_endpoint,
                bucket,
                key,
                region,
                access_key_id,
                secret_access_key,
                selector,
                disk_cache_dir,
            } => {
                let src: Arc<dyn PfsByteSource> = if let Some(u) = url {
                    Arc::new(HttpRangeSource::open(&u)?)
                } else {
                    let ep = s3_endpoint.ok_or_else(|| {
                        FsError::InvalidArgument("missing url or s3_endpoint".into())
                    })?;
                    let bkt = bucket.ok_or_else(|| {
                        FsError::InvalidArgument("missing S3 bucket".into())
                    })?;
                    let k = key.ok_or_else(|| FsError::InvalidArgument("missing S3 key".into()))?;
                    let cfg = OpenDalServiceConfig::S3 {
                        bucket: bkt,
                        endpoint: ep,
                        region: region.unwrap_or_else(|| "us-east-1".into()),
                        root: String::new(),
                        access_key_id: access_key_id.unwrap_or_default(),
                        secret_access_key: secret_access_key.unwrap_or_default(),
                    };
                    Arc::new(OpenDalRangeSource::from_config(&cfg, k)?)
                };
                let disk_cache = match disk_cache_dir {
                    Some(d) => Some(Arc::new(DiskBlockCache::open(d)?)),
                    None => None,
                };
                Arc::new(PortableImageLower::open_source(
                    src,
                    selector.unwrap_or_default(),
                    fs_image::DEFAULT_LAZY_CACHE_BYTES,
                    disk_cache,
                    &[],
                    None,
                )?)
            }
        };

        let upper_vol = VolumeId(
            req.upper_volume_id
                .unwrap_or_else(|| self.next_vol_id.fetch_add(1, Ordering::Relaxed)),
        );
        let (upper_br, _) = self.core.init_volume(upper_vol, 0o755)?;
        let provider = self
            .core
            .open_overlay_provider(upper_br, lower.clone(), req.copy_up_mode);

        let ws = self.core.open_workspace(
            ws_id,
            upper_vol,
            upper_br,
            ROOT_INODE_ID,
            req.portability,
            req.capabilities,
            req.quota,
            req.ephemeral,
        );
        let entry = WorkspaceEntry {
            workspace: ws,
            provider,
            lower_origin: Some(lower.origin().clone()),
            is_passthrough: false,
            containment_level: None,
        };
        self.entries.write().insert(ws_id, entry.clone());
        Ok(entry)
    }

    /// Mounts a read-only `.pfs` `Lazy Mount` workspace (`IMG-004`, `INV-026`, `INV-031`)
    /// strictly enforcing `CapabilitySet::read_only()` across `MCP`, `HTTP`, and `Linux FUSE`.
    pub fn create_portable_ro(
        &self,
        req: CreatePortableRoWorkspaceReq,
    ) -> FsResult<WorkspaceEntry> {
        self.create_overlay(CreateOverlayWorkspaceReq {
            workspace_id: req.workspace_id,
            upper_volume_id: req.upper_volume_id,
            lower: OverlayLowerSpec::PortableImage {
                path: req.path,
                selector: req.selector,
            },
            copy_up_mode: OverlayCopyUpMode::ExtentCopyUp,
            portability: req.portability,
            capabilities: CapabilitySet::read_only(),
            quota: req.quota,
            ephemeral: true,
        })
    }

    pub fn create_passthrough(
        &self,
        req: CreatePassthroughWorkspaceReq,
    ) -> FsResult<WorkspaceEntry> {
        let ws_id = WorkspaceId(
            req.workspace_id
                .unwrap_or_else(|| self.next_ws_id.fetch_add(1, Ordering::Relaxed)),
        );
        if self.entries.read().contains_key(&ws_id) {
            return Err(FsError::AlreadyExists);
        }
        let provider = PassthroughProvider::open_with_core(
            PassthroughConfig {
                root_path: req.host_root,
                containment_policy: req.containment_policy,
                xattr_limits: Default::default(),
            },
            &self.core,
        )?;
        let containment_level = Some(provider.capabilities().containment_level);
        let ws = self.core.open_workspace(
            ws_id,
            VolumeId(0),
            BranchId(0),
            ROOT_INODE_ID,
            req.portability,
            req.capabilities,
            req.quota,
            req.ephemeral,
        );
        if let Some(cfg) = req.throttle {
            self.core.throttle().register_workspace(ws_id, cfg);
        }
        let entry = WorkspaceEntry {
            workspace: ws,
            provider: Arc::new(provider),
            lower_origin: None,
            is_passthrough: true,
            containment_level,
        };
        self.entries.write().insert(ws_id, entry.clone());
        Ok(entry)
    }

    pub fn set_workspace_throttle(
        &self,
        ws_id: WorkspaceId,
        cfg: Option<ThrottleConfig>,
    ) -> FsResult<()> {
        if !self.entries.read().contains_key(&ws_id) {
            return Err(FsError::NotFound);
        }
        match cfg {
            Some(c) => self.core.throttle().register_workspace(ws_id, c),
            None => self.core.throttle().clear_workspace(ws_id),
        }
        Ok(())
    }

    pub fn set_pool_throttle(&self, cfg: Option<ThrottleConfig>) {
        self.core.throttle().set_pool_limit(cfg);
    }

    pub fn get(&self, ws_id: WorkspaceId) -> FsResult<WorkspaceEntry> {
        self.entries
            .read()
            .get(&ws_id)
            .cloned()
            .ok_or(FsError::NotFound)
    }

    pub fn remove(&self, ws_id: WorkspaceId) -> FsResult<()> {
        let entry = self
            .entries
            .write()
            .remove(&ws_id)
            .ok_or(FsError::NotFound)?;
        self.core.caps().revoke_workspace(ws_id);
        self.core.throttle().clear_workspace(ws_id);
        if entry.lower_origin.is_some() {
            self.core
                .fast_path()
                .unregister_branch_lower(entry.workspace.branch_id);
        }
        Ok(())
    }

    pub fn list(&self) -> Vec<WorkspaceSummary> {
        self.entries
            .read()
            .values()
            .map(|e| WorkspaceSummary {
                workspace_id: e.workspace.id.0,
                volume_id: e.workspace.volume_id.0,
                branch_id: e.workspace.branch_id.0,
                is_overlay: e.lower_origin.is_some(),
                is_passthrough: e.is_passthrough,
                containment_level: e.containment_level,
                capabilities: e.provider.capabilities(),
                lower_origin: e.lower_origin.clone(),
            })
            .collect()
    }
}
