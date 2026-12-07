use fs_core::{
    BranchId, CapabilitySet, CommitId, FilesystemProvider, FrozenLower, FsError, FsResult,
    HoopaCore, LowerOrigin, OverlayCopyUpMode, PortabilityProfile, QuotaConfig, ROOT_INODE_ID,
    SnapshotLower, VolumeId, Workspace, WorkspaceId,
};
use fs_storage::HostDirFrozenLower;
use fs_image::{ImageViewSelector, PortableImageLower};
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

#[derive(Clone)]
pub struct WorkspaceEntry {
    pub workspace: Workspace,
    pub provider: Arc<dyn FilesystemProvider>,
    pub lower_origin: Option<LowerOrigin>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceSummary {
    pub workspace_id: u64,
    pub volume_id: u64,
    pub branch_id: u64,
    pub is_overlay: bool,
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
                lower_origin: e.lower_origin.clone(),
            })
            .collect()
    }
}
