use fs_core::{FsError, FsResult, HoopaCore, SessionId, WorkspaceId};
use fs_platform::{
    FuseCoherenceMode, FuseMountConfig, FusePassthroughConfig, FuserMount, probe_fuse_passthrough,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::workspace_registry::WorkspaceRegistry;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MountFuseReq {
    pub workspace_id: u64,
    pub mountpoint: PathBuf,
    #[serde(default)]
    pub coherence: FuseCoherenceMode,
    #[serde(default)]
    pub allow_other: bool,
    #[serde(default)]
    pub passthrough: Option<FusePassthroughConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FuseMountInfo {
    pub mount_id: u64,
    pub workspace_id: u64,
    pub mountpoint: PathBuf,
    pub coherence: FuseCoherenceMode,
    pub mmap_supported: bool,
    #[serde(default)]
    pub passthrough_active: bool,
}

struct ActiveMount {
    info: FuseMountInfo,
    _mount: FuserMount,
}

/// Manages Linux FUSE mounts attached to `StandaloneDaemon`'s single authoritative `HoopaCore`.
pub struct FuseMountManager {
    core: Arc<HoopaCore>,
    workspaces: Arc<WorkspaceRegistry>,
    mounts: Mutex<HashMap<u64, ActiveMount>>,
    next_id: AtomicU64,
    next_fuse_sess_id: AtomicU64,
}

impl FuseMountManager {
    pub fn new(core: Arc<HoopaCore>, workspaces: Arc<WorkspaceRegistry>) -> Self {
        Self {
            core,
            workspaces,
            mounts: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            next_fuse_sess_id: AtomicU64::new(900_000),
        }
    }

    pub fn mount(&self, req: MountFuseReq) -> FsResult<FuseMountInfo> {
        let entry = self.workspaces.get(WorkspaceId(req.workspace_id))?;
        let sess_id = SessionId(self.next_fuse_sess_id.fetch_add(1, Ordering::Relaxed));
        let ws = entry.workspace.clone();
        let sess = self.core.new_session(sess_id, ws.id, "linux-fuse");

        let passthrough_active = req
            .passthrough
            .as_ref()
            .map(|p| {
                p.effective_mode() != fs_core::FusePassthroughMode::Disabled
                    && probe_fuse_passthrough().supported
            })
            .unwrap_or(false);
        let cfg = FuseMountConfig {
            mountpoint: req.mountpoint.clone(),
            coherence: req.coherence,
            allow_other: req.allow_other,
            passthrough: req.passthrough,
        };
        let mounted = FuserMount::mount(self.core.clone(), entry.provider, ws, sess, cfg)?;
        let mmap_supported = mounted.mmap_supported();
        let mount_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let info = FuseMountInfo {
            mount_id,
            workspace_id: req.workspace_id,
            mountpoint: req.mountpoint,
            coherence: req.coherence,
            mmap_supported,
            passthrough_active,
        };
        self.mounts.lock().insert(
            mount_id,
            ActiveMount {
                info: info.clone(),
                _mount: mounted,
            },
        );
        Ok(info)
    }

    pub fn unmount(&self, mount_id: u64) -> FsResult<()> {
        self.mounts
            .lock()
            .remove(&mount_id)
            .map(|_| ())
            .ok_or(FsError::NotFound)
    }

    pub fn list(&self) -> Vec<FuseMountInfo> {
        self.mounts
            .lock()
            .values()
            .map(|m| m.info.clone())
            .collect()
    }
}
