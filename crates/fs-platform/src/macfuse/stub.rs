#![cfg(not(target_os = "macos"))]

use fs_core::{
    BranchEpoch, BranchId, DesktopMountCapabilities, FilesystemProvider, FsError, FsResult,
    HoopaCore, MountDescriptor, MountKind, Session, Workspace,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{MacFuseMountConfig, build_macfuse_mount_args};
use crate::mount::{MountAdapter, MountRequest};

pub fn probe_macfuse() -> DesktopMountCapabilities {
    DesktopMountCapabilities {
        kind: MountKind::MacFuse,
        supported: false,
        reason: Some(format!(
            "macFUSE is only supported on macOS, not {} (ENOTSUP)",
            std::env::consts::OS
        )),
    }
}

pub struct MacFuseMount {
    mountpoint: PathBuf,
}

impl MacFuseMount {
    pub fn mount(
        _core: Arc<HoopaCore>,
        _provider: Arc<dyn FilesystemProvider>,
        _workspace: Workspace,
        _session: Session,
        cfg: MacFuseMountConfig,
    ) -> FsResult<Self> {
        let _ = build_macfuse_mount_args(&cfg)?;
        Err(FsError::CapabilityUnsupported(format!(
            "macFUSE is only supported on macOS, not {} (ENOTSUP)",
            std::env::consts::OS
        )))
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }
}

#[derive(Debug, Default)]
pub struct MacFuseAdapter;

impl MacFuseAdapter {
    pub fn new() -> Self {
        Self
    }
}

impl MountAdapter for MacFuseAdapter {
    fn kind(&self) -> MountKind {
        MountKind::MacFuse
    }

    fn probe(&self) -> DesktopMountCapabilities {
        probe_macfuse()
    }

    fn mount(
        &self,
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        req: &MountRequest,
    ) -> FsResult<MountDescriptor> {
        let mut cfg = MacFuseMountConfig::new(&req.target);
        cfg.coherence = req.coherence;
        cfg.allow_other = req.allow_other;
        cfg.volname = req.volume_label.clone();
        cfg.passthrough = req.passthrough;
        let _ = MacFuseMount::mount(core, provider, workspace, session, cfg)?;
        unreachable!()
    }

    fn unmount(&self, _mount_id: &str) -> FsResult<()> {
        Err(FsError::NotFound)
    }

    fn invalidate_branch(&self, _branch_id: BranchId, _new_epoch: BranchEpoch) {}
}
