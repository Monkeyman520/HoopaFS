#![cfg(not(target_os = "windows"))]

use fs_core::{
    BranchEpoch, BranchId, DesktopMountCapabilities, FilesystemProvider, FsError, FsResult,
    HoopaCore, MountDescriptor, MountKind, Session, Workspace,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::mount::{MountAdapter, MountRequest};

pub fn probe_winfsp() -> DesktopMountCapabilities {
    DesktopMountCapabilities {
        kind: MountKind::WinFsp,
        supported: false,
        reason: Some(format!(
            "WinFsp is only supported on Windows, not {} (ENOTSUP)",
            std::env::consts::OS
        )),
    }
}

pub struct WinFspMount {
    mountpoint: PathBuf,
}

impl WinFspMount {
    pub fn mount(
        _core: Arc<HoopaCore>,
        _provider: Arc<dyn FilesystemProvider>,
        _workspace: Workspace,
        _session: Session,
        mountpoint: impl Into<PathBuf>,
        _volume_label: impl Into<String>,
        _read_only: bool,
    ) -> FsResult<Self> {
        let _ = mountpoint.into();
        Err(FsError::CapabilityUnsupported(format!(
            "WinFsp is only supported on Windows, not {} (ENOTSUP)",
            std::env::consts::OS
        )))
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }
}

#[derive(Debug, Default)]
pub struct WinFspAdapter;

impl WinFspAdapter {
    pub fn new() -> Self {
        Self
    }
}

impl MountAdapter for WinFspAdapter {
    fn kind(&self) -> MountKind {
        MountKind::WinFsp
    }

    fn probe(&self) -> DesktopMountCapabilities {
        probe_winfsp()
    }

    fn mount(
        &self,
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        req: &MountRequest,
    ) -> FsResult<MountDescriptor> {
        if let Some(ref pt) = req.passthrough {
            pt.validate()?;
        }
        let _ = WinFspMount::mount(
            core,
            provider,
            workspace,
            session,
            &req.target,
            &req.volume_label,
            req.read_only,
        )?;
        unreachable!()
    }

    fn unmount(&self, _mount_id: &str) -> FsResult<()> {
        Err(FsError::NotFound)
    }

    fn invalidate_branch(&self, _branch_id: BranchId, _new_epoch: BranchEpoch) {}
}
