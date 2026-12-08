use fs_core::{
    FilesystemProvider, FsError, FsResult, HoopaCore, Session, Workspace,
};
use std::path::Path;
use std::sync::Arc;

use super::FuseMountConfig;

pub struct FuserMount {
    mountpoint: std::path::PathBuf,
}

impl FuserMount {
    pub fn mount(
        _core: Arc<HoopaCore>,
        _provider: Arc<dyn FilesystemProvider>,
        _workspace: Workspace,
        _session: Session,
        cfg: FuseMountConfig,
    ) -> FsResult<Self> {
        if let Some(ref pt) = cfg.passthrough {
            let _ = pt.validate()?;
        }
        let _ = cfg.mountpoint;
        Err(FsError::CapabilityUnsupported(format!(
            "Linux FUSE is only supported on Linux, not {} (ENOTSUP)",
            std::env::consts::OS
        )))
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn mmap_supported(&self) -> bool {
        false
    }

    pub fn passthrough_active(&self) -> bool {
        false
    }

    pub fn passthrough_stats(&self) -> (u64, u64) {
        (0, 0)
    }
}
