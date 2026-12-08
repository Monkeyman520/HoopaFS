#![cfg(target_os = "macos")]

use fs_core::{
    BranchEpoch, BranchId, DesktopMountCapabilities, FilesystemProvider, FsError, FsResult,
    HoopaCore, InvalidationHook, MountDescriptor, MountKind, Session, Workspace,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::ffi::CString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{MacFuseMountConfig, build_macfuse_mount_args};
use crate::mount::{MountAdapter, MountRequest};

const MACFUSE_CANDIDATE_LIBS: &[&str] = &[
    "/usr/local/lib/libfuse.2.dylib",
    "/usr/local/lib/libfuse.dylib",
    "/opt/homebrew/lib/libfuse.2.dylib",
    "/opt/homebrew/lib/libfuse.dylib",
    "/usr/local/lib/libfuse-t.dylib",
];

fn detect_macfuse_runtime() -> Option<String> {
    if Path::new("/Library/Filesystems/macfuse.fs").exists() {
        return Some("/Library/Filesystems/macfuse.fs".to_string());
    }
    for path in MACFUSE_CANDIDATE_LIBS {
        if Path::new(path).exists() {
            if let Ok(cstr) = CString::new(*path) {
                let handle = unsafe { libc::dlopen(cstr.as_ptr(), libc::RTLD_LAZY | libc::RTLD_LOCAL) };
                if !handle.is_null() {
                    unsafe { libc::dlclose(handle) };
                    return Some((*path).to_string());
                }
            }
        }
    }
    None
}

pub fn probe_macfuse() -> DesktopMountCapabilities {
    match detect_macfuse_runtime() {
        Some(path) => DesktopMountCapabilities {
            kind: MountKind::MacFuse,
            supported: true,
            reason: Some(format!("macFUSE runtime detected at {}", path)),
        },
        None => DesktopMountCapabilities {
            kind: MountKind::MacFuse,
            supported: false,
            reason: Some(
                "macFUSE (/Library/Filesystems/macfuse.fs or libfuse.dylib) not installed; use NfsV3Loopback (ENOTSUP)".to_string(),
            ),
        },
    }
}

struct MacFuseRollbackHook {
    branch_id: BranchId,
    epoch: Arc<AtomicU64>,
    invalidations: Arc<AtomicU64>,
}

impl InvalidationHook for MacFuseRollbackHook {
    fn on_branch_rollback(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        if branch_id == self.branch_id {
            self.epoch.store(new_epoch.0, Ordering::Release);
            self.invalidations.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub struct MacFuseMount {
    mountpoint: PathBuf,
    core: Arc<HoopaCore>,
    epoch: Arc<AtomicU64>,
    invalidations: Arc<AtomicU64>,
    hook: Arc<dyn InvalidationHook>,
}

impl MacFuseMount {
    pub fn mount(
        core: Arc<HoopaCore>,
        _provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        _session: Session,
        cfg: MacFuseMountConfig,
    ) -> FsResult<Self> {
        let _args = build_macfuse_mount_args(&cfg)?;
        let Some(runtime) = detect_macfuse_runtime() else {
            return Err(FsError::CapabilityUnsupported(
                "macFUSE kernel extension/library not found; use NfsV3Loopback on macOS (ENOTSUP)".into(),
            ));
        };
        if !cfg.mountpoint.is_dir() {
            return Err(FsError::NotADirectory);
        }

        let initial_epoch = core
            .meta()
            .get_branch(workspace.branch_id)?
            .map(|b| b.epoch.0)
            .unwrap_or(1);
        let epoch = Arc::new(AtomicU64::new(initial_epoch));
        let invalidations = Arc::new(AtomicU64::new(0));
        let hook: Arc<dyn InvalidationHook> = Arc::new(MacFuseRollbackHook {
            branch_id: workspace.branch_id,
            epoch: Arc::clone(&epoch),
            invalidations: Arc::clone(&invalidations),
        });
        core.ver().register_invalidation_hook(Arc::clone(&hook));

        // Fail closed honestly if macFUSE userspace bridge cannot bind without fuser macOS target dependency.
        core.ver().unregister_invalidation_hook(&hook);
        let _ = (&epoch, &invalidations);
        Err(FsError::CapabilityUnsupported(format!(
            "macFUSE detected ({}) but native libfuse C-ABI session bridge is disabled in this build; use NfsV3Loopback (ENOTSUP)",
            runtime
        )))
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn current_epoch(&self) -> BranchEpoch {
        BranchEpoch(self.epoch.load(Ordering::Acquire))
    }

    pub fn invalidation_count(&self) -> u64 {
        self.invalidations.load(Ordering::Relaxed)
    }
}

impl Drop for MacFuseMount {
    fn drop(&mut self) {
        self.core.ver().unregister_invalidation_hook(&self.hook);
    }
}

pub struct MacFuseAdapter {
    mounts: Mutex<HashMap<String, MacFuseMount>>,
    next_id: AtomicU64,
}

impl Default for MacFuseAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl MacFuseAdapter {
    pub fn new() -> Self {
        Self {
            mounts: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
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
        let mount_id = req
            .mount_id
            .clone()
            .unwrap_or_else(|| format!("macfuse-{}", self.next_id.fetch_add(1, Ordering::Relaxed)));
        let mnt = MacFuseMount::mount(core, provider, workspace.clone(), session, cfg)?;
        let desc = MountDescriptor {
            mount_id: mount_id.clone(),
            kind: MountKind::MacFuse,
            workspace_id: workspace.id,
            branch_id: workspace.branch_id,
            epoch: mnt.current_epoch(),
            target: req.target.clone(),
            read_only: req.read_only,
        };
        self.mounts.lock().insert(mount_id, mnt);
        Ok(desc)
    }

    fn unmount(&self, mount_id: &str) -> FsResult<()> {
        self.mounts
            .lock()
            .remove(mount_id)
            .map(|_| ())
            .ok_or(FsError::NotFound)
    }

    fn invalidate_branch(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        let guard = self.mounts.lock();
        for m in guard.values() {
            m.hook.on_branch_rollback(branch_id, new_epoch);
        }
    }
}
