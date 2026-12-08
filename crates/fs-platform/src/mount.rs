use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, BranchEpoch, BranchId, DesktopMountCapabilities,
    FilesystemProvider, FsError, FsResult, HoopaCore, MountDescriptor, MountKind, NoopAuditSink,
    Session, SharedAuditSink, Workspace, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::fuse::{FuseCoherenceMode, FuseMountConfig, FusePassthroughConfig, FuserMount};
use crate::macfuse::MacFuseAdapter;
use crate::nfs::NfsV3LoopbackAdapter;
use crate::winfsp::WinFspAdapter;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountRequest {
    pub mount_id: Option<String>,
    pub target: PathBuf,
    pub coherence: FuseCoherenceMode,
    pub allow_other: bool,
    pub read_only: bool,
    pub passthrough: Option<FusePassthroughConfig>,
    pub nfs_port: u16,
    pub volume_label: String,
}

impl MountRequest {
    pub fn new(target: impl Into<PathBuf>) -> Self {
        Self {
            mount_id: None,
            target: target.into(),
            coherence: FuseCoherenceMode::StrictCoherence,
            allow_other: false,
            read_only: false,
            passthrough: None,
            nfs_port: 0,
            volume_label: "HoopaFS".to_string(),
        }
    }
}

/// Unified desktop filesystem mount seam (`SEC-015`, `INV-025`, `INV-029`).
pub trait MountAdapter: Send + Sync {
    fn kind(&self) -> MountKind;
    fn probe(&self) -> DesktopMountCapabilities;
    fn mount(
        &self,
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        req: &MountRequest,
    ) -> FsResult<MountDescriptor>;
    fn unmount(&self, mount_id: &str) -> FsResult<()>;
    fn invalidate_branch(&self, branch_id: BranchId, new_epoch: BranchEpoch);
}

pub struct LinuxFuseAdapter {
    mounts: Mutex<HashMap<String, FuserMount>>,
    next_id: AtomicU64,
}

impl Default for LinuxFuseAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl LinuxFuseAdapter {
    pub fn new() -> Self {
        Self {
            mounts: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }
}

impl MountAdapter for LinuxFuseAdapter {
    fn kind(&self) -> MountKind {
        MountKind::LinuxFuse
    }

    fn probe(&self) -> DesktopMountCapabilities {
        #[cfg(target_os = "linux")]
        {
            let has_fuse = std::path::Path::new("/dev/fuse").exists();
            DesktopMountCapabilities {
                kind: MountKind::LinuxFuse,
                supported: has_fuse,
                reason: if has_fuse {
                    Some("/dev/fuse present".to_string())
                } else {
                    Some("/dev/fuse device unavailable on host (ENOTSUP)".to_string())
                },
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            DesktopMountCapabilities {
                kind: MountKind::LinuxFuse,
                supported: false,
                reason: Some(format!(
                    "Linux FUSE is only supported on Linux, not {} (ENOTSUP)",
                    std::env::consts::OS
                )),
            }
        }
    }

    fn mount(
        &self,
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        req: &MountRequest,
    ) -> FsResult<MountDescriptor> {
        let mut cfg = FuseMountConfig::new(&req.target);
        cfg.coherence = req.coherence;
        cfg.allow_other = req.allow_other;
        cfg.passthrough = req.passthrough;
        let mount_id = req
            .mount_id
            .clone()
            .unwrap_or_else(|| format!("fuse-{}", self.next_id.fetch_add(1, Ordering::Relaxed)));
        let epoch = core
            .meta()
            .get_branch(workspace.branch_id)?
            .map(|b| b.epoch)
            .unwrap_or(BranchEpoch(1));
        let mnt = FuserMount::mount(core, provider, workspace.clone(), session, cfg)?;
        let desc = MountDescriptor {
            mount_id: mount_id.clone(),
            kind: MountKind::LinuxFuse,
            workspace_id: workspace.id,
            branch_id: workspace.branch_id,
            epoch,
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

    fn invalidate_branch(&self, _branch_id: BranchId, _new_epoch: BranchEpoch) {}
}

/// Unified manager aggregating probes, mount lifecycle, epoch invalidation, and `AuditSink` events.
pub struct DesktopMountManager {
    adapters: HashMap<MountKind, Arc<dyn MountAdapter>>,
    nfs: Arc<NfsV3LoopbackAdapter>,
    audit: SharedAuditSink,
    active: Mutex<HashMap<String, MountDescriptor>>,
}

pub type DesktopMountAdapter = DesktopMountManager;

impl Default for DesktopMountManager {
    fn default() -> Self {
        Self::new()
    }
}

impl DesktopMountManager {
    pub fn new() -> Self {
        Self::with_audit_sink(Arc::new(NoopAuditSink))
    }

    pub fn with_audit_sink(audit: SharedAuditSink) -> Self {
        let nfs = Arc::new(NfsV3LoopbackAdapter::new());
        let mut adapters: HashMap<MountKind, Arc<dyn MountAdapter>> = HashMap::new();
        adapters.insert(MountKind::LinuxFuse, Arc::new(LinuxFuseAdapter::new()));
        adapters.insert(MountKind::WinFsp, Arc::new(WinFspAdapter::new()));
        adapters.insert(MountKind::MacFuse, Arc::new(MacFuseAdapter::new()));
        adapters.insert(MountKind::NfsV3Loopback, Arc::clone(&nfs) as Arc<dyn MountAdapter>);
        Self {
            adapters,
            nfs,
            audit,
            active: Mutex::new(HashMap::new()),
        }
    }

    pub fn probe_all(&self) -> Vec<DesktopMountCapabilities> {
        [
            MountKind::LinuxFuse,
            MountKind::WinFsp,
            MountKind::MacFuse,
            MountKind::NfsV3Loopback,
        ]
        .into_iter()
        .map(|k| self.probe(k))
        .collect()
    }

    pub fn probe(&self, kind: MountKind) -> DesktopMountCapabilities {
        self.adapters
            .get(&kind)
            .map(|a| a.probe())
            .unwrap_or(DesktopMountCapabilities {
                kind,
                supported: false,
                reason: Some("mount adapter not registered".into()),
            })
    }

    pub fn mount(
        &self,
        kind: MountKind,
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        req: MountRequest,
    ) -> FsResult<MountDescriptor> {
        let Some(adapter) = self.adapters.get(&kind) else {
            return Err(FsError::CapabilityUnsupported(format!(
                "mount adapter {:?} is not registered",
                kind
            )));
        };

        let actor = session.caller_identity.clone();
        let ws_id = workspace.id;
        let vol_id = workspace.volume_id;
        let branch_id = workspace.branch_id;
        let sess_id = session.id;

        match adapter.mount(core, provider, workspace, session, &req) {
            Ok(desc) => {
                self.active
                    .lock()
                    .insert(desc.mount_id.clone(), desc.clone());
                let mut ev = AuditEvent::new(
                    AuditAction::MountStart,
                    AuditOutcome::Success,
                    actor,
                    format!(
                        "mounted {:?} id={} at {:?}",
                        desc.kind, desc.mount_id, desc.target
                    ),
                    now_unix_ns(),
                );
                ev.workspace_id = Some(ws_id);
                ev.volume_id = Some(vol_id);
                ev.branch_id = Some(branch_id);
                ev.session_id = Some(sess_id);
                let _ = self.audit.record(ev);
                Ok(desc)
            }
            Err(e) => {
                let outcome = match &e {
                    FsError::CapabilityUnsupported(_) | FsError::PermissionDenied(_) => {
                        AuditOutcome::Denied
                    }
                    _ => AuditOutcome::Failed,
                };
                let mut ev = AuditEvent::new(
                    AuditAction::MountStart,
                    outcome,
                    actor,
                    format!("mount {:?} failed: {}", kind, e),
                    now_unix_ns(),
                );
                ev.workspace_id = Some(ws_id);
                ev.volume_id = Some(vol_id);
                ev.branch_id = Some(branch_id);
                ev.session_id = Some(sess_id);
                let _ = self.audit.record(ev);
                Err(e)
            }
        }
    }

    pub fn unmount(&self, mount_id: &str) -> FsResult<()> {
        let desc = self
            .active
            .lock()
            .get(mount_id)
            .cloned()
            .ok_or(FsError::NotFound)?;
        let Some(adapter) = self.adapters.get(&desc.kind) else {
            return Err(FsError::NotFound);
        };
        match adapter.unmount(mount_id) {
            Ok(()) => {
                self.active.lock().remove(mount_id);
                let mut ev = AuditEvent::new(
                    AuditAction::MountStop,
                    AuditOutcome::Success,
                    "mount-manager",
                    format!("unmounted {:?} id={}", desc.kind, mount_id),
                    now_unix_ns(),
                );
                ev.workspace_id = Some(desc.workspace_id);
                ev.branch_id = Some(desc.branch_id);
                let _ = self.audit.record(ev);
                Ok(())
            }
            Err(e) => {
                let mut ev = AuditEvent::new(
                    AuditAction::MountStop,
                    AuditOutcome::Failed,
                    "mount-manager",
                    format!("unmount {:?} id={} failed: {}", desc.kind, mount_id, e),
                    now_unix_ns(),
                );
                ev.workspace_id = Some(desc.workspace_id);
                ev.branch_id = Some(desc.branch_id);
                let _ = self.audit.record(ev);
                Err(e)
            }
        }
    }

    pub fn invalidate_branch(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        {
            let mut active = self.active.lock();
            for desc in active.values_mut() {
                if desc.branch_id == branch_id {
                    desc.epoch = new_epoch;
                }
            }
        }
        for adapter in self.adapters.values() {
            adapter.invalidate_branch(branch_id, new_epoch);
        }
    }

    pub fn active_mounts(&self) -> Vec<MountDescriptor> {
        self.active.lock().values().cloned().collect()
    }

    pub fn nfs_endpoint(&self, mount_id: &str) -> Option<SocketAddr> {
        self.nfs.endpoint(mount_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fs_core::{
        AuditSink, CapabilitySet, CoreConfig, DurabilityMode, FilesystemProfile, HoopaCore, PoolId,
        PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId, VolumeId,
        WorkspaceId,
    };
    use fs_storage::{MemoryBlobStore, MemoryMetadataStore};

    #[derive(Default)]
    struct VecAuditSink {
        events: Mutex<Vec<AuditEvent>>,
    }

    impl AuditSink for VecAuditSink {
        fn record(&self, mut event: AuditEvent) -> FsResult<u64> {
            let mut guard = self.events.lock();
            event.seq = (guard.len() + 1) as u64;
            guard.push(event);
            Ok(guard.len() as u64)
        }

        fn recent(&self, limit: usize) -> FsResult<Vec<AuditEvent>> {
            let guard = self.events.lock();
            Ok(guard.iter().rev().take(limit).cloned().collect())
        }
    }

    #[test]
    fn desktop_mount_manager_probes_mounts_audits_and_unmounts() {
        let audit = Arc::new(VecAuditSink::default());
        let mgr = DesktopMountManager::with_audit_sink(audit.clone());
        let caps = mgr.probe_all();
        assert_eq!(caps.len(), 4);
        assert!(
            caps.iter()
                .any(|c| c.kind == MountKind::NfsV3Loopback && c.supported)
        );

        let meta = Arc::new(MemoryMetadataStore::new(PoolId(9)));
        let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
        let cfg = CoreConfig {
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Volatile,
            ..Default::default()
        };
        let core = Arc::new(HoopaCore::new(meta, blob, cfg).unwrap());
        let (branch_id, _) = core.init_volume(VolumeId(9), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(9),
            VolumeId(9),
            branch_id,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(9), WorkspaceId(9), "mgr-test");
        let provider: Arc<dyn FilesystemProvider> = core.fs().clone();

        let desc = mgr
            .mount(
                MountKind::NfsV3Loopback,
                Arc::clone(&core),
                Arc::clone(&provider),
                ws.clone(),
                sess.clone(),
                MountRequest::new(""),
            )
            .unwrap();
        assert_eq!(desc.kind, MountKind::NfsV3Loopback);
        assert!(mgr.nfs_endpoint(&desc.mount_id).is_some());
        assert_eq!(mgr.active_mounts().len(), 1);

        mgr.invalidate_branch(branch_id, BranchEpoch(42));
        assert_eq!(mgr.active_mounts()[0].epoch, BranchEpoch(42));

        mgr.unmount(&desc.mount_id).unwrap();
        assert!(mgr.active_mounts().is_empty());

        #[cfg(not(target_os = "macos"))]
        {
            let err = mgr
                .mount(
                    MountKind::MacFuse,
                    core,
                    provider,
                    ws,
                    sess,
                    MountRequest::new("/Volumes/Hoopa"),
                )
                .unwrap_err();
            assert!(matches!(err, FsError::CapabilityUnsupported(_)));
        }

        let events = audit.events.lock();
        assert!(
            events
                .iter()
                .any(|e| e.action == AuditAction::MountStart && e.outcome == AuditOutcome::Success)
        );
        assert!(
            events
                .iter()
                .any(|e| e.action == AuditAction::MountStop && e.outcome == AuditOutcome::Success)
        );
    }
}
