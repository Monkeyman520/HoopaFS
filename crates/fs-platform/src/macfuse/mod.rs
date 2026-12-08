#[cfg(target_os = "macos")]
pub mod macos;
#[cfg(not(target_os = "macos"))]
pub mod stub;

use fs_core::{FsError, FsResult};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::fuse::{FuseCoherenceMode, FusePassthroughConfig};

#[cfg(target_os = "macos")]
pub use macos::{MacFuseAdapter, MacFuseMount, probe_macfuse};
#[cfg(not(target_os = "macos"))]
pub use stub::{MacFuseAdapter, MacFuseMount, probe_macfuse};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MacFuseMountConfig {
    pub mountpoint: PathBuf,
    pub coherence: FuseCoherenceMode,
    pub allow_other: bool,
    pub volname: String,
    pub defer_permissions: bool,
    pub passthrough: Option<FusePassthroughConfig>,
}

impl MacFuseMountConfig {
    pub fn new(mountpoint: impl Into<PathBuf>) -> Self {
        Self {
            mountpoint: mountpoint.into(),
            coherence: FuseCoherenceMode::StrictCoherence,
            allow_other: false,
            volname: "HoopaFS".to_string(),
            defer_permissions: false,
            passthrough: None,
        }
    }
}

/// Builds deterministic macFUSE mount options aligned with `FuseCoherenceMode` (`ADR-0011`, `INV-013`).
pub fn build_macfuse_mount_args(cfg: &MacFuseMountConfig) -> FsResult<Vec<String>> {
    if let Some(ref pt) = cfg.passthrough {
        if pt.effective_mode() != fs_core::FusePassthroughMode::Disabled {
            return Err(FsError::CapabilityUnsupported(
                "Linux FUSE_PASSTHROUGH is not supported on macFUSE (INV-025)".into(),
            ));
        }
    }
    let ttl_secs = cfg.coherence.ttl().as_secs_f64();
    let mut opts = vec![
        "fsname=hoopafs".to_string(),
        format!("volname={}", cfg.volname),
        "noatime".to_string(),
        format!("attr_timeout={:.3}", ttl_secs),
        format!("entry_timeout={:.3}", ttl_secs),
    ];
    if cfg.coherence.direct_io() {
        opts.push("direct_io".to_string());
    }
    if cfg.allow_other {
        opts.push("allow_other".to_string());
    }
    if cfg.defer_permissions {
        opts.push("defer_permissions".to_string());
    } else {
        opts.push("default_permissions".to_string());
    }
    Ok(vec![
        "-o".to_string(),
        opts.join(","),
        cfg.mountpoint.to_string_lossy().into_owned(),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use fs_core::{
        CapabilitySet, CoreConfig, DurabilityMode, FilesystemProfile, FsError, HoopaCore, MountKind,
        PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId,
        VolumeId, WorkspaceId,
    };
    use fs_storage::{MemoryBlobStore, MemoryMetadataStore};
    use std::sync::Arc;

    #[test]
    fn macfuse_mount_args_and_coherence_mapping() {
        let mut cfg = MacFuseMountConfig::new("/Volumes/Hoopa");
        cfg.volname = "HoopaWork".to_string();
        let strict = build_macfuse_mount_args(&cfg).unwrap();
        assert_eq!(strict[0], "-o");
        assert!(strict[1].contains("direct_io"));
        assert!(strict[1].contains("attr_timeout=0.000"));
        assert!(strict[1].contains("entry_timeout=0.000"));
        assert!(strict[1].contains("volname=HoopaWork"));
        assert_eq!(strict[2], "/Volumes/Hoopa");

        cfg.coherence = FuseCoherenceMode::Balanced;
        let balanced = build_macfuse_mount_args(&cfg).unwrap();
        assert!(!balanced[1].contains("direct_io"));
        assert!(balanced[1].contains("attr_timeout=0.250"));

        cfg.passthrough = Some(FusePassthroughConfig {
            enabled: true,
            backing_fd_limit: 8,
            ..Default::default()
        });
        assert!(matches!(
            build_macfuse_mount_args(&cfg).unwrap_err(),
            FsError::CapabilityUnsupported(_)
        ));
    }

    #[test]
    fn macfuse_probe_and_non_macos_fail_closed() {
        let caps = probe_macfuse();
        assert_eq!(caps.kind, MountKind::MacFuse);
        #[cfg(not(target_os = "macos"))]
        {
            assert!(!caps.supported);
            let meta = Arc::new(MemoryMetadataStore::new(PoolId(1)));
            let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
            let cfg = CoreConfig {
                profile: FilesystemProfile::EphemeralAgent,
                durability: DurabilityMode::Volatile,
                ..Default::default()
            };
            let core = Arc::new(HoopaCore::new(meta, blob, cfg).unwrap());
            let (branch_id, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
            let ws = core.open_workspace(
                WorkspaceId(1),
                VolumeId(1),
                branch_id,
                ROOT_INODE_ID,
                PortabilityProfile::Native,
                CapabilitySet::read_write(),
                QuotaConfig::default(),
                false,
            );
            let sess = core.new_session(SessionId(1), WorkspaceId(1), "macfuse-test");
            let provider: Arc<dyn fs_core::FilesystemProvider> = core.fs().clone();
            let err = MacFuseMount::mount(
                core,
                provider,
                ws,
                sess,
                MacFuseMountConfig::new("/Volumes/Hoopa"),
            )
            .err()
            .unwrap();
            assert!(matches!(err, FsError::CapabilityUnsupported(_)));
        }
    }
}
