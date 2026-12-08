use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::types::{BranchEpoch, BranchId, WorkspaceId};

/// Native or loopback mount adapter flavors across platforms (`SEC-015`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MountKind {
    LinuxFuse,
    WinFsp,
    MacFuse,
    NfsV3Loopback,
}

/// Honest platform mount capability report (`INV-025`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesktopMountCapabilities {
    pub kind: MountKind,
    pub supported: bool,
    pub reason: Option<String>,
}

/// Descriptor for an active or requested filesystem mount (`MountAdapter`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountDescriptor {
    pub mount_id: String,
    pub kind: MountKind,
    pub workspace_id: WorkspaceId,
    pub branch_id: BranchId,
    pub epoch: BranchEpoch,
    pub target: PathBuf,
    pub read_only: bool,
}
