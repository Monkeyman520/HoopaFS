pub mod capability;
pub mod namespace;
pub mod quota;
pub mod throttle;

pub use capability::{CapabilityRegistry, CapabilitySet, RequiredCap};
pub use namespace::Namespace;
pub use quota::{DualTrackQuota, OpPermitGuard, QuotaConfig, WorkspaceQuotaUsage};
pub use throttle::{HandleThrottleLease, IoThrottle, ThrottleBuckets};

use crate::types::{BranchId, SessionId, VolumeId, WorkspaceId};

#[derive(Debug, Clone)]
pub struct Workspace {
    pub id: WorkspaceId,
    pub volume_id: VolumeId,
    pub branch_id: BranchId,
    pub namespace: Namespace,
    pub capabilities: CapabilitySet,
    pub quota: QuotaConfig,
    pub ephemeral: bool,
}

#[derive(Debug, Clone)]
pub struct Session {
    pub id: SessionId,
    pub workspace_id: WorkspaceId,
    pub caller_identity: String,
}
