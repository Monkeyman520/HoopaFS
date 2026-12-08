use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::error::FsResult;
use crate::profile::BackendCapabilities;
use crate::types::{
    BlobId, BlobState, BranchEpoch, BranchId, CommitId, ContentRevision, DurabilityMode, Generation,
    InodeId, InodeMeta, LocationGeneration, LogicalLineageId, MergeSessionId, OperationId,
    PhysicalLocation, PoolCapacityStats, PoolId, ReaddirCookie, ReaddirPage, ReserveClass,
    SecurityDomainId, SnapshotId, StagedMergeSession, StorageTier, VolumeId,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchMeta {
    pub id: BranchId,
    pub volume_id: VolumeId,
    pub name: String,
    pub head_commit: CommitId,
    pub base_commit: Option<CommitId>,
    pub epoch: BranchEpoch,
    pub active_rev: u64,
    pub durable_rev: u64,
    pub created_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitNode {
    pub id: CommitId,
    pub volume_id: VolumeId,
    pub branch_id: BranchId,
    pub parents: Vec<CommitId>,
    pub lineage_id: LogicalLineageId,
    pub active_rev: u64,
    pub message: Option<String>,
    pub created_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub id: SnapshotId,
    pub volume_id: VolumeId,
    pub origin_branch: BranchId,
    pub commit_id: CommitId,
    pub name: String,
    pub durable: bool,
    pub created_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectRecord {
    pub blob_id: BlobId,
    pub state: BlobState,
    pub location: PhysicalLocation,
    pub size: u64,
    pub exclusive_workspace_id: Option<u64>,
    pub created_rev: u64,
    #[serde(default)]
    pub storage_tier: StorageTier,
    #[serde(default)]
    pub content_hash: Option<[u8; 32]>,
    #[serde(default)]
    pub security_domain: Option<SecurityDomainId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncAnchor {
    pub anchor_id: u64,
    pub volume_id: VolumeId,
    pub commit_id: CommitId,
    pub label: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeSummary {
    pub touched_inodes: Vec<InodeId>,
    pub created: u64,
    pub modified: u64,
    pub removed: u64,
    #[serde(default)]
    pub touched_paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeFeedEntry {
    pub seq: u64,
    pub branch_id: BranchId,
    pub epoch: BranchEpoch,
    pub commit_id: CommitId,
    pub summary: ChangeSummary,
    pub created_ns: u64,
}

/// Push notification delivered by `ChangeFeedHub` (`EVT-001` P1, `INV-027`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "notice_type", rename_all = "snake_case")]
pub enum ChangeFeedNotice {
    Entry(ChangeFeedEntry),
    ResyncRequired {
        branch_id: BranchId,
        reason: String,
        last_seq: u64,
        new_epoch: Option<BranchEpoch>,
    },
}

/// Exported dentry tuple for snapshot/commit tree transfer (`fs-sync`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportedDentryRecord {
    pub parent: InodeId,
    pub name: String,
    pub target: InodeId,
}

/// Portable commit tree snapshot exchanged during Diff/Merge/Sync (`fs-sync`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitTreeExport {
    pub node: CommitNode,
    pub inodes: Vec<InodeMeta>,
    pub dentries: Vec<ExportedDentryRecord>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataMemoryStats {
    pub estimated_bytes: u64,
    pub inode_count: u64,
    pub branch_count: u64,
    pub wal_pending_bytes: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionRoots {
    pub live_blobs: BTreeSet<BlobId>,
    pub active_inodes: BTreeSet<InodeId>,
    pub snapshot_commits: BTreeSet<CommitId>,
    pub sync_anchor_commits: BTreeSet<CommitId>,
}

/// Fine-grained optimistic read predicates (ADR-0008, INV-002, INV-004).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadCheck {
    BranchEpochMatches(BranchId, BranchEpoch),
    InodeExists(InodeId, Option<Generation>),
    InodeContentRev(InodeId, ContentRevision),
    DentryExists(InodeId, String, InodeId),
    DentryAbsent(InodeId, String),
    DirEmpty(InodeId),
    RenameNoCycle { src_inode: InodeId, dst_parent: InodeId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaOp {
    PutInode(InodeMeta),
    DeleteInode(InodeId),
    PutDentry {
        parent: InodeId,
        name: String,
        target: InodeId,
    },
    DeleteDentry {
        parent: InodeId,
        name: String,
    },
    RegisterObject(ObjectRecord),
    MarkBlobRetired(BlobId),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationPlan {
    pub op_id: OperationId,
    pub payload_digest: [u8; 32],
    pub branch_id: BranchId,
    pub expected_epoch: BranchEpoch,
    pub durability: DurabilityMode,
    pub checks: Vec<ReadCheck>,
    pub ops: Vec<MetaOp>,
}

impl MutationPlan {
    pub fn compute_digest(
        branch_id: BranchId,
        expected_epoch: BranchEpoch,
        checks: &[ReadCheck],
        ops: &[MetaOp],
    ) -> [u8; 32] {
        let payload = serde_json::to_vec(&(branch_id, expected_epoch, checks, ops))
            .unwrap_or_default();
        *blake3::hash(&payload).as_bytes()
    }
}

impl crate::types::MutationBounds {
    /// Validates that `plan` respects `max_ops` and `max_bytes` before submission (`ADR-0010`).
    pub fn validate_plan(&self, plan: &MutationPlan) -> FsResult<()> {
        if plan.ops.len() > self.max_ops {
            return Err(crate::error::FsError::InvalidArgument(format!(
                "mutation plan op count {} exceeds bound {}",
                plan.ops.len(),
                self.max_ops
            )));
        }
        let approx_bytes = serde_json::to_vec(plan).map(|v| v.len()).unwrap_or(0);
        if approx_bytes > self.max_bytes {
            return Err(crate::error::FsError::InvalidArgument(format!(
                "mutation plan size {} bytes exceeds bound {} bytes",
                approx_bytes, self.max_bytes
            )));
        }
        Ok(())
    }
}

/// Explicit 4-way transaction outcome (ADR-0003, INV-024).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommitOutcome {
    Committed { active_rev: u64, durable_rev: u64 },
    Aborted { reason: String },
    Conflict { reason: String },
    Unknown { op_id: OperationId },
}

/// Core metadata storage seam implemented by `fs-storage` (Memory / Route D / Route C / LiveImage).
pub trait MetadataStore: Send + Sync {
    fn capabilities(&self) -> BackendCapabilities;
    fn pool_id(&self) -> PoolId;

    fn init_volume(&self, volume_id: VolumeId, root_mode: u32, now_ns: u64) -> FsResult<(BranchId, CommitId)>;
    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome>;
    fn lookup_operation(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
    ) -> FsResult<Option<CommitOutcome>>;
    fn sync_durable(&self) -> FsResult<u64>;

    fn get_inode(&self, branch: BranchId, inode: InodeId) -> FsResult<Option<InodeMeta>>;
    fn get_inode_at_commit(&self, commit: CommitId, inode: InodeId) -> FsResult<Option<InodeMeta>>;
    fn lookup_dentry(&self, branch: BranchId, parent: InodeId, name: &str) -> FsResult<Option<InodeId>>;
    fn lookup_dentry_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>>;
    fn readdir(
        &self,
        branch: BranchId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage>;
    fn readdir_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage>;

    fn get_branch(&self, branch: BranchId) -> FsResult<Option<BranchMeta>>;
    fn list_branches(&self, volume: VolumeId) -> FsResult<Vec<BranchMeta>>;
    fn get_commit(&self, commit: CommitId) -> FsResult<Option<CommitNode>>;
    fn get_snapshot(&self, snap: SnapshotId) -> FsResult<Option<SnapshotMeta>>;
    fn list_snapshots(&self, volume: VolumeId) -> FsResult<Vec<SnapshotMeta>>;

    fn create_snapshot(
        &self,
        volume: VolumeId,
        branch: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta>;
    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()>;
    fn create_branch(
        &self,
        volume: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta>;
    fn delete_branch(&self, branch: BranchId) -> FsResult<()>;
    fn rollback_branch(
        &self,
        branch: BranchId,
        target_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta>;
    fn publish_commit(
        &self,
        branch: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode>;
    fn watch_commits(
        &self,
        branch: BranchId,
        from_seq: u64,
        limit: usize,
    ) -> FsResult<Vec<ChangeFeedEntry>>;

    fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()>;
    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()>;

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>>;
    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>>;
    fn put_object(&self, record: ObjectRecord) -> FsResult<()>;
    fn transition_object_state(
        &self,
        blob_id: BlobId,
        expected: BlobState,
        next: BlobState,
    ) -> FsResult<ObjectRecord>;
    fn update_object_location(
        &self,
        blob_id: BlobId,
        expected_gen: LocationGeneration,
        new_location: PhysicalLocation,
    ) -> FsResult<ObjectRecord>;

    fn collect_retention_roots(
        &self,
        pinned_inodes: &[InodeId],
        pinned_blobs: &[BlobId],
    ) -> FsResult<RetentionRoots>;

    fn capture_active_view(&self, branch: BranchId) -> FsResult<u64>;
    fn restore_active_view(&self, branch: BranchId, view_id: u64) -> FsResult<()>;
    fn drop_active_view(&self, view_id: u64) -> FsResult<()>;
    fn promote_active_view(
        &self,
        branch: BranchId,
        view_id: u64,
        name: String,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta>;

    fn allocate_ids(&self, count: u64) -> FsResult<u64>;
    fn memory_stats(&self) -> MetadataMemoryStats;
    fn durable_revision(&self) -> u64;
    fn active_revision(&self, branch: BranchId) -> FsResult<u64>;
    fn verify_integrity(&self) -> FsResult<Vec<String>>;
    fn list_volumes(&self) -> FsResult<Vec<VolumeId>>;
    fn list_commits(&self, volume: VolumeId) -> FsResult<Vec<CommitNode>>;
    fn list_sync_anchors(&self, volume: VolumeId) -> FsResult<Vec<SyncAnchor>>;
    fn publish_restored_commit(
        &self,
        volume: VolumeId,
        branch: BranchId,
        parents: Vec<CommitId>,
        lineage_id: LogicalLineageId,
        message: Option<String>,
        created_ns: u64,
    ) -> FsResult<CommitNode>;

    /// Publishes an atomic multi-parent merge commit on `branch` (`VER-010`, `INV-016`).
    fn publish_merge_commit(
        &self,
        _volume: VolumeId,
        _branch: BranchId,
        _parents: Vec<CommitId>,
        _message: Option<String>,
        _summary: ChangeSummary,
        _now_ns: u64,
    ) -> FsResult<CommitNode> {
        Err(crate::error::FsError::NotSupported)
    }

    fn put_merge_session(&self, _session: StagedMergeSession) -> FsResult<()> {
        Err(crate::error::FsError::NotSupported)
    }
    fn get_merge_session(&self, _session_id: MergeSessionId) -> FsResult<Option<StagedMergeSession>> {
        Err(crate::error::FsError::NotSupported)
    }
    fn list_merge_sessions(&self, _branch: Option<BranchId>) -> FsResult<Vec<StagedMergeSession>> {
        Ok(Vec::new())
    }
    fn delete_merge_session(&self, _session_id: MergeSessionId) -> FsResult<bool> {
        Ok(false)
    }

    fn export_commit_tree(&self, _commit: CommitId) -> FsResult<CommitTreeExport> {
        Err(crate::error::FsError::NotSupported)
    }
    fn import_commit_snapshot(&self, _export: CommitTreeExport) -> FsResult<()> {
        Err(crate::error::FsError::NotSupported)
    }
    fn advance_branch_head_checked(
        &self,
        _branch: BranchId,
        _expected_head: CommitId,
        _expected_epoch: BranchEpoch,
        _new_head: CommitId,
        _summary: ChangeSummary,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        Err(crate::error::FsError::NotSupported)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentInfo {
    pub segment_id: u64,
    pub total_bytes: u64,
    pub sealed: bool,
}

/// Core data blob storage seam implemented by `fs-storage`.
pub trait BlobStore: Send + Sync {
    fn capabilities(&self) -> BackendCapabilities;
    fn allocate_blob_id(&self) -> BlobId;
    fn write_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation>;
    fn sync_staged(&self) -> FsResult<()>;
    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes>;
    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes>;
    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()>;
    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()>;
    fn capacity_stats(&self) -> PoolCapacityStats;

    fn list_segments(&self) -> FsResult<Vec<SegmentInfo>> {
        Ok(Vec::new())
    }
    fn remove_segment(&self, _segment_id: u64) -> FsResult<()> {
        Ok(())
    }
    /// Queries whether an earlier remote/idempotent `OperationId` succeeded (`INV-024`).
    fn query_operation_status(&self, _op_id: OperationId) -> FsResult<Option<PhysicalLocation>> {
        Ok(None)
    }
}

/// Low-level block/file durability device seam used for fault injection testing.
pub trait DurabilityDevice: Send + Sync {
    fn write_at(&self, file_id: u64, offset: u64, data: &[u8], reserve: ReserveClass) -> FsResult<()>;
    fn append(&self, file_id: u64, data: &[u8], reserve: ReserveClass) -> FsResult<u64>;
    fn read_at(&self, file_id: u64, offset: u64, len: usize) -> FsResult<Vec<u8>>;
    fn sync_data(&self, file_id: u64) -> FsResult<()>;
    fn sync_all(&self) -> FsResult<()>;
    fn file_len(&self, file_id: u64) -> FsResult<u64>;
    fn remove_file(&self, file_id: u64) -> FsResult<()>;
}

/// Hook notified on Branch Rollback (e.g., future FUSE cache invalidation in Stage 2).
pub trait InvalidationHook: Send + Sync {
    fn on_branch_rollback(&self, branch_id: BranchId, new_epoch: BranchEpoch);
}

pub type SharedMetadataStore = Arc<dyn MetadataStore>;
pub type SharedBlobStore = Arc<dyn BlobStore>;
