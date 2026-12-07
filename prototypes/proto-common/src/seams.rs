use bytes::Bytes;
use std::ops::Range;

use crate::types::{
    BlobId, BranchEpoch, BranchId, Dentry, DurabilityMode, FsResult, Handle, InodeId, InodeMeta,
    LocationGen, MutationPlan, OperationId, PhysicalLocation, ReaddirCookie, ReaddirPage,
    ReserveClass, SnapshotId, TxOutcome, TxgId,
};

/// Core trait seam for Prototype A (4-way metadata engine comparison).
/// Must never expose `redb` or `rusqlite` types across the boundary.
pub trait MetadataEngine: Send + Sync {
    fn engine_name(&self) -> &'static str;
    fn durability_mode(&self) -> DurabilityMode;
    fn root_inode_id(&self) -> InodeId {
        InodeId(1)
    }

    fn current_revision(&self, branch: BranchId) -> FsResult<u64>;
    fn current_epoch(&self, branch: BranchId) -> FsResult<BranchEpoch>;

    fn get_inode(&self, branch: BranchId, id: InodeId) -> FsResult<Option<InodeMeta>>;
    fn lookup_dentry(&self, branch: BranchId, parent: InodeId, name: &str) -> FsResult<Option<InodeId>>;
    fn readdir(
        &self,
        branch: BranchId,
        dir: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage>;

    fn is_dir_empty(&self, branch: BranchId, dir: InodeId) -> FsResult<bool>;
    fn is_ancestor(&self, branch: BranchId, ancestor: InodeId, descendant: InodeId) -> FsResult<bool>;

    fn apply_plan(&self, plan: &MutationPlan) -> TxOutcome;

    fn create_snapshot(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<u64>;
    fn create_branch_from_snapshot(&self, snapshot: SnapshotId, new_branch: BranchId) -> FsResult<()>;
    fn rollback_branch(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<BranchEpoch>;

    /// Lookup inode/dentry in a fixed immutable snapshot.
    fn get_snapshot_inode(&self, snapshot: SnapshotId, id: InodeId) -> FsResult<Option<InodeMeta>>;
    fn lookup_snapshot_dentry(
        &self,
        snapshot: SnapshotId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>>;
    fn readdir_snapshot(
        &self,
        snapshot: SnapshotId,
        dir: InodeId,
    ) -> FsResult<Vec<Dentry>>;

    fn sync_durable(&self) -> FsResult<()>;

    /// Approximate write amplification / physical bytes written if tracked by the engine.
    fn bytes_written(&self) -> u64 {
        0
    }
    /// Approximate heap bytes per live inode if tracked.
    fn approx_memory_bytes(&self) -> usize {
        0
    }
}

/// Core seam for physical block/file IO wrapped by fault injection.
pub trait BlockDevice: Send + Sync {
    fn write_at(&self, file_id: u64, offset: u64, data: &[u8], reserve: ReserveClass) -> FsResult<()>;
    fn read_at(&self, file_id: u64, offset: u64, len: usize) -> FsResult<Vec<u8>>;
    fn sync_file(&self, file_id: u64) -> FsResult<()>;
    fn sync_all(&self) -> FsResult<()>;
    fn truncate(&self, file_id: u64, len: u64) -> FsResult<()>;
}

/// Core seam for physical space allocation, object location indexing, and reader pins.
pub trait PhysicalAllocator: Send + Sync {
    fn stage_blob(&self, blob_id: BlobId, data: &[u8], reserve: ReserveClass) -> FsResult<PhysicalLocation>;
    fn publish_blob(&self, blob_id: BlobId) -> FsResult<()>;
    fn retire_blob(&self, blob_id: BlobId) -> FsResult<()>;
    fn lookup_location(&self, blob_id: BlobId) -> FsResult<Option<PhysicalLocation>>;
    fn acquire_reader_pin(&self, segment_id: u64, location_gen: LocationGen) -> FsResult<u64>;
    fn release_reader_pin(&self, pin_id: u64);
}

/// Core seam for immutable blob read/write.
pub trait BlobStore: Send + Sync {
    fn put_blob(&self, blob_id: BlobId, data: &[u8], durability: DurabilityMode) -> FsResult<PhysicalLocation>;
    fn get_blob(&self, blob_id: BlobId) -> FsResult<Vec<u8>>;
    fn delete_blob(&self, blob_id: BlobId) -> FsResult<()>;
}

/// Core seam for TXG coordination and parallel prepare.
pub trait TxgCoordinator: Send + Sync {
    fn submit_plan(&self, plan: MutationPlan) -> TxOutcome;
    fn fsync_branch(&self, branch: BranchId) -> FsResult<TxgId>;
    fn durable_revision(&self, branch: BranchId) -> FsResult<u64>;
}

/// Core seam for handle-based fast data path and vectored IO.
pub trait HandleFastPath: Send + Sync {
    fn read_at(&self, handle: &Handle, offset: u64, len: usize) -> FsResult<Bytes>;
    fn write_at(&self, handle: &Handle, offset: u64, data: &[u8]) -> FsResult<usize>;
    fn readv(&self, handle: &Handle, offset: u64, lens: &[usize]) -> FsResult<Vec<Bytes>>;
    fn writev(&self, handle: &Handle, offset: u64, slices: &[&[u8]]) -> FsResult<usize>;
}

/// Core seam for read-only Portable Image random block access with Merkle verification.
pub trait PortableImageReader: Send + Sync {
    fn read_verified_range(&self, segment_offset: u64, range: Range<u64>) -> FsResult<Vec<u8>>;
    fn verify_root(&self) -> FsResult<[u8; 32]>;
}

/// Core seam for simulated remote transaction backend.
pub trait RemoteSimBackend: Send + Sync {
    fn execute_remote_plan(&self, plan: &MutationPlan, lease_token: u64) -> TxOutcome;
    fn query_operation_status(&self, op_id: OperationId) -> FsResult<Option<TxOutcome>>;
}
