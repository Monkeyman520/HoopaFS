pub mod cache;
pub mod error;
pub mod format;
pub mod io;
pub mod isolation;
pub mod layout;
pub mod maintenance;
pub mod platform;
pub mod pool;
pub mod profile;
pub mod provider;
pub mod security;
pub mod state;
pub mod traits;
pub mod transaction;
pub mod types;
pub mod version;

pub use cache::{DirtyBufferManager, DirtyFileState, L1ImmutableBlobCache};
pub use error::{FsError, FsResult};
pub use format::{
    FormatHeader, CURRENT_FORMAT_VERSION, FORMAT_HEADER_LEN, MAGIC_CKPT, MAGIC_DIR, MAGIC_DUAL,
    MAGIC_PACK, MAGIC_REDB, MAGIC_WAL,
    MAGIC_BACKUP, MAGIC_PFS, MAGIC_PFS_FOOTER, PFS_BLOCK_SIZE,
};
pub use io::{
    HandleFastPath, HandleRegistry, IoCompletion, IoCompletionResult, IoOp, IoSubmissionRing,
    OpenHandle, RegisteredBuffer, RegisteredBufferConfig, RegisteredBufferPool,
    RegisteredBufferPoolStats,
};
pub use isolation::{
    CapabilityRegistry, CapabilitySet, DualTrackQuota, Namespace, OpPermitGuard, QuotaConfig,
    RequiredCap, Session, Workspace, WorkspaceQuotaUsage,
    IoThrottle, ThrottleBuckets,
};
pub use layout::{FileLayoutEngine, LayoutConfig, OverlayCopyUpMode};
pub use maintenance::{
    CompactionReport, GcReport, HybridGc, MaintenanceBudget, PackCompactor, ReaderPinGuard,
    ReaderPinRegistry, ScrubEngine, ScrubReport,
};
pub use platform::{DesktopMountCapabilities, MountDescriptor, MountKind};
pub use pool::{CoreConfig, HoopaCore, now_unix_ns};
pub use profile::{
    BackendCapabilities, FilesystemProfile, PortabilityProfile, ProviderCapabilities,
    Stage7ClusterRequirements,
};
pub use provider::{
    AdvisoryLockManager,
    BatchOp, FilesystemProvider, FrozenLower, LowerNodeMeta, LowerOrigin, ManagedProvider,
    OverlayProvider, PassthroughBackingInfo, SetAttr, SnapshotLower, batch_write,
    execute_apply_batch,
};
pub use security::{
    AuditAction, AuditEvent, AuditOutcome, AuditSink, CipherSuite, CompressionPolicy, DedupPolicy,
    EncryptionPolicy, EncryptionScope, KdfParams, KeyProvider, KeySlotId, KeySlotKind,
    KeySlotMeta, KmsProvider, NoopAuditSink, SharedAuditSink, SharedKeyProvider,
    SharedKmsProvider, TieringPolicy,
};
pub use state::{BranchStateSnapshot, ThreeStateTracker};
pub use traits::{
    BlobStore, BranchMeta, ChangeFeedEntry, ChangeFeedNotice, ChangeSummary, CommitNode,
    CommitOutcome, CommitTreeExport, DurabilityDevice, ExportedDentryRecord, InvalidationHook,
    MetaOp, MetadataMemoryStats, MetadataStore, MutationPlan, ObjectRecord, ReadCheck,
    RetentionRoots, SegmentInfo, SharedBlobStore, SharedMetadataStore, SnapshotMeta, SyncAnchor,
};
pub use transaction::{TxgConfig, TxgCoordinator, TxgRecord, TxgState};
pub use version::{
    ChangeFeedHub, DEFAULT_FEED_BUFFER_CAPACITY, EphemeralCheckpointRecord, VersionEngine,
};
pub use types::{
    AdvisoryLockKind, ChangeFeedFilter, ContainmentLevel, ContainmentPolicy, FallocateMode,
    MAX_NLINK, MergeConflictKind, MergeSessionId, PosixLockRange, SeekWhence, StagedMergeConflict,
    StagedMergeSession, StagedMergeStatus, ThrottleConfig, ThrottleMode, XattrLimits,
    XattrSetFlags,
    AtimePolicy, BlobId, BlobState, BranchEpoch, BranchId, CheckpointId, CommitId,
    CompressionAlgorithm, ContentRevision, DEFAULT_CHUNK_SIZE, Dentry, DurabilityMode, ExtentEntry,
    FileStat, FusePassthroughMode, Generation, HandleId, INLINE_THRESHOLD_DEFAULT,
    INLINE_THRESHOLD_MAX, InodeId, InodeMeta, LocationGeneration, LogicalLineageId,
    LowerExtentRef, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE, NodeKind, OVERLAY_LOWER_INO_BASE, OpenFlags,
    OperationId, PACK_SEGMENT_SIZE_DEFAULT, PACK_SEGMENT_SIZE_MAX, PACK_SEGMENT_SIZE_MIN,
    PhysicalLocation, PoolCapacityStats, PoolId, PoolReservesConfig, ROOT_INODE_ID, ReaddirCookie,
    ReaddirPage, ReserveClass, SecurityDomainId, SessionId, SnapshotId, StorageTier, TxgId,
    VolumeId, WorkspaceId,
    AutoSyncPolicy, AutoSyncTrigger, ConflictPolicy, FencingToken, LeaseGrant, LeaseGuard,
    LeaseId, LeaseRecord, MutationBounds, NodeId, ReadConsistency, ShardAssignment, ShardEpoch,
    ShardId, ShardMapSnapshot,
};
