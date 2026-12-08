//! HoopaFS Stage 5B diff, three-way merge, and cross-device sync (`fs-sync`).

pub mod bidirectional;
pub mod checkpoint;
pub mod delta;
pub mod diff;
pub mod engine;
pub mod merge;
pub mod transport;
pub mod scheduler;

pub use bidirectional::{
    BidirectionalSyncEngine, BidirectionalSyncOptions, BidirectionalSyncOutcome, DivergenceState,
    LeaseGuardValidator,
};
pub use checkpoint::{
    FileSyncCheckpointStore, InMemorySyncCheckpointStore, SyncCheckpoint, SyncCheckpointStore,
    SyncPhase,
};
pub use delta::{
    DeltaOp, FASTCDC_AVG_SIZE_DEFAULT, FASTCDC_MAX_SIZE_DEFAULT, FASTCDC_MIN_SIZE_DEFAULT,
    FastCdcChunk, FastCdcChunker, FastCdcConfig, FastCdcDelta, FastCdcDeltaOp,
    RSYNC_DEFAULT_BLOCK_SIZE, RSYNC_DEFAULT_MAX_FRAME_BYTES, RSYNC_MAX_BLOCK_SIZE,
    RSYNC_MIN_BLOCK_SIZE, RsyncBlockSignature, RsyncDeltaConfig, RsyncRollingDelta,
    RsyncWeakChecksum, apply_delta_ops, apply_fastcdc_delta, compute_fastcdc_delta,
    compute_fastcdc_delta_from_chunks, delta_ops_copied_bytes, delta_ops_literal_bytes,
};
pub use diff::{DiffEntry, DiffEntryKind, DiffReport, compute_branch_diff, compute_commit_diff};
pub use engine::{DeltaMode, SyncEngine, SyncMode, SyncOptions, SyncReceipt};
pub use merge::{
    BinaryConflictDriver, ConflictResolution, MergeDriver, MergeDriverOutcome,
    MergeDriverRegistry, MergeEngine, OursMergeDriver, TheirsMergeDriver,
    ThreeWayTextMergeDriver, find_lca,
};
pub use scheduler::{AutoSyncScheduler, AutoSyncStats};
pub use transport::{
    ApplyFastCdcDeltaRequest, ApplyRsyncDeltaRequest, ExistingBlobEntry,
    FaultInjectingSyncTransport, LocalPoolSyncTransport, PublishSyncRequest, StageBlobRequest,
    StageCommitRequest, SyncNegotiationRequest, SyncNegotiationResponse, SyncPublishResponse,
    SyncStagePayload, SyncTransport,
};
