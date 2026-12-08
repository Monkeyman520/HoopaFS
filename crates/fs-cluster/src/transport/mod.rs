pub mod http;
pub mod in_memory;

use bytes::Bytes;
use fs_core::{
    BlobId, BlobState, BranchEpoch, BranchId, BranchMeta, ChangeFeedEntry, ChangeSummary,
    CommitId, CommitNode, CommitOutcome, CommitTreeExport, FencingToken, FsError, FsResult,
    InodeId, InodeMeta, LeaseGrant, LeaseGuard, LeaseId, LocationGeneration, LogicalLineageId,
    MergeSessionId, MetadataMemoryStats, MutationPlan, NodeId, ObjectRecord, OperationId,
    PhysicalLocation, PoolId, ReaddirCookie, ReaddirPage, ReadConsistency, RetentionRoots,
    ShardId, ShardMapSnapshot, SnapshotId, SnapshotMeta, StagedMergeSession, SyncAnchor, VolumeId,
};
use serde::{Deserialize, Serialize};

pub use http::{HttpClusterTransport, cluster_rpc_router};
pub use in_memory::{FaultNetworkPolicy, InMemoryFaultTransport, TransportTelemetry};

pub const HCLF_MAGIC: &[u8; 4] = b"HCLF";

/// Encodes a binary cluster frame `[HCLF][u32 le len][u32 le crc32c][payload]`.
pub fn encode_binary_frame(payload: &[u8]) -> FsResult<Vec<u8>> {
    let len = u32::try_from(payload.len())
        .map_err(|_| FsError::InvalidArgument("cluster binary frame exceeds u32".into()))?;
    let crc = crc32fast::hash(payload);
    let mut out = Vec::with_capacity(12 + payload.len());
    out.extend_from_slice(HCLF_MAGIC);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Decodes and CRC32C-verifies a `HCLF` binary cluster frame.
pub fn decode_binary_frame(raw: &[u8]) -> FsResult<&[u8]> {
    if raw.len() < 12 || &raw[..4] != HCLF_MAGIC {
        return Err(FsError::CorruptionDetected(
            "invalid cluster binary frame header".into(),
        ));
    }
    let len = u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(raw[8..12].try_into().unwrap());
    if raw.len() < 12 + len {
        return Err(FsError::CorruptionDetected(
            "truncated cluster binary frame".into(),
        ));
    }
    let payload = &raw[12..12 + len];
    if crc32fast::hash(payload) != crc {
        return Err(FsError::CorruptionDetected(
            "cluster binary frame crc32c mismatch".into(),
        ));
    }
    Ok(payload)
}

/// Read-only metadata RPC queries routed over `ClusterTransport`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaReadOp {
    PoolId,
    DurableRevision,
    ActiveRevision(BranchId),
    MemoryStats,
    VerifyIntegrity,
    ListVolumes,
    ListCommits(VolumeId),
    ListSyncAnchors(VolumeId),
    GetInode {
        branch: BranchId,
        inode: InodeId,
    },
    GetInodeAtCommit {
        commit: CommitId,
        inode: InodeId,
    },
    LookupDentry {
        branch: BranchId,
        parent: InodeId,
        name: String,
    },
    LookupDentryAtCommit {
        commit: CommitId,
        parent: InodeId,
        name: String,
    },
    Readdir {
        branch: BranchId,
        parent: InodeId,
        cookie: Option<ReaddirCookie>,
        limit: usize,
    },
    ReaddirAtCommit {
        commit: CommitId,
        parent: InodeId,
        cookie: Option<ReaddirCookie>,
        limit: usize,
    },
    GetBranch(BranchId),
    ListBranches(VolumeId),
    GetCommit(CommitId),
    GetSnapshot(SnapshotId),
    ListSnapshots(VolumeId),
    WatchCommits {
        branch: BranchId,
        from_seq: u64,
        limit: usize,
    },
    GetObject(BlobId),
    ListObjects,
    CollectRetentionRoots {
        pinned_inodes: Vec<InodeId>,
        pinned_blobs: Vec<BlobId>,
    },
    GetMergeSession(MergeSessionId),
    ListMergeSessions(Option<BranchId>),
    ExportCommitTree(CommitId),
}

/// Mutating metadata RPC operations guarded by `(LeaseId, FencingToken)` and bounded `MutationPlan`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaMutateOp {
    InitVolume {
        volume_id: VolumeId,
        root_mode: u32,
        now_ns: u64,
    },
    ApplyPlan(MutationPlan),
    SyncDurable,
    CreateSnapshot {
        volume_id: VolumeId,
        branch_id: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    },
    DeleteSnapshot(SnapshotId),
    CreateBranch {
        volume_id: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    },
    DeleteBranch(BranchId),
    RollbackBranch {
        branch_id: BranchId,
        target_commit: CommitId,
        now_ns: u64,
    },
    PublishCommit {
        branch_id: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    },
    RegisterSyncAnchor(SyncAnchor),
    RemoveSyncAnchor(u64),
    PutObject(ObjectRecord),
    TransitionObjectState {
        blob_id: BlobId,
        expected: BlobState,
        next: BlobState,
    },
    UpdateObjectLocation {
        blob_id: BlobId,
        expected_gen: LocationGeneration,
        new_location: PhysicalLocation,
    },
    AllocateIds(u64),
    PublishRestoredCommit {
        volume_id: VolumeId,
        branch_id: BranchId,
        parents: Vec<CommitId>,
        lineage_id: LogicalLineageId,
        message: Option<String>,
        created_ns: u64,
    },
    PublishMergeCommit {
        volume_id: VolumeId,
        branch_id: BranchId,
        parents: Vec<CommitId>,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    },
    PutMergeSession(StagedMergeSession),
    DeleteMergeSession(MergeSessionId),
    ImportCommitSnapshot(CommitTreeExport),
    AdvanceBranchHeadChecked {
        branch_id: BranchId,
        expected_head: CommitId,
        expected_epoch: BranchEpoch,
        new_head: CommitId,
        summary: ChangeSummary,
        now_ns: u64,
    },
}

/// Typed read responses for `MetaReadOp`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaReadResult {
    PoolId(PoolId),
    U64(u64),
    Stats(MetadataMemoryStats),
    Strings(Vec<String>),
    Volumes(Vec<VolumeId>),
    Commits(Vec<CommitNode>),
    Anchors(Vec<SyncAnchor>),
    Inode(Option<InodeMeta>),
    OptInodeId(Option<InodeId>),
    Readdir(ReaddirPage),
    Branch(Option<BranchMeta>),
    Branches(Vec<BranchMeta>),
    Commit(Option<CommitNode>),
    Snapshot(Option<SnapshotMeta>),
    Snapshots(Vec<SnapshotMeta>),
    Feed(Vec<ChangeFeedEntry>),
    Object(Option<ObjectRecord>),
    Objects(Vec<ObjectRecord>),
    Retention(RetentionRoots),
    MergeSession(Option<StagedMergeSession>),
    MergeSessions(Vec<StagedMergeSession>),
    CommitExport(CommitTreeExport),
}

/// Typed mutation responses for `MetaMutateOp`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaMutateResult {
    Unit,
    InitVolume {
        branch_id: BranchId,
        commit_id: CommitId,
    },
    CommitOutcome(CommitOutcome),
    U64(u64),
    Snapshot(SnapshotMeta),
    Branch(BranchMeta),
    Commit(CommitNode),
    Object(ObjectRecord),
    Bool(bool),
}

/// Raft consensus RPC payloads routed over `ClusterTransport` (Stage 7B).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftRpcEnvelope {
    pub shard_id: ShardId,
    pub payload: RaftRpcKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftRpcKind {
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        pre_vote: bool,
    },
    RequestVoteReply {
        term: u64,
        vote_granted: bool,
        pre_vote: bool,
    },
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RaftWireEntry>,
        leader_commit: u64,
    },
    AppendEntriesReply {
        term: u64,
        success: bool,
        match_index: u64,
        conflict_index: Option<u64>,
        conflict_term: Option<u64>,
    },
    InstallSnapshot {
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        membership: Vec<NodeId>,
        data: Vec<u8>,
    },
    InstallSnapshotReply {
        term: u64,
        success: bool,
        last_included_index: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftWireEntryKind {
    WalOp(Vec<u8>),
    AddNode(NodeId),
    RemoveNode(NodeId),
    Noop,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftWireEntry {
    pub index: u64,
    pub term: u64,
    pub kind: RaftWireEntryKind,
}

/// Distributed Chunk Data Plane RPC payloads (`QuorumChunkDataPlane`, Stage 7B).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChunkRpc {
    PutChunk {
        blob_id: BlobId,
        fencing_token: FencingToken,
        blake3_hash: [u8; 32],
        data: Vec<u8>,
    },
    GetChunk {
        blob_id: BlobId,
        offset: u64,
        len: Option<usize>,
    },
    DeleteChunk {
        blob_id: BlobId,
        fencing_token: FencingToken,
    },
    VerifyChunk {
        blob_id: BlobId,
    },
}

/// Unified cluster RPC request envelope (`ClusterTransport`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterRpcRequest {
    LeaseAcquire {
        shard_id: Option<ShardId>,
        branch_id: BranchId,
        holder: NodeId,
        ttl_ms: u64,
        now_ns: u64,
    },
    LeaseRenew {
        shard_id: Option<ShardId>,
        lease_id: LeaseId,
        fencing_token: FencingToken,
        branch_id: BranchId,
        holder: NodeId,
        ttl_ms: u64,
        now_ns: u64,
    },
    LeaseRevoke {
        shard_id: Option<ShardId>,
        branch_id: BranchId,
        lease_id: LeaseId,
        fencing_token: FencingToken,
    },
    LeaseGet {
        shard_id: Option<ShardId>,
        branch_id: BranchId,
    },
    MetaRead {
        shard_id: Option<ShardId>,
        consistency: ReadConsistency,
        op: MetaReadOp,
    },
    MetaMutate {
        shard_id: Option<ShardId>,
        lease: Option<LeaseGuard>,
        op: MetaMutateOp,
    },
    MetaLookupOp {
        shard_id: Option<ShardId>,
        op_id: OperationId,
        payload_digest: [u8; 32],
    },
    ShardGetMap,
    ShardAssignVolume {
        volume_id: VolumeId,
        shard_id: ShardId,
    },
    Raft(RaftRpcEnvelope),
    Chunk(ChunkRpc),
}

/// Unified cluster RPC response envelope (`ClusterTransport`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterRpcResponse {
    Lease(LeaseGrant),
    OptLease(Option<LeaseGrant>),
    Unit,
    MetaRead(MetaReadResult),
    MetaMutate(MetaMutateResult),
    OpLookup(Option<CommitOutcome>),
    ShardMap(ShardMapSnapshot),
    Raft(RaftRpcEnvelope),
    ChunkAck {
        blake3_hash: [u8; 32],
        size: u64,
    },
    ChunkBytes {
        data: Vec<u8>,
        blake3_hash: [u8; 32],
    },
    Error(FsError),
}

impl ClusterRpcRequest {
    /// Returns the `OperationId` when this RPC submits a `MutationPlan` (`INV-024`).
    pub fn mutation_op_id(&self) -> Option<OperationId> {
        match self {
            Self::MetaMutate {
                op: MetaMutateOp::ApplyPlan(plan),
                ..
            } => Some(plan.op_id),
            _ => None,
        }
    }
}

/// Server-side handler implemented by metadata/raft/chunk nodes.
pub trait ClusterHandler: Send + Sync {
    fn handle_rpc(&self, from: NodeId, req: ClusterRpcRequest) -> FsResult<ClusterRpcResponse>;
}

/// Pluggable RPC transport (`InMemoryFaultTransport` or `HttpClusterTransport`).
pub trait ClusterTransport: Send + Sync {
    fn send_rpc(
        &self,
        from: NodeId,
        to: NodeId,
        req: ClusterRpcRequest,
    ) -> FsResult<ClusterRpcResponse>;

    fn send_binary_frame(&self, from: NodeId, to: NodeId, payload: Bytes) -> FsResult<Bytes> {
        let framed = encode_binary_frame(&payload)?;
        let decoded = decode_binary_frame(&framed)?;
        let _ = (from, to);
        Ok(Bytes::copy_from_slice(decoded))
    }
}
