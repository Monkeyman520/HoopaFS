use fs_core::{
    BackendCapabilities, BlobId, BlobState, BranchEpoch, BranchId, BranchMeta, ChangeFeedEntry,
    ChangeSummary, CommitId, CommitNode, CommitOutcome, CommitTreeExport, CURRENT_FORMAT_VERSION,
    DurabilityDevice, DurabilityMode, FormatHeader, FsError, FsResult, InodeId, InodeMeta,
    LocationGeneration, LogicalLineageId, MAGIC_CKPT, MAGIC_WAL, MergeSessionId,
    MetadataMemoryStats, MetadataStore, MutationPlan, ObjectRecord, OperationId, PhysicalLocation,
    FencingToken, LeaseId, LeaseRecord, PoolId, ReaddirCookie, ReaddirPage, ReserveClass,
    RetentionRoots, ShardMapSnapshot, SnapshotId, SnapshotMeta, StagedMergeSession, SyncAnchor,
    VolumeId,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::lock::PoolLock;
use crate::metadata::common::{
    BranchFeedState, BranchTreeState, CommitTreeSnapshot, EphemeralView, MetadataCoreState,
    PersistentBTree,
};

const FILE_WAL: u64 = 1;
const FILE_CKPT_0: u64 = 2;
const FILE_CKPT_1: u64 = 3;

/// Host filesystem `DurabilityDevice` backed by files in a directory.
pub struct HostDirDevice {
    dir: PathBuf,
    files: Mutex<HashMap<u64, File>>,
}

impl HostDirDevice {
    pub fn open(dir: &Path) -> FsResult<Self> {
        fs::create_dir_all(dir).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            files: Mutex::new(HashMap::new()),
        })
    }

    fn path_for(&self, file_id: u64) -> PathBuf {
        match file_id {
            FILE_WAL => self.dir.join("wal.log"),
            FILE_CKPT_0 => self.dir.join("ckpt_0.bin"),
            FILE_CKPT_1 => self.dir.join("ckpt_1.bin"),
            other => self.dir.join(format!("meta_{other}.bin")),
        }
    }

    fn get_or_open(&self, file_id: u64, create: bool) -> FsResult<File> {
        let mut g = self.files.lock();
        if let Some(f) = g.get(&file_id) {
            return f.try_clone().map_err(|e| FsError::Io(e.to_string()));
        }
        let path = self.path_for(file_id);
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .truncate(false)
            .open(&path)
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    FsError::NotFound
                } else {
                    FsError::Io(e.to_string())
                }
            })?;
        let cloned = f.try_clone().map_err(|e| FsError::Io(e.to_string()))?;
        g.insert(file_id, f);
        Ok(cloned)
    }
}

impl DurabilityDevice for HostDirDevice {
    fn write_at(
        &self,
        file_id: u64,
        offset: u64,
        data: &[u8],
        _reserve: ReserveClass,
    ) -> FsResult<()> {
        let mut f = self.get_or_open(file_id, true)?;
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))
    }

    fn append(&self, file_id: u64, data: &[u8], _reserve: ReserveClass) -> FsResult<u64> {
        let mut f = self.get_or_open(file_id, true)?;
        let off = f
            .seek(SeekFrom::End(0))
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(off)
    }

    fn read_at(&self, file_id: u64, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let mut f = self.get_or_open(file_id, false)?;
        let total = f.metadata().map_err(|e| FsError::Io(e.to_string()))?.len();
        if offset >= total {
            return Ok(Vec::new());
        }
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let to_read = (total - offset).min(len as u64) as usize;
        let mut buf = vec![0u8; to_read];
        f.read_exact(&mut buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(buf)
    }

    fn sync_data(&self, file_id: u64) -> FsResult<()> {
        let f = self.get_or_open(file_id, false)?;
        f.sync_data().map_err(|e| FsError::Io(e.to_string()))
    }

    fn sync_all(&self) -> FsResult<()> {
        let mut g = self.files.lock();
        for f in g.values_mut() {
            f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        }
        Ok(())
    }

    fn file_len(&self, file_id: u64) -> FsResult<u64> {
        let f = self.get_or_open(file_id, false)?;
        Ok(f.metadata().map_err(|e| FsError::Io(e.to_string()))?.len())
    }

    fn remove_file(&self, file_id: u64) -> FsResult<()> {
        self.files.lock().remove(&file_id);
        let p = self.path_for(file_id);
        if p.exists() {
            fs::remove_file(p).map_err(|e| FsError::Io(e.to_string()))?;
        }
        Ok(())
    }
}
/// In-memory `DurabilityDevice` for deterministic in-process Raft/RouteD replicas.
#[derive(Debug, Default)]
pub struct MemoryDurabilityDevice {
    files: Mutex<HashMap<u64, Vec<u8>>>,
}

impl MemoryDurabilityDevice {
    pub fn new() -> Self {
        Self::default()
    }
}

impl DurabilityDevice for MemoryDurabilityDevice {
    fn write_at(
        &self,
        file_id: u64,
        offset: u64,
        data: &[u8],
        _reserve: ReserveClass,
    ) -> FsResult<()> {
        let mut g = self.files.lock();
        let buf = g.entry(file_id).or_default();
        let end = offset as usize + data.len();
        if buf.len() < end {
            buf.resize(end, 0);
        }
        buf[offset as usize..end].copy_from_slice(data);
        Ok(())
    }

    fn append(&self, file_id: u64, data: &[u8], _reserve: ReserveClass) -> FsResult<u64> {
        let mut g = self.files.lock();
        let buf = g.entry(file_id).or_default();
        let off = buf.len() as u64;
        buf.extend_from_slice(data);
        Ok(off)
    }

    fn read_at(&self, file_id: u64, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let g = self.files.lock();
        let buf = g.get(&file_id).ok_or(FsError::NotFound)?;
        let off = offset as usize;
        if off >= buf.len() {
            return Ok(Vec::new());
        }
        let end = (off + len).min(buf.len());
        Ok(buf[off..end].to_vec())
    }

    fn sync_data(&self, _file_id: u64) -> FsResult<()> {
        Ok(())
    }

    fn sync_all(&self) -> FsResult<()> {
        Ok(())
    }

    fn file_len(&self, file_id: u64) -> FsResult<u64> {
        let g = self.files.lock();
        g.get(&file_id)
            .map(|b| b.len() as u64)
            .ok_or(FsError::NotFound)
    }

    fn remove_file(&self, file_id: u64) -> FsResult<()> {
        self.files.lock().remove(&file_id);
        Ok(())
    }
}

/// Typed result produced by deterministic replicated `WalOp` application (`RouteDMetadataStore`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteDApplyOutput {
    Unit,
    InitVolume {
        branch_id: BranchId,
        commit_id: CommitId,
    },
    CommitOutcome(CommitOutcome),
    BranchMeta(BranchMeta),
    SnapshotMeta(SnapshotMeta),
    CommitNode(CommitNode),
    AllocBase(u64),
    Bool(bool),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WalOp {
    InitVolume {
        volume_id: VolumeId,
        root_mode: u32,
        now_ns: u64,
    },
    ApplyPlan(MutationPlan),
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
    TransitionObject {
        blob_id: BlobId,
        expected: BlobState,
        next: BlobState,
    },
    UpdateObjectLocation {
        blob_id: BlobId,
        expected_gen: LocationGeneration,
        new_location: PhysicalLocation,
    },
    AllocIds(u64),
    PromoteView {
        branch_id: BranchId,
        commit_node: CommitNode,
        inodes: Vec<(u64, InodeMeta)>,
        dentries: Vec<((u64, String), u64)>,
        snap: SnapshotMeta,
    },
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
    RecordLease(LeaseRecord),
    RevokeLease {
        branch_id: BranchId,
        lease_id: LeaseId,
        fencing_token: FencingToken,
    },
    SetShardMap(ShardMapSnapshot),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WalFrame {
    seq: u64,
    op: WalOp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckpointBranchSer {
    meta: BranchMeta,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckpointCommitSer {
    node: CommitNode,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckpointPayload {
    pool_id: PoolId,
    ckpt_gen: u64,
    wal_seq: u64,
    next_id: u64,
    durable_rev: u64,
    feed_seq: u64,
    volumes: Vec<(VolumeId, CommitId)>,
    branches: Vec<CheckpointBranchSer>,
    commits: Vec<CheckpointCommitSer>,
    snapshots: Vec<SnapshotMeta>,
    sync_anchors: Vec<SyncAnchor>,
    objects: Vec<ObjectRecord>,
    feeds: Vec<(BranchId, BranchFeedState)>,
    op_cache: Vec<(OperationId, ([u8; 32], CommitOutcome))>,
    #[serde(default)]
    merge_sessions: Vec<StagedMergeSession>,
    #[serde(default)]
    leases: Vec<LeaseRecord>,
    #[serde(default)]
    max_fencing_token: u64,
    #[serde(default)]
    shard_map: Option<ShardMapSnapshot>,
}

struct RouteDInner {
    state: MetadataCoreState,
    wal_seq: u64,
    ckpt_gen: u64,
    ops_since_ckpt: usize,
    wal_pending_bytes: u64,
}

/// Route D (`ADR-0008`): `Arc`-path-copied In-Memory Persistent B-Tree + Sequential `CRC32C` WAL + Periodic Checkpoint.
pub struct RouteDMetadataStore {
    inner: Mutex<RouteDInner>,
    device: Arc<dyn DurabilityDevice>,
    durability: DurabilityMode,
    checkpoint_every: usize,
    _lock: Option<PoolLock>,
}

impl RouteDMetadataStore {
    pub fn open_dir(
        dir: &Path,
        pool_id: PoolId,
        durability: DurabilityMode,
        checkpoint_every: usize,
    ) -> FsResult<Self> {
        let lock = PoolLock::acquire(&dir.join("meta.lock"))?;
        let dev = Arc::new(HostDirDevice::open(dir)?);
        Self::open_internal(pool_id, dev, durability, checkpoint_every, Some(lock))
    }

    pub fn open_with_device(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        durability: DurabilityMode,
        checkpoint_every: usize,
    ) -> FsResult<Self> {
        Self::open_internal(pool_id, device, durability, checkpoint_every, None)
    }

    fn open_internal(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        durability: DurabilityMode,
        checkpoint_every: usize,
        lock: Option<PoolLock>,
    ) -> FsResult<Self> {
        let mut state = MetadataCoreState::new(pool_id);
        let mut ckpt_wal_seq = 0u64;
        let mut ckpt_gen = 0u64;

        // 1. Load newest valid ping-pong checkpoint
        let mut best_ckpt: Option<CheckpointPayload> = None;
        for ckpt_file in [FILE_CKPT_0, FILE_CKPT_1] {
            match Self::try_read_checkpoint(device.as_ref(), ckpt_file) {
                Ok(Some(payload)) => {
                    if best_ckpt
                        .as_ref()
                        .map(|b| payload.ckpt_gen > b.ckpt_gen)
                        .unwrap_or(true)
                    {
                        best_ckpt = Some(payload);
                    }
                }
                Ok(None) => {}
                Err(e @ FsError::IncompatibleFormat(_)) => return Err(e),
                Err(_) => {} // Torn checkpoint falls back to mirror slot
            }
        }

        if let Some(ckpt) = best_ckpt {
            ckpt_wal_seq = ckpt.wal_seq;
            ckpt_gen = ckpt.ckpt_gen;
            state = Self::hydrate_state(ckpt);
        }

        // 2. Load & replay WAL
        let mut max_wal_seq = ckpt_wal_seq;
        let wal_len = device.file_len(FILE_WAL).unwrap_or(0);
        if wal_len == 0 {
            let hdr = FormatHeader::new(MAGIC_WAL, fs_core::CURRENT_FORMAT_VERSION, 0, 0, 0);
            device.write_at(FILE_WAL, 0, &hdr.encode(), ReserveClass::MetadataReserve)?;
            if durability != DurabilityMode::Volatile {
                device.sync_data(FILE_WAL)?;
            }
        } else {
            let raw = device.read_at(FILE_WAL, 0, wal_len as usize)?;
            let hdr = FormatHeader::decode(&raw)?;
            hdr.validate(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0)?;

            let mut off = fs_core::FORMAT_HEADER_LEN;
            while off + 8 <= raw.len() {
                let frame_len = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
                let frame_crc = u32::from_le_bytes(raw[off + 4..off + 8].try_into().unwrap());
                off += 8;
                if frame_len == 0 || off + frame_len > raw.len() {
                    // Truncated trailing WAL frame on crash — stop safely
                    break;
                }
                let slice = &raw[off..off + frame_len];
                if crc32fast::hash(slice) != frame_crc {
                    // Torn trailing WAL frame on crash — stop safely
                    break;
                }
                off += frame_len;
                let frame: WalFrame = serde_json::from_slice(slice)
                    .map_err(|e| FsError::CorruptionDetected(e.to_string()))?;
                if frame.seq > ckpt_wal_seq {
                    Self::replay_op(&mut state, frame.op)?;
                    max_wal_seq = max_wal_seq.max(frame.seq);
                }
            }
        }

        Ok(Self {
            inner: Mutex::new(RouteDInner {
                state,
                wal_seq: max_wal_seq,
                ckpt_gen,
                ops_since_ckpt: 0,
                wal_pending_bytes: 0,
            }),
            device,
            durability,
            checkpoint_every: checkpoint_every.max(1),
            _lock: lock,
        })
    }

    fn try_read_checkpoint(
        device: &dyn DurabilityDevice,
        file_id: u64,
    ) -> FsResult<Option<CheckpointPayload>> {
        let len = match device.file_len(file_id) {
            Ok(0) => return Ok(None),
            Ok(l) => l,
            Err(FsError::NotFound) => return Ok(None),
            Err(e) => return Err(e),
        };
        let raw = device.read_at(file_id, 0, len as usize)?;
        let hdr = FormatHeader::decode(&raw)?;
        hdr.validate(MAGIC_CKPT, CURRENT_FORMAT_VERSION, 0)?;
        let off = fs_core::FORMAT_HEADER_LEN;
        if raw.len() < off + 8 {
            return Err(FsError::CorruptionDetected("truncated checkpoint".into()));
        }
        let plen = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
        let pcrc = u32::from_le_bytes(raw[off + 4..off + 8].try_into().unwrap());
        let data_start = off + 8;
        if raw.len() < data_start + plen {
            return Err(FsError::CorruptionDetected("truncated checkpoint body".into()));
        }
        let slice = &raw[data_start..data_start + plen];
        if crc32fast::hash(slice) != pcrc {
            return Err(FsError::CorruptionDetected("checkpoint crc32c mismatch".into()));
        }
        let payload: CheckpointPayload = serde_json::from_slice(slice)
            .map_err(|e| FsError::CorruptionDetected(e.to_string()))?;
        Ok(Some(payload))
    }

    fn hydrate_state(ckpt: CheckpointPayload) -> MetadataCoreState {
        let mut s = MetadataCoreState::new(ckpt.pool_id);
        s.next_id = ckpt.next_id;
        s.durable_rev = ckpt.durable_rev;
        s.feed_seq = ckpt.feed_seq;
        s.volumes = ckpt.volumes.into_iter().collect();
        for b in ckpt.branches {
            let mut inodes = PersistentBTree::new();
            for (k, v) in b.inodes {
                inodes = inodes.insert(k, v);
            }
            let mut dentries = PersistentBTree::new();
            for (k, v) in b.dentries {
                dentries = dentries.insert(k, v);
            }
            s.branches.insert(
                b.meta.id,
                BranchTreeState {
                    meta: b.meta,
                    inodes,
                    dentries,
                },
            );
        }
        for c in ckpt.commits {
            let mut inodes = PersistentBTree::new();
            for (k, v) in c.inodes {
                inodes = inodes.insert(k, v);
            }
            let mut dentries = PersistentBTree::new();
            for (k, v) in c.dentries {
                dentries = dentries.insert(k, v);
            }
            s.commits.insert(
                c.node.id,
                CommitTreeSnapshot {
                    node: c.node,
                    inodes,
                    dentries,
                },
            );
        }
        for snap in ckpt.snapshots {
            s.snapshots.insert(snap.id, snap);
        }
        for anc in ckpt.sync_anchors {
            s.sync_anchors.insert(anc.anchor_id, anc);
        }
        for obj in ckpt.objects {
            s.objects.insert(obj.blob_id, obj);
        }
        s.feeds = ckpt.feeds.into_iter().collect();
        for (op_id, entry) in ckpt.op_cache {
            s.op_order.push_back(op_id);
            s.op_cache.insert(op_id, entry);
        }
        for sess in ckpt.merge_sessions {
            s.merge_sessions.insert(sess.session_id, sess);
        }
        s.max_fencing_token = ckpt.max_fencing_token;
        s.shard_map = ckpt.shard_map;
        for lease in ckpt.leases {
            s.record_lease(lease);
        }
        s
    }

    fn build_checkpoint_payload(inner: &RouteDInner) -> CheckpointPayload {
        let s = &inner.state;
        let branches = s
            .branches
            .values()
            .map(|b| {
                let mut inodes = Vec::new();
                b.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                let mut dentries = Vec::new();
                b.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                CheckpointBranchSer {
                    meta: b.meta.clone(),
                    inodes,
                    dentries,
                }
            })
            .collect();
        let commits = s
            .commits
            .values()
            .map(|c| {
                let mut inodes = Vec::new();
                c.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                let mut dentries = Vec::new();
                c.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                CheckpointCommitSer {
                    node: c.node.clone(),
                    inodes,
                    dentries,
                }
            })
            .collect();
        let op_cache = s
            .op_order
            .iter()
            .filter_map(|id| s.op_cache.get(id).map(|v| (*id, v.clone())))
            .collect();
        CheckpointPayload {
            pool_id: s.pool_id,
            ckpt_gen: inner.ckpt_gen + 1,
            wal_seq: inner.wal_seq,
            next_id: s.next_id,
            durable_rev: s.durable_rev,
            feed_seq: s.feed_seq,
            volumes: s.volumes.iter().map(|(&k, &v)| (k, v)).collect(),
            branches,
            commits,
            snapshots: s.snapshots.values().cloned().collect(),
            sync_anchors: s.sync_anchors.values().cloned().collect(),
            objects: s.objects.values().cloned().collect(),
            feeds: s.feeds.iter().map(|(&k, v)| (k, v.clone())).collect(),
            op_cache,
            merge_sessions: s.merge_sessions.values().cloned().collect(),
            leases: s.leases.values().cloned().collect(),
            max_fencing_token: s.max_fencing_token,
            shard_map: s.shard_map.clone(),
        }
    }

    fn replay_op(state: &mut MetadataCoreState, op: WalOp) -> FsResult<RouteDApplyOutput> {
        match op {
            WalOp::InitVolume {
                volume_id,
                root_mode,
                now_ns,
            } => {
                let (branch_id, commit_id) = state.init_volume(volume_id, root_mode, now_ns)?;
                Ok(RouteDApplyOutput::InitVolume {
                    branch_id,
                    commit_id,
                })
            }
            WalOp::ApplyPlan(plan) => {
                let out = state.apply_plan(plan)?;
                Ok(RouteDApplyOutput::CommitOutcome(out))
            }
            WalOp::CreateSnapshot {
                volume_id,
                branch_id,
                name,
                durable,
                now_ns,
            } => {
                let snap = state.create_snapshot(volume_id, branch_id, name, durable, now_ns)?;
                if durable {
                    state.mark_all_durable();
                }
                Ok(RouteDApplyOutput::SnapshotMeta(snap))
            }
            WalOp::DeleteSnapshot(snap) => {
                let _ = state.snapshots.remove(&snap);
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::CreateBranch {
                volume_id,
                name,
                base_commit,
                now_ns,
            } => {
                let meta = state.create_branch(volume_id, name, base_commit, now_ns)?;
                Ok(RouteDApplyOutput::BranchMeta(meta))
            }
            WalOp::DeleteBranch(branch_id) => {
                let _ = state.branches.remove(&branch_id);
                let _ = state.feeds.remove(&branch_id);
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::RollbackBranch {
                branch_id,
                target_commit,
            } => {
                let meta = state.rollback_branch(branch_id, target_commit)?;
                Ok(RouteDApplyOutput::BranchMeta(meta))
            }
            WalOp::PublishCommit {
                branch_id,
                message,
                summary,
                now_ns,
            } => {
                let node = state.publish_commit(branch_id, message, summary, now_ns)?;
                Ok(RouteDApplyOutput::CommitNode(node))
            }
            WalOp::RegisterSyncAnchor(anc) => {
                state.sync_anchors.insert(anc.anchor_id, anc);
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::RemoveSyncAnchor(id) => {
                state.sync_anchors.remove(&id);
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::PutObject(rec) => {
                state.objects.insert(rec.blob_id, rec);
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::TransitionObject {
                blob_id,
                expected,
                next,
            } => {
                if let Some(rec) = state.objects.get_mut(&blob_id) {
                    if rec.state == expected {
                        rec.state = next;
                    }
                }
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::UpdateObjectLocation {
                blob_id,
                expected_gen,
                new_location,
            } => {
                if let Some(rec) = state.objects.get_mut(&blob_id) {
                    if rec.location.location_gen == expected_gen {
                        rec.location = new_location;
                    }
                }
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::AllocIds(count) => {
                let base = state.alloc_id(count);
                Ok(RouteDApplyOutput::AllocBase(base))
            }
            WalOp::PromoteView {
                branch_id: _,
                commit_node,
                inodes,
                dentries,
                snap,
            } => {
                let mut it = PersistentBTree::new();
                for (k, v) in inodes {
                    it = it.insert(k, v);
                }
                let mut dt = PersistentBTree::new();
                for (k, v) in dentries {
                    dt = dt.insert(k, v);
                }
                state.commits.insert(
                    commit_node.id,
                    CommitTreeSnapshot {
                        node: commit_node,
                        inodes: it,
                        dentries: dt,
                    },
                );
                state.snapshots.insert(snap.id, snap.clone());
                Ok(RouteDApplyOutput::SnapshotMeta(snap))
            }
            WalOp::PublishRestoredCommit {
                volume_id: _,
                branch_id,
                parents,
                lineage_id,
                message,
                created_ns,
            } => {
                let node = state.publish_commit_with_lineage(
                    branch_id,
                    Some(parents),
                    Some(lineage_id),
                    message,
                    ChangeSummary::default(),
                    created_ns,
                )?;
                Ok(RouteDApplyOutput::CommitNode(node))
            }
            WalOp::PublishMergeCommit {
                volume_id,
                branch_id,
                parents,
                message,
                summary,
                now_ns,
            } => {
                let node = state.publish_merge_commit(
                    volume_id,
                    branch_id,
                    parents,
                    message,
                    summary,
                    now_ns,
                )?;
                Ok(RouteDApplyOutput::CommitNode(node))
            }
            WalOp::PutMergeSession(sess) => {
                state.put_merge_session(sess);
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::DeleteMergeSession(session_id) => {
                let existed = state.delete_merge_session(session_id);
                Ok(RouteDApplyOutput::Bool(existed))
            }
            WalOp::ImportCommitSnapshot(export) => {
                state.import_commit_snapshot(export)?;
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::AdvanceBranchHeadChecked {
                branch_id,
                expected_head,
                expected_epoch,
                new_head,
                summary,
                now_ns,
            } => {
                let meta = state.advance_branch_head_checked(
                    branch_id,
                    expected_head,
                    expected_epoch,
                    new_head,
                    summary,
                    now_ns,
                )?;
                Ok(RouteDApplyOutput::BranchMeta(meta))
            }
            WalOp::RecordLease(rec) => {
                state.record_lease(rec);
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::RevokeLease {
                branch_id,
                lease_id,
                fencing_token,
            } => {
                state.revoke_lease(branch_id, lease_id, fencing_token);
                Ok(RouteDApplyOutput::Unit)
            }
            WalOp::SetShardMap(map) => {
                state.set_shard_map(map);
                Ok(RouteDApplyOutput::Unit)
            }
        }
    }

    fn append_wal(&self, inner: &mut RouteDInner, op: WalOp, force_sync: bool) -> FsResult<()> {
        inner.wal_seq += 1;
        let frame = WalFrame {
            seq: inner.wal_seq,
            op,
        };
        let payload = serde_json::to_vec(&frame).map_err(|e| FsError::Io(e.to_string()))?;
        let crc = crc32fast::hash(&payload);
        let mut buf = Vec::with_capacity(8 + payload.len());
        buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        buf.extend_from_slice(&crc.to_le_bytes());
        buf.extend_from_slice(&payload);
        self.device
            .append(FILE_WAL, &buf, ReserveClass::MetadataReserve)?;
        inner.wal_pending_bytes += buf.len() as u64;
        inner.ops_since_ckpt += 1;

        if force_sync || self.durability == DurabilityMode::Durable {
            self.device.sync_data(FILE_WAL)?;
            inner.wal_pending_bytes = 0;
        }
        if inner.ops_since_ckpt >= self.checkpoint_every {
            self.write_checkpoint_locked(inner)?;
        }
        Ok(())
    }

    fn write_checkpoint_locked(&self, inner: &mut RouteDInner) -> FsResult<()> {
        let payload = Self::build_checkpoint_payload(inner);
        let encoded = serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?;
        let crc = crc32fast::hash(&encoded);
        let hdr = FormatHeader::new(MAGIC_CKPT, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
        let mut out = Vec::with_capacity(hdr.len() + 8 + encoded.len());
        out.extend_from_slice(&hdr);
        out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&encoded);

        let target_file = if payload.ckpt_gen % 2 == 1 {
            FILE_CKPT_0
        } else {
            FILE_CKPT_1
        };
        self.device.remove_file(target_file)?;
        self.device
            .write_at(target_file, 0, &out, ReserveClass::MetadataReserve)?;
        self.device.sync_data(target_file)?;

        inner.ckpt_gen = payload.ckpt_gen;
        inner.ops_since_ckpt = 0;

        // Rotate WAL after checkpoint is safely synced
        self.device.remove_file(FILE_WAL)?;
        let wal_hdr = FormatHeader::new(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
        self.device
            .write_at(FILE_WAL, 0, &wal_hdr, ReserveClass::MetadataReserve)?;
        if self.durability != DurabilityMode::Volatile {
            self.device.sync_data(FILE_WAL)?;
        }
        inner.wal_pending_bytes = 0;
        Ok(())
    }

    pub fn force_checkpoint(&self) -> FsResult<()> {
        let mut inner = self.inner.lock();
        self.write_checkpoint_locked(&mut inner)
    }

    pub fn encode_wal_op(op: &WalOp) -> FsResult<Vec<u8>> {
        serde_json::to_vec(op).map_err(|e| FsError::Io(e.to_string()))
    }

    pub fn decode_wal_op(bytes: &[u8]) -> FsResult<WalOp> {
        serde_json::from_slice(bytes).map_err(|e| FsError::CorruptionDetected(e.to_string()))
    }

    /// Deterministically applies a consensus-committed `WalOp`, persists it to the local WAL/checkpoint,
    /// and returns its typed output (`RouteDApplyOutput`) (`ADR-0008`, `ADR-0018`, `INV-024`).
    pub fn apply_replicated_wal_op(&self, op: WalOp) -> FsResult<RouteDApplyOutput> {
        let mut g = self.inner.lock();
        if let WalOp::ApplyPlan(ref plan) = op {
            if let Some(existing) = g.state.lookup_operation(plan.op_id, plan.payload_digest)? {
                return Ok(RouteDApplyOutput::CommitOutcome(existing));
            }
        }
        let out = Self::replay_op(&mut g.state, op.clone())?;
        let force_sync = self.durability == DurabilityMode::Durable
            || matches!(
                &out,
                RouteDApplyOutput::CommitOutcome(CommitOutcome::Committed { .. })
            );
        self.append_wal(&mut g, op, force_sync)?;
        if force_sync {
            g.state.mark_all_durable();
        }
        Ok(out)
    }

    /// Exports a CRC32C-framed canonical checkpoint snapshot for Raft `InstallSnapshot`.
    pub fn export_snapshot_bytes(&self) -> FsResult<Vec<u8>> {
        let g = self.inner.lock();
        let payload = Self::build_checkpoint_payload(&g);
        let encoded = serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?;
        let crc = crc32fast::hash(&encoded);
        let hdr = FormatHeader::new(MAGIC_CKPT, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
        let mut out = Vec::with_capacity(hdr.len() + 8 + encoded.len());
        out.extend_from_slice(&hdr);
        out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&encoded);
        Ok(out)
    }

    /// Atomically verifies and installs a checkpoint snapshot received via Raft `InstallSnapshot` (`INV-004`).
    pub fn install_snapshot_bytes(&self, raw: &[u8]) -> FsResult<()> {
        let hdr = FormatHeader::decode(raw)?;
        hdr.validate(MAGIC_CKPT, CURRENT_FORMAT_VERSION, 0)?;
        let off = fs_core::FORMAT_HEADER_LEN;
        if raw.len() < off + 8 {
            return Err(FsError::CorruptionDetected("truncated snapshot".into()));
        }
        let plen = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
        let pcrc = u32::from_le_bytes(raw[off + 4..off + 8].try_into().unwrap());
        let data_start = off + 8;
        if raw.len() < data_start + plen {
            return Err(FsError::CorruptionDetected("truncated snapshot body".into()));
        }
        let slice = &raw[data_start..data_start + plen];
        if crc32fast::hash(slice) != pcrc {
            return Err(FsError::CorruptionDetected("snapshot crc32c mismatch".into()));
        }
        let payload: CheckpointPayload = serde_json::from_slice(slice)
            .map_err(|e| FsError::CorruptionDetected(e.to_string()))?;

        let mut g = self.inner.lock();
        let next_ckpt_gen = g.ckpt_gen.max(payload.ckpt_gen) + 1;
        let wal_seq = payload.wal_seq;
        g.state = Self::hydrate_state(payload);
        g.wal_seq = wal_seq;
        g.ckpt_gen = next_ckpt_gen;
        g.ops_since_ckpt = 0;

        let target_file = if next_ckpt_gen % 2 == 1 {
            FILE_CKPT_0
        } else {
            FILE_CKPT_1
        };
        self.device.remove_file(target_file)?;
        self.device
            .write_at(target_file, 0, raw, ReserveClass::MetadataReserve)?;
        self.device.sync_data(target_file)?;

        self.device.remove_file(FILE_WAL)?;
        let wal_hdr = FormatHeader::new(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
        self.device
            .write_at(FILE_WAL, 0, &wal_hdr, ReserveClass::MetadataReserve)?;
        if self.durability != DurabilityMode::Volatile {
            self.device.sync_data(FILE_WAL)?;
        }
        g.wal_pending_bytes = 0;
        Ok(())
    }

    pub fn state_hash(&self) -> [u8; 32] {
        self.inner.lock().state.canonical_digest()
    }

    pub fn get_branch_lease(&self, branch: BranchId) -> Option<LeaseRecord> {
        self.inner.lock().state.leases.get(&branch).cloned()
    }

    pub fn list_branch_leases(&self) -> Vec<LeaseRecord> {
        self.inner.lock().state.leases.values().cloned().collect()
    }

    pub fn max_fencing_token(&self) -> FencingToken {
        FencingToken(self.inner.lock().state.max_fencing_token)
    }

    pub fn get_shard_map(&self) -> Option<ShardMapSnapshot> {
        self.inner.lock().state.shard_map.clone()
    }

    pub fn set_shard_namespace(&self, shard_id: u64) {
        self.inner.lock().state.set_shard_namespace(shard_id);
    }
}

impl MetadataStore for RouteDMetadataStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability == DurabilityMode::Durable
                || self.durability == DurabilityMode::Writeback,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_full_encryption: false,
            supports_keychain: false,
            ..Default::default()
        }
    }

    fn pool_id(&self) -> PoolId {
        self.inner.lock().state.pool_id
    }

    fn init_volume(
        &self,
        volume_id: VolumeId,
        root_mode: u32,
        now_ns: u64,
    ) -> FsResult<(BranchId, CommitId)> {
        let mut g = self.inner.lock();
        let res = g.state.init_volume(volume_id, root_mode, now_ns)?;
        self.append_wal(
            &mut g,
            WalOp::InitVolume {
                volume_id,
                root_mode,
                now_ns,
            },
            self.durability == DurabilityMode::Durable,
        )?;
        Ok(res)
    }

    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        let mut g = self.inner.lock();
        if let Some(existing) = g.state.lookup_operation(plan.op_id, plan.payload_digest)? {
            return Ok(existing);
        }
        let outcome = g.state.apply_plan(plan.clone())?;
        if matches!(
            outcome,
            CommitOutcome::Committed { .. }
                | CommitOutcome::Conflict { .. }
                | CommitOutcome::Aborted { .. }
        ) {
            let sync = plan.durability == DurabilityMode::Durable;
            self.append_wal(&mut g, WalOp::ApplyPlan(plan), sync)?;
            if sync && matches!(outcome, CommitOutcome::Committed { .. }) {
                g.state.mark_all_durable();
            }
        }
        Ok(outcome)
    }

    fn lookup_operation(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
    ) -> FsResult<Option<CommitOutcome>> {
        self.inner
            .lock()
            .state
            .lookup_operation(op_id, payload_digest)
    }

    fn sync_durable(&self) -> FsResult<u64> {
        let mut g = self.inner.lock();
        self.device.sync_data(FILE_WAL)?;
        g.wal_pending_bytes = 0;
        Ok(g.state.mark_all_durable())
    }

    fn get_inode(&self, branch: BranchId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let g = self.inner.lock();
        let b = g.state.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(b.inodes.get(&inode.0).cloned())
    }

    fn get_inode_at_commit(&self, commit: CommitId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let g = self.inner.lock();
        let c = g.state.commits.get(&commit).ok_or(FsError::NotFound)?;
        Ok(c.inodes.get(&inode.0).cloned())
    }

    fn lookup_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.inner.lock();
        let b = g.state.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(b.dentries.get(&(parent.0, name.to_string())).map(|id| InodeId(*id)))
    }

    fn lookup_dentry_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.inner.lock();
        let c = g.state.commits.get(&commit).ok_or(FsError::NotFound)?;
        Ok(c.dentries.get(&(parent.0, name.to_string())).map(|id| InodeId(*id)))
    }

    fn readdir(
        &self,
        branch: BranchId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.inner.lock().state.readdir(branch, parent, cookie, limit)
    }

    fn readdir_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.inner
            .lock()
            .state
            .readdir_at_commit(commit, parent, cookie, limit)
    }

    fn get_branch(&self, branch: BranchId) -> FsResult<Option<BranchMeta>> {
        Ok(self
            .inner
            .lock()
            .state
            .branches
            .get(&branch)
            .map(|b| b.meta.clone()))
    }

    fn list_branches(&self, volume: VolumeId) -> FsResult<Vec<BranchMeta>> {
        Ok(self
            .inner
            .lock()
            .state
            .branches
            .values()
            .filter(|b| b.meta.volume_id == volume)
            .map(|b| b.meta.clone())
            .collect())
    }

    fn get_commit(&self, commit: CommitId) -> FsResult<Option<CommitNode>> {
        Ok(self
            .inner
            .lock()
            .state
            .commits
            .get(&commit)
            .map(|c| c.node.clone()))
    }

    fn get_snapshot(&self, snap: SnapshotId) -> FsResult<Option<SnapshotMeta>> {
        Ok(self.inner.lock().state.snapshots.get(&snap).cloned())
    }

    fn list_snapshots(&self, volume: VolumeId) -> FsResult<Vec<SnapshotMeta>> {
        Ok(self
            .inner
            .lock()
            .state
            .snapshots
            .values()
            .filter(|s| s.volume_id == volume)
            .cloned()
            .collect())
    }

    fn create_snapshot(
        &self,
        volume_id: VolumeId,
        branch_id: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let mut g = self.inner.lock();
        let snap = g
            .state
            .create_snapshot(volume_id, branch_id, name.clone(), durable, now_ns)?;
        self.append_wal(
            &mut g,
            WalOp::CreateSnapshot {
                volume_id,
                branch_id,
                name,
                durable,
                now_ns,
            },
            durable,
        )?;
        if durable {
            g.state.mark_all_durable();
        }
        Ok(snap)
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .snapshots
            .remove(&snap)
            .ok_or(FsError::NotFound)?;
        self.append_wal(&mut g, WalOp::DeleteSnapshot(snap), false)
    }

    fn create_branch(
        &self,
        volume_id: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g
            .state
            .create_branch(volume_id, name.clone(), base_commit, now_ns)?;
        self.append_wal(
            &mut g,
            WalOp::CreateBranch {
                volume_id,
                name,
                base_commit,
                now_ns,
            },
            false,
        )?;
        Ok(meta)
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.branches.remove(&branch).ok_or(FsError::NotFound)?;
        g.state.feeds.remove(&branch);
        self.append_wal(&mut g, WalOp::DeleteBranch(branch), false)
    }

    fn rollback_branch(
        &self,
        branch: BranchId,
        target_commit: CommitId,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g.state.rollback_branch(branch, target_commit)?;
        self.append_wal(
            &mut g,
            WalOp::RollbackBranch {
                branch_id: branch,
                target_commit,
            },
            self.durability == DurabilityMode::Durable,
        )?;
        Ok(meta)
    }

    fn publish_commit(
        &self,
        branch: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let mut g = self.inner.lock();
        let node = g
            .state
            .publish_commit(branch, message.clone(), summary.clone(), now_ns)?;
        self.append_wal(
            &mut g,
            WalOp::PublishCommit {
                branch_id: branch,
                message,
                summary,
                now_ns,
            },
            false,
        )?;
        Ok(node)
    }

    fn watch_commits(
        &self,
        branch: BranchId,
        from_seq: u64,
        limit: usize,
    ) -> FsResult<Vec<ChangeFeedEntry>> {
        self.inner
            .lock()
            .state
            .watch_commits(branch, from_seq, limit)
    }

    fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.sync_anchors.insert(anchor.anchor_id, anchor.clone());
        self.append_wal(&mut g, WalOp::RegisterSyncAnchor(anchor), false)
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .sync_anchors
            .remove(&anchor_id)
            .ok_or(FsError::NotFound)?;
        self.append_wal(&mut g, WalOp::RemoveSyncAnchor(anchor_id), false)
    }

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>> {
        Ok(self.inner.lock().state.objects.get(&blob_id).cloned())
    }

    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> {
        Ok(self.inner.lock().state.objects.values().cloned().collect())
    }

    fn put_object(&self, record: ObjectRecord) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.objects.insert(record.blob_id, record.clone());
        self.append_wal(&mut g, WalOp::PutObject(record), false)
    }

    fn transition_object_state(
        &self,
        blob_id: BlobId,
        expected: BlobState,
        next: BlobState,
    ) -> FsResult<ObjectRecord> {
        let mut g = self.inner.lock();
        let rec = g.state.objects.get_mut(&blob_id).ok_or(FsError::NotFound)?;
        if rec.state != expected {
            return Err(FsError::Conflict(format!(
                "blob {:?} state {:?} != expected {:?}",
                blob_id, rec.state, expected
            )));
        }
        if expected == BlobState::Reclaimable && next != BlobState::Deleted {
            return Err(FsError::Conflict("reclaimable blob cannot resurrect".into()));
        }
        rec.state = next;
        let out = rec.clone();
        self.append_wal(
            &mut g,
            WalOp::TransitionObject {
                blob_id,
                expected,
                next,
            },
            false,
        )?;
        Ok(out)
    }

    fn update_object_location(
        &self,
        blob_id: BlobId,
        expected_gen: LocationGeneration,
        new_location: PhysicalLocation,
    ) -> FsResult<ObjectRecord> {
        let mut g = self.inner.lock();
        let rec = g.state.objects.get_mut(&blob_id).ok_or(FsError::NotFound)?;
        if rec.location.location_gen != expected_gen {
            return Err(FsError::Conflict("location_gen mismatch".into()));
        }
        rec.location = new_location.clone();
        let out = rec.clone();
        self.append_wal(
            &mut g,
            WalOp::UpdateObjectLocation {
                blob_id,
                expected_gen,
                new_location,
            },
            true,
        )?;
        Ok(out)
    }

    fn collect_retention_roots(
        &self,
        pinned_inodes: &[InodeId],
        pinned_blobs: &[BlobId],
    ) -> FsResult<RetentionRoots> {
        Ok(self
            .inner
            .lock()
            .state
            .collect_retention_roots(pinned_inodes, pinned_blobs))
    }

    fn capture_active_view(&self, branch: BranchId) -> FsResult<u64> {
        let mut g = self.inner.lock();
        let b = g.state.branches.get(&branch).ok_or(FsError::NotFound)?.clone();
        let id = g.state.next_view_id;
        g.state.next_view_id += 1;
        g.state.ephemeral_views.insert(
            id,
            EphemeralView {
                branch_id: branch,
                active_rev: b.meta.active_rev,
                inodes: b.inodes,
                dentries: b.dentries,
            },
        );
        Ok(id)
    }

    fn restore_active_view(&self, branch: BranchId, view_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        let view = g
            .state
            .ephemeral_views
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if view.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view belongs to different branch".into(),
            ));
        }
        let b = g.state.branches.get_mut(&branch).ok_or(FsError::NotFound)?;
        b.inodes = view.inodes;
        b.dentries = view.dentries;
        b.meta.active_rev += 1;
        Ok(())
    }

    fn drop_active_view(&self, view_id: u64) -> FsResult<()> {
        self.inner.lock().state.ephemeral_views.remove(&view_id);
        Ok(())
    }

    fn promote_active_view(
        &self,
        branch: BranchId,
        view_id: u64,
        name: String,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let mut g = self.inner.lock();
        let view = g
            .state
            .ephemeral_views
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if view.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view belongs to different branch".into(),
            ));
        }
        let vol_id = g
            .state
            .branches
            .get(&branch)
            .ok_or(FsError::NotFound)?
            .meta
            .volume_id;
        let commit_id = CommitId(g.state.alloc_id(1));
        let lineage_id = LogicalLineageId(g.state.alloc_id(1));
        let head = g.state.branches.get(&branch).unwrap().meta.head_commit;
        let commit_node = CommitNode {
            id: commit_id,
            volume_id: vol_id,
            branch_id: branch,
            parents: vec![head],
            lineage_id,
            active_rev: view.active_rev,
            message: Some(format!("promoted:{name}")),
            created_ns: now_ns,
        };
        let mut inodes_vec = Vec::new();
        view.inodes
            .iter_all(|k, v| inodes_vec.push((*k, v.clone())));
        let mut dentries_vec = Vec::new();
        view.dentries
            .iter_all(|k, v| dentries_vec.push((k.clone(), *v)));
        g.state.commits.insert(
            commit_id,
            CommitTreeSnapshot {
                node: commit_node.clone(),
                inodes: view.inodes,
                dentries: view.dentries,
            },
        );
        let snap_id = SnapshotId(g.state.alloc_id(1));
        let snap = SnapshotMeta {
            id: snap_id,
            volume_id: vol_id,
            origin_branch: branch,
            commit_id,
            name,
            durable: true,
            created_ns: now_ns,
        };
        g.state.snapshots.insert(snap_id, snap.clone());
        self.append_wal(
            &mut g,
            WalOp::PromoteView {
                branch_id: branch,
                commit_node,
                inodes: inodes_vec,
                dentries: dentries_vec,
                snap: snap.clone(),
            },
            true,
        )?;
        g.state.mark_all_durable();
        Ok(snap)
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        let mut g = self.inner.lock();
        let base = g.state.alloc_id(count);
        self.append_wal(&mut g, WalOp::AllocIds(count), false)?;
        Ok(base)
    }

    fn memory_stats(&self) -> MetadataMemoryStats {
        let g = self.inner.lock();
        let mut stats = g.state.memory_stats();
        stats.wal_pending_bytes = g.wal_pending_bytes;
        stats
    }

    fn durable_revision(&self) -> u64 {
        self.inner.lock().state.durable_rev
    }

    fn active_revision(&self, branch: BranchId) -> FsResult<u64> {
        self.inner
            .lock()
            .state
            .branches
            .get(&branch)
            .map(|b| b.meta.active_rev)
            .ok_or(FsError::NotFound)
    }

    fn verify_integrity(&self) -> FsResult<Vec<String>> {
        self.inner.lock().state.verify_integrity()
    }

    fn list_volumes(&self) -> FsResult<Vec<VolumeId>> {
        Ok(self.inner.lock().state.list_volumes())
    }

    fn list_commits(&self, volume: VolumeId) -> FsResult<Vec<CommitNode>> {
        Ok(self.inner.lock().state.list_commits(volume))
    }

    fn list_sync_anchors(&self, volume: VolumeId) -> FsResult<Vec<SyncAnchor>> {
        Ok(self.inner.lock().state.list_sync_anchors(volume))
    }

    fn publish_restored_commit(
        &self,
        volume: VolumeId,
        branch: BranchId,
        parents: Vec<CommitId>,
        lineage_id: LogicalLineageId,
        message: Option<String>,
        created_ns: u64,
    ) -> FsResult<CommitNode> {
        let mut g = self.inner.lock();
        let b_vol = g
            .state
            .branches
            .get(&branch)
            .ok_or(FsError::NotFound)?
            .meta
            .volume_id;
        if b_vol != volume {
            return Err(FsError::InvalidArgument(
                "branch belongs to different volume".into(),
            ));
        }
        let node = g.state.publish_commit_with_lineage(
            branch,
            Some(parents.clone()),
            Some(lineage_id),
            message.clone(),
            ChangeSummary::default(),
            created_ns,
        )?;
        self.append_wal(
            &mut g,
            WalOp::PublishRestoredCommit {
                volume_id: volume,
                branch_id: branch,
                parents,
                lineage_id,
                message,
                created_ns,
            },
            self.durability == DurabilityMode::Durable,
        )?;
        Ok(node)
    }

    fn publish_merge_commit(
        &self,
        volume: VolumeId,
        branch: BranchId,
        parents: Vec<CommitId>,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let mut g = self.inner.lock();
        let node = g.state.publish_merge_commit(
            volume,
            branch,
            parents.clone(),
            message.clone(),
            summary.clone(),
            now_ns,
        )?;
        self.append_wal(
            &mut g,
            WalOp::PublishMergeCommit {
                volume_id: volume,
                branch_id: branch,
                parents,
                message,
                summary,
                now_ns,
            },
            self.durability == DurabilityMode::Durable,
        )?;
        Ok(node)
    }

    fn put_merge_session(&self, session: StagedMergeSession) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.put_merge_session(session.clone());
        self.append_wal(
            &mut g,
            WalOp::PutMergeSession(session),
            self.durability == DurabilityMode::Durable,
        )
    }

    fn get_merge_session(&self, session_id: MergeSessionId) -> FsResult<Option<StagedMergeSession>> {
        Ok(self.inner.lock().state.get_merge_session(session_id))
    }

    fn list_merge_sessions(&self, branch: Option<BranchId>) -> FsResult<Vec<StagedMergeSession>> {
        Ok(self.inner.lock().state.list_merge_sessions(branch))
    }

    fn delete_merge_session(&self, session_id: MergeSessionId) -> FsResult<bool> {
        let mut g = self.inner.lock();
        let existed = g.state.delete_merge_session(session_id);
        if existed {
            self.append_wal(
                &mut g,
                WalOp::DeleteMergeSession(session_id),
                self.durability == DurabilityMode::Durable,
            )?;
        }
        Ok(existed)
    }

    fn export_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        self.inner.lock().state.export_commit_tree(commit)
    }

    fn import_commit_snapshot(&self, export: CommitTreeExport) -> FsResult<()> {
        let mut g = self.inner.lock();
        let already = g.state.commits.contains_key(&export.node.id);
        g.state.import_commit_snapshot(export.clone())?;
        if !already {
            self.append_wal(
                &mut g,
                WalOp::ImportCommitSnapshot(export),
                self.durability == DurabilityMode::Durable,
            )?;
        }
        Ok(())
    }

    fn advance_branch_head_checked(
        &self,
        branch: BranchId,
        expected_head: CommitId,
        expected_epoch: BranchEpoch,
        new_head: CommitId,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g.state.advance_branch_head_checked(
            branch,
            expected_head,
            expected_epoch,
            new_head,
            summary.clone(),
            now_ns,
        )?;
        self.append_wal(
            &mut g,
            WalOp::AdvanceBranchHeadChecked {
                branch_id: branch,
                expected_head,
                expected_epoch,
                new_head,
                summary,
                now_ns,
            },
            self.durability == DurabilityMode::Durable,
        )?;
        Ok(meta)
    }
}
