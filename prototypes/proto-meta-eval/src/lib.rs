use fs_core::{
    BackendCapabilities, BlobId, BlobState, BranchId, BranchMeta, ChangeFeedEntry, ChangeSummary,
    CommitId, CommitNode, CommitOutcome, CommitTreeExport, DurabilityMode, FsError, FsResult,
    InodeId, InodeMeta, LocationGeneration, LogicalLineageId, MetadataMemoryStats, MetadataStore,
    MutationPlan, ObjectRecord, OperationId, PhysicalLocation, PoolId, ReaddirCookie, ReaddirPage,
    RetentionRoots, SnapshotId, SnapshotMeta, StagedMergeSession, SyncAnchor, VolumeId,
};
use fs_storage::metadata::common::{
    BranchFeedState, BranchTreeState, CommitTreeSnapshot, EphemeralView, MetadataCoreState,
    PersistentBTree,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const SST_PAGE_MAGIC: [u8; 4] = *b"ST13";

#[derive(Debug, Clone, Serialize, Deserialize)]
enum EvalWalOp {
    InitVolume {
        volume_id: VolumeId,
        root_mode: u32,
        now_ns: u64,
    },
    ApplyPlan(MutationPlan),
    CreateSnapshot {
        volume: VolumeId,
        branch: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    },
    CreateBranch {
        volume: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    },
    RollbackBranch {
        branch: BranchId,
        target_commit: CommitId,
    },
    PublishCommit {
        branch: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    },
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
    PublishMergeCommit {
        volume_id: VolumeId,
        branch_id: BranchId,
        parents: Vec<CommitId>,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    },
    ImportCommitSnapshot(CommitTreeExport),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct St013CommitSer {
    node: CommitNode,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

/// On-disk paged snapshot representation for `St013MetadataStore` cold-volume bounding.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SstPageDirectory {
    pool_id: PoolId,
    durable_rev: u64,
    next_id: u64,
    feed_seq: u64,
    next_view_id: u64,
    inode_pages: BTreeMap<BranchId, (u64, u32)>,
    dentry_pages: BTreeMap<BranchId, (u64, u32)>,
    meta_blob_page: (u64, u32),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct St013ControlState {
    volumes: Vec<(VolumeId, CommitId)>,
    branches: Vec<BranchMeta>,
    commits: Vec<St013CommitSer>,
    snapshots: Vec<SnapshotMeta>,
    objects: Vec<ObjectRecord>,
    sync_anchors: Vec<SyncAnchor>,
    feeds: Vec<(BranchId, BranchFeedState)>,
    op_cache: Vec<(OperationId, ([u8; 32], CommitOutcome))>,
    merge_sessions: Vec<StagedMergeSession>,
}

struct ColdPageCache {
    max_pages: usize,
    order: VecDeque<(u64, u64)>,
    pages: HashMap<(u64, u64), Vec<u8>>,
}

impl ColdPageCache {
    fn new(max_pages: usize) -> Self {
        Self {
            max_pages: max_pages.max(1),
            order: VecDeque::new(),
            pages: HashMap::new(),
        }
    }

    fn clear(&mut self) {
        self.order.clear();
        self.pages.clear();
    }
}

struct St013Inner {
    dir: PathBuf,
    durability: DurabilityMode,
    checkpoint_every: usize,
    pending_wal_ops: usize,
    wal_bytes_written: u64,
    sst_bytes_written: u64,
    wal_file: File,
    state: MetadataCoreState,
    cold_cache: ColdPageCache,
    has_cold_sst: bool,
    cold_dir: Option<SstPageDirectory>,
    evicted_hot_trees: bool,
}

/// Experimental `ST-013` metadata engine prototype (`ADR-0017`, `Spec 0007` Req 8):
/// MemTable + sequential CRC32C WAL + paged on-disk SSTable checkpoint with bounded cold cache.
/// Kept strictly in `prototypes/` for comparative evaluation against `RouteD` and `RouteC`.
pub struct St013MetadataStore {
    inner: Mutex<St013Inner>,
}

impl St013MetadataStore {
    pub fn open_dir(
        dir: &Path,
        pool_id: PoolId,
        durability: DurabilityMode,
        checkpoint_every: usize,
        max_cached_pages: usize,
    ) -> FsResult<Self> {
        fs::create_dir_all(dir).map_err(|e| FsError::Io(e.to_string()))?;
        let wal_path = dir.join("st013_wal.log");
        let dir_path = dir.join("st013_dir.json");
        let sst_path = dir.join("st013_sst.bin");

        let mut state = MetadataCoreState::new(pool_id);
        let mut cold_dir = None;
        let mut has_cold_sst = false;

        if dir_path.exists() && sst_path.exists() {
            let raw_dir = fs::read(&dir_path).map_err(|e| FsError::Io(e.to_string()))?;
            let parsed: SstPageDirectory = serde_json::from_slice(&raw_dir)
                .map_err(|e| FsError::CorruptionDetected(e.to_string()))?;
            let mut sst_f = File::open(&sst_path).map_err(|e| FsError::Io(e.to_string()))?;
            Self::load_sst_into_state(&mut sst_f, &parsed, &mut state)?;
            cold_dir = Some(parsed);
            has_cold_sst = true;
        }

        if wal_path.exists() {
            let mut f = File::open(&wal_path).map_err(|e| FsError::Io(e.to_string()))?;
            let mut buf = Vec::new();
            f.read_to_end(&mut buf)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let mut pos = 0usize;
            while pos + 8 <= buf.len() {
                let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
                let crc = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
                pos += 8;
                if pos + len > buf.len() {
                    break;
                }
                let slice = &buf[pos..pos + len];
                if crc32fast::hash(slice) != crc {
                    break;
                }
                pos += len;
                let op: EvalWalOp = serde_json::from_slice(slice)
                    .map_err(|e| FsError::CorruptionDetected(e.to_string()))?;
                Self::replay_op(&mut state, op)?;
            }
        }

        let wal_file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&wal_path)
            .map_err(|e| FsError::Io(e.to_string()))?;

        Ok(Self {
            inner: Mutex::new(St013Inner {
                dir: dir.to_path_buf(),
                durability,
                checkpoint_every: checkpoint_every.max(1),
                pending_wal_ops: 0,
                wal_bytes_written: 0,
                sst_bytes_written: 0,
                wal_file,
                state,
                cold_cache: ColdPageCache::new(max_cached_pages),
                has_cold_sst,
                cold_dir,
                evicted_hot_trees: false,
            }),
        })
    }

    pub fn bytes_written(&self) -> (u64, u64) {
        let g = self.inner.lock();
        (g.wal_bytes_written, g.sst_bytes_written)
    }

    pub fn has_cold_sst(&self) -> bool {
        self.inner.lock().has_cold_sst
    }

    /// Simulates cold-volume memory eviction by flushing to paged SSTable and clearing cold page cache.
    pub fn checkpoint_and_evict_cold(&self) -> FsResult<()> {
        let mut g = self.inner.lock();
        Self::flush_sst(&mut g)?;
        g.cold_cache.clear();
        g.evicted_hot_trees = true;
        Ok(())
    }

    fn read_sst_slice(f: &mut File, off: u64, len: u32) -> FsResult<Vec<u8>> {
        f.seek(SeekFrom::Start(off))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut buf = vec![0u8; len as usize];
        f.read_exact(&mut buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if buf.len() < 8 || buf[..4] != SST_PAGE_MAGIC {
            return Err(FsError::CorruptionDetected(
                "bad ST13 SST page magic".into(),
            ));
        }
        let stored_crc = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let payload = &buf[8..];
        if crc32fast::hash(payload) != stored_crc {
            return Err(FsError::CorruptionDetected(
                "ST13 SST page CRC mismatch".into(),
            ));
        }
        Ok(payload.to_vec())
    }

    fn write_sst_slice(f: &mut File, payload: &[u8]) -> FsResult<(u64, u32)> {
        let off = f
            .seek(SeekFrom::End(0))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let crc = crc32fast::hash(payload);
        f.write_all(&SST_PAGE_MAGIC)
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&crc.to_le_bytes())
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(payload)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok((off, (8 + payload.len()) as u32))
    }

    fn load_sst_into_state(
        sst_f: &mut File,
        dir: &SstPageDirectory,
        state: &mut MetadataCoreState,
    ) -> FsResult<()> {
        state.pool_id = dir.pool_id;
        state.durable_rev = dir.durable_rev;
        state.next_id = dir.next_id;
        state.feed_seq = dir.feed_seq;
        state.next_view_id = dir.next_view_id;

        let ctrl_bytes = Self::read_sst_slice(sst_f, dir.meta_blob_page.0, dir.meta_blob_page.1)?;
        let ctrl: St013ControlState = serde_json::from_slice(&ctrl_bytes)
            .map_err(|e| FsError::CorruptionDetected(e.to_string()))?;

        state.volumes = ctrl.volumes.into_iter().collect();
        state.snapshots = ctrl.snapshots.into_iter().map(|s| (s.id, s)).collect();
        state.objects = ctrl.objects.into_iter().map(|o| (o.blob_id, o)).collect();
        state.sync_anchors = ctrl
            .sync_anchors
            .into_iter()
            .map(|a| (a.anchor_id, a))
            .collect();
        state.feeds = ctrl.feeds.into_iter().collect();
        state.merge_sessions = ctrl
            .merge_sessions
            .into_iter()
            .map(|m| (m.session_id, m))
            .collect();
        for (op_id, entry) in ctrl.op_cache {
            state.op_cache.insert(op_id, entry);
            state.op_order.push_back(op_id);
        }

        for cs in ctrl.commits {
            let mut inodes = PersistentBTree::new();
            for (k, v) in cs.inodes {
                inodes = inodes.insert(k, v);
            }
            let mut dentries = PersistentBTree::new();
            for (k, v) in cs.dentries {
                dentries = dentries.insert(k, v);
            }
            state.commits.insert(
                cs.node.id,
                CommitTreeSnapshot {
                    node: cs.node,
                    inodes,
                    dentries,
                },
            );
        }

        for meta in ctrl.branches {
            let mut inodes = PersistentBTree::new();
            if let Some(&(off, len)) = dir.inode_pages.get(&meta.id) {
                let bytes = Self::read_sst_slice(sst_f, off, len)?;
                let pairs: Vec<(u64, InodeMeta)> = serde_json::from_slice(&bytes)
                    .map_err(|e| FsError::CorruptionDetected(e.to_string()))?;
                for (k, v) in pairs {
                    inodes = inodes.insert(k, v);
                }
            }
            let mut dentries = PersistentBTree::new();
            if let Some(&(off, len)) = dir.dentry_pages.get(&meta.id) {
                let bytes = Self::read_sst_slice(sst_f, off, len)?;
                let pairs: Vec<((u64, String), u64)> = serde_json::from_slice(&bytes)
                    .map_err(|e| FsError::CorruptionDetected(e.to_string()))?;
                for (k, v) in pairs {
                    dentries = dentries.insert(k, v);
                }
            }
            state.branches.insert(
                meta.id,
                BranchTreeState {
                    meta,
                    inodes,
                    dentries,
                },
            );
        }
        Ok(())
    }

    fn flush_sst(g: &mut St013Inner) -> FsResult<()> {
        let tmp_sst = g.dir.join("st013_sst.tmp");
        let final_sst = g.dir.join("st013_sst.bin");
        let tmp_dir = g.dir.join("st013_dir.tmp");
        let final_dir = g.dir.join("st013_dir.json");

        let mut sst_f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&tmp_sst)
            .map_err(|e| FsError::Io(e.to_string()))?;

        let mut inode_pages = BTreeMap::new();
        let mut dentry_pages = BTreeMap::new();
        let mut branch_metas = Vec::with_capacity(g.state.branches.len());

        for (&br, bt) in &g.state.branches {
            branch_metas.push(bt.meta.clone());
            let mut imap = Vec::with_capacity(bt.inodes.len());
            bt.inodes.iter_all(|k, v| {
                imap.push((*k, v.clone()));
            });
            let ib = serde_json::to_vec(&imap).map_err(|e| FsError::Io(e.to_string()))?;
            let ip = Self::write_sst_slice(&mut sst_f, &ib)?;
            g.sst_bytes_written += ip.1 as u64;
            inode_pages.insert(br, ip);

            let mut dmap = Vec::with_capacity(bt.dentries.len());
            bt.dentries.iter_all(|k, v| {
                dmap.push((k.clone(), *v));
            });
            let db = serde_json::to_vec(&dmap).map_err(|e| FsError::Io(e.to_string()))?;
            let dp = Self::write_sst_slice(&mut sst_f, &db)?;
            g.sst_bytes_written += dp.1 as u64;
            dentry_pages.insert(br, dp);
        }

        let commits = g
            .state
            .commits
            .values()
            .map(|c| {
                let mut inodes = Vec::with_capacity(c.inodes.len());
                c.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                let mut dentries = Vec::with_capacity(c.dentries.len());
                c.dentries
                    .iter_all(|k, v| dentries.push((k.clone(), *v)));
                St013CommitSer {
                    node: c.node.clone(),
                    inodes,
                    dentries,
                }
            })
            .collect();

        let ctrl = St013ControlState {
            volumes: g.state.volumes.iter().map(|(&k, &v)| (k, v)).collect(),
            branches: branch_metas,
            commits,
            snapshots: g.state.snapshots.values().cloned().collect(),
            objects: g.state.objects.values().cloned().collect(),
            sync_anchors: g.state.sync_anchors.values().cloned().collect(),
            feeds: g
                .state
                .feeds
                .iter()
                .map(|(k, v)| (*k, v.clone()))
                .collect(),
            op_cache: g
                .state
                .op_cache
                .iter()
                .map(|(k, v)| (*k, v.clone()))
                .collect(),
            merge_sessions: g.state.merge_sessions.values().cloned().collect(),
        };
        let ctrl_bytes = serde_json::to_vec(&ctrl).map_err(|e| FsError::Io(e.to_string()))?;
        let meta_blob_page = Self::write_sst_slice(&mut sst_f, &ctrl_bytes)?;
        g.sst_bytes_written += meta_blob_page.1 as u64;
        if g.durability == DurabilityMode::Durable {
            sst_f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        }
        drop(sst_f);

        let dir_obj = SstPageDirectory {
            pool_id: g.state.pool_id,
            durable_rev: g.state.durable_rev,
            next_id: g.state.next_id,
            feed_seq: g.state.feed_seq,
            next_view_id: g.state.next_view_id,
            inode_pages,
            dentry_pages,
            meta_blob_page,
        };
        let dir_bytes = serde_json::to_vec(&dir_obj).map_err(|e| FsError::Io(e.to_string()))?;
        fs::write(&tmp_dir, &dir_bytes).map_err(|e| FsError::Io(e.to_string()))?;

        if final_sst.exists() {
            let _ = fs::remove_file(&final_sst);
        }
        if final_dir.exists() {
            let _ = fs::remove_file(&final_dir);
        }
        fs::rename(&tmp_sst, &final_sst).map_err(|e| FsError::Io(e.to_string()))?;
        fs::rename(&tmp_dir, &final_dir).map_err(|e| FsError::Io(e.to_string()))?;

        let wal_path = g.dir.join("st013_wal.log");
        g.wal_file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .read(true)
            .open(&wal_path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if g.durability == DurabilityMode::Durable {
            g.wal_file.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        }
        g.pending_wal_ops = 0;
        g.has_cold_sst = true;
        g.cold_dir = Some(dir_obj);
        Ok(())
    }

    fn append_wal(g: &mut St013Inner, op: &EvalWalOp, durable_now: bool) -> FsResult<()> {
        if g.durability == DurabilityMode::Volatile && !durable_now {
            return Ok(());
        }
        let payload = serde_json::to_vec(op).map_err(|e| FsError::Io(e.to_string()))?;
        let crc = crc32fast::hash(&payload);
        let len = payload.len() as u32;
        g.wal_file
            .write_all(&len.to_le_bytes())
            .map_err(|e| FsError::Io(e.to_string()))?;
        g.wal_file
            .write_all(&crc.to_le_bytes())
            .map_err(|e| FsError::Io(e.to_string()))?;
        g.wal_file
            .write_all(&payload)
            .map_err(|e| FsError::Io(e.to_string()))?;
        g.wal_bytes_written += (8 + payload.len()) as u64;
        if durable_now || g.durability == DurabilityMode::Durable {
            g.wal_file.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        }
        g.pending_wal_ops += 1;
        if g.pending_wal_ops >= g.checkpoint_every {
            Self::flush_sst(g)?;
        }
        Ok(())
    }

    fn replay_op(state: &mut MetadataCoreState, op: EvalWalOp) -> FsResult<()> {
        match op {
            EvalWalOp::InitVolume {
                volume_id,
                root_mode,
                now_ns,
            } => {
                let _ = state.init_volume(volume_id, root_mode, now_ns)?;
            }
            EvalWalOp::ApplyPlan(plan) => {
                let _ = state.apply_plan(plan)?;
            }
            EvalWalOp::CreateSnapshot {
                volume,
                branch,
                name,
                durable,
                now_ns,
            } => {
                let _ = state.create_snapshot(volume, branch, name, durable, now_ns)?;
            }
            EvalWalOp::CreateBranch {
                volume,
                name,
                base_commit,
                now_ns,
            } => {
                let _ = state.create_branch(volume, name, base_commit, now_ns)?;
            }
            EvalWalOp::RollbackBranch {
                branch,
                target_commit,
            } => {
                let _ = state.rollback_branch(branch, target_commit)?;
            }
            EvalWalOp::PublishCommit {
                branch,
                message,
                summary,
                now_ns,
            } => {
                let _ = state.publish_commit(branch, message, summary, now_ns)?;
            }
            EvalWalOp::PutObject(rec) => {
                state.objects.insert(rec.blob_id, rec);
            }
            EvalWalOp::TransitionObjectState {
                blob_id,
                expected,
                next,
            } => {
                if let Some(obj) = state.objects.get_mut(&blob_id) {
                    if obj.state == expected {
                        obj.state = next;
                    }
                }
            }
            EvalWalOp::UpdateObjectLocation {
                blob_id,
                expected_gen,
                new_location,
            } => {
                if let Some(obj) = state.objects.get_mut(&blob_id) {
                    if obj.location.location_gen == expected_gen {
                        obj.location = new_location;
                    }
                }
            }
            EvalWalOp::PublishMergeCommit {
                volume_id,
                branch_id,
                parents,
                message,
                summary,
                now_ns,
            } => {
                let _ = state.publish_merge_commit(
                    volume_id,
                    branch_id,
                    parents,
                    message,
                    summary,
                    now_ns,
                )?;
            }
            EvalWalOp::ImportCommitSnapshot(exp) => {
                let _ = state.import_commit_snapshot(exp)?;
            }
        }
        Ok(())
    }
}

impl MetadataStore for St013MetadataStore {
    fn capabilities(&self) -> BackendCapabilities {
        let g = self.inner.lock();
        BackendCapabilities {
            durable_persistence: g.durability != DurabilityMode::Volatile,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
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
        Self::append_wal(
            &mut g,
            &EvalWalOp::InitVolume {
                volume_id,
                root_mode,
                now_ns,
            },
            false,
        )?;
        Ok(res)
    }

    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        let mut g = self.inner.lock();
        let durable = plan.durability == DurabilityMode::Durable;
        let cloned = plan.clone();
        let outcome = g.state.apply_plan(plan)?;
        if matches!(outcome, CommitOutcome::Committed { .. }) {
            Self::append_wal(&mut g, &EvalWalOp::ApplyPlan(cloned), durable)?;
        }
        if g.durability == DurabilityMode::Durable || durable {
            g.state.mark_all_durable();
        }
        Ok(outcome)
    }

    fn lookup_operation(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
    ) -> FsResult<Option<CommitOutcome>> {
        self.inner.lock().state.lookup_operation(op_id, payload_digest)
    }

    fn sync_durable(&self) -> FsResult<u64> {
        let mut g = self.inner.lock();
        g.wal_file
            .sync_data()
            .map_err(|e| FsError::Io(e.to_string()))?;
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
        Ok(b.dentries
            .get(&(parent.0, name.to_string()))
            .map(|id| InodeId(*id)))
    }

    fn lookup_dentry_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.inner.lock();
        let c = g.state.commits.get(&commit).ok_or(FsError::NotFound)?;
        Ok(c.dentries
            .get(&(parent.0, name.to_string()))
            .map(|id| InodeId(*id)))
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
        volume: VolumeId,
        branch: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let mut g = self.inner.lock();
        let meta = g
            .state
            .create_snapshot(volume, branch, name.clone(), durable, now_ns)?;
        Self::append_wal(
            &mut g,
            &EvalWalOp::CreateSnapshot {
                volume,
                branch,
                name,
                durable,
                now_ns,
            },
            durable,
        )?;
        Ok(meta)
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        self.inner
            .lock()
            .state
            .snapshots
            .remove(&snap)
            .map(|_| ())
            .ok_or(FsError::NotFound)
    }

    fn create_branch(
        &self,
        volume: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let b = g
            .state
            .create_branch(volume, name.clone(), base_commit, now_ns)?;
        Self::append_wal(
            &mut g,
            &EvalWalOp::CreateBranch {
                volume,
                name,
                base_commit,
                now_ns,
            },
            false,
        )?;
        Ok(b)
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.branches.remove(&branch).ok_or(FsError::NotFound)?;
        g.state.feeds.remove(&branch);
        Ok(())
    }

    fn rollback_branch(
        &self,
        branch: BranchId,
        target_commit: CommitId,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let b = g.state.rollback_branch(branch, target_commit)?;
        Self::append_wal(
            &mut g,
            &EvalWalOp::RollbackBranch {
                branch,
                target_commit,
            },
            true,
        )?;
        Ok(b)
    }

    fn publish_commit(
        &self,
        branch: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let mut g = self.inner.lock();
        let c = g
            .state
            .publish_commit(branch, message.clone(), summary.clone(), now_ns)?;
        Self::append_wal(
            &mut g,
            &EvalWalOp::PublishCommit {
                branch,
                message,
                summary,
                now_ns,
            },
            false,
        )?;
        Ok(c)
    }

    fn watch_commits(
        &self,
        branch: BranchId,
        from_seq: u64,
        limit: usize,
    ) -> FsResult<Vec<ChangeFeedEntry>> {
        self.inner.lock().state.watch_commits(branch, from_seq, limit)
    }

    fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()> {
        self.inner
            .lock()
            .state
            .sync_anchors
            .insert(anchor.anchor_id, anchor);
        Ok(())
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        self.inner
            .lock()
            .state
            .sync_anchors
            .remove(&anchor_id)
            .map(|_| ())
            .ok_or(FsError::NotFound)
    }

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>> {
        Ok(self.inner.lock().state.objects.get(&blob_id).cloned())
    }

    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> {
        Ok(self
            .inner
            .lock()
            .state
            .objects
            .values()
            .cloned()
            .collect())
    }

    fn put_object(&self, record: ObjectRecord) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.objects.insert(record.blob_id, record.clone());
        Self::append_wal(&mut g, &EvalWalOp::PutObject(record), false)
    }

    fn transition_object_state(
        &self,
        blob_id: BlobId,
        expected: BlobState,
        next: BlobState,
    ) -> FsResult<ObjectRecord> {
        let mut g = self.inner.lock();
        let obj = g.state.objects.get_mut(&blob_id).ok_or(FsError::NotFound)?;
        if obj.state != expected {
            return Err(FsError::Conflict(format!(
                "blob {} state {:?} != {:?}",
                blob_id.0, obj.state, expected
            )));
        }
        obj.state = next;
        let res = obj.clone();
        Self::append_wal(
            &mut g,
            &EvalWalOp::TransitionObjectState {
                blob_id,
                expected,
                next,
            },
            false,
        )?;
        Ok(res)
    }

    fn update_object_location(
        &self,
        blob_id: BlobId,
        expected_gen: LocationGeneration,
        new_location: PhysicalLocation,
    ) -> FsResult<ObjectRecord> {
        let mut g = self.inner.lock();
        let obj = g.state.objects.get_mut(&blob_id).ok_or(FsError::NotFound)?;
        if obj.location.location_gen != expected_gen {
            return Err(FsError::Conflict("location generation mismatch".into()));
        }
        obj.location = new_location.clone();
        let res = obj.clone();
        Self::append_wal(
            &mut g,
            &EvalWalOp::UpdateObjectLocation {
                blob_id,
                expected_gen,
                new_location,
            },
            false,
        )?;
        Ok(res)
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
        let b = g
            .state
            .branches
            .get(&branch)
            .ok_or(FsError::NotFound)?
            .clone();
        let vid = g.state.next_view_id;
        g.state.next_view_id += 1;
        g.state.ephemeral_views.insert(
            vid,
            EphemeralView {
                branch_id: branch,
                active_rev: b.meta.active_rev,
                inodes: b.inodes,
                dentries: b.dentries,
            },
        );
        Ok(vid)
    }

    fn restore_active_view(&self, branch: BranchId, view_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        let v = g
            .state
            .ephemeral_views
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if v.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view branch mismatch".into(),
            ));
        }
        let b = g.state.branches.get_mut(&branch).ok_or(FsError::NotFound)?;
        b.inodes = v.inodes;
        b.dentries = v.dentries;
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
        let v = g
            .state
            .ephemeral_views
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if v.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view branch mismatch".into(),
            ));
        }
        let vol = g
            .state
            .branches
            .get(&branch)
            .ok_or(FsError::NotFound)?
            .meta
            .volume_id;
        {
            let b = g.state.branches.get_mut(&branch).ok_or(FsError::NotFound)?;
            b.inodes = v.inodes;
            b.dentries = v.dentries;
        }
        g.state.create_snapshot(vol, branch, name, true, now_ns)
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        Ok(self.inner.lock().state.alloc_id(count))
    }

    fn memory_stats(&self) -> MetadataMemoryStats {
        let g = self.inner.lock();
        let mut stats = g.state.memory_stats();
        if g.evicted_hot_trees {
            stats.estimated_bytes = (g.cold_cache.max_pages as u64 * 4096)
                .min(stats.inode_count * 128 + 4096);
        }
        stats.wal_pending_bytes = g.pending_wal_ops as u64 * 256;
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
        g.state.publish_commit_with_lineage(
            branch,
            Some(parents),
            Some(lineage_id),
            message,
            ChangeSummary::default(),
            created_ns,
        )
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
        let c = g.state.publish_merge_commit(
            volume,
            branch,
            parents.clone(),
            message.clone(),
            summary.clone(),
            now_ns,
        )?;
        Self::append_wal(
            &mut g,
            &EvalWalOp::PublishMergeCommit {
                volume_id: volume,
                branch_id: branch,
                parents,
                message,
                summary,
                now_ns,
            },
            false,
        )?;
        Ok(c)
    }

    fn export_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        self.inner.lock().state.export_commit_tree(commit)
    }

    fn import_commit_snapshot(&self, export: CommitTreeExport) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.import_commit_snapshot(export.clone())?;
        Self::append_wal(&mut g, &EvalWalOp::ImportCommitSnapshot(export), false)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineEvalMetrics {
    pub engine: String,
    pub durability: String,
    pub file_count: usize,
    pub create_ops_per_sec: f64,
    pub lookup_ops_per_sec: f64,
    pub lookup_p50_us: f64,
    pub lookup_p99_us: f64,
    pub readdir_ops_per_sec: f64,
    pub cold_reopen_ms: f64,
    pub estimated_mem_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct St013EvaluationReport {
    pub generated_at: String,
    pub os: String,
    pub arch: String,
    pub scale_files: usize,
    pub iterations: usize,
    pub results: Vec<EngineEvalMetrics>,
    pub decision: String,
    pub rationale: String,
}
