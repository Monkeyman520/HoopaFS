use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobState, BlobStore, BranchId, BranchMeta, ChangeFeedEntry,
    ChangeSummary, CommitId, CommitNode, CommitOutcome, CURRENT_FORMAT_VERSION, DurabilityDevice,
    DurabilityMode, FormatHeader, FsError, FsResult, InodeId, InodeMeta,
    LocationGeneration, LogicalLineageId, MAGIC_DUAL, MetadataMemoryStats, MetadataStore,
    MutationPlan, ObjectRecord, OperationId, PhysicalLocation, PoolCapacityStats, PoolId,
    PoolReservesConfig, ReaddirCookie, ReaddirPage, ReserveClass, RetentionRoots, SnapshotId,
    SnapshotMeta, SyncAnchor, VolumeId,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::lock::PoolLock;
use crate::metadata::common::{
    BranchFeedState, BranchTreeState, CommitTreeSnapshot, EphemeralView, MetadataCoreState,
    PersistentBTree,
};

const SB_SLOT_0_OFF: u64 = 0;
const SB_SLOT_1_OFF: u64 = 4096;
const META_SLOT_0_OFF: u64 = 8192;
const META_SLOT_1_OFF: u64 = 2 * 1024 * 1024;
const META_SLOT_MAX_LEN: u64 = META_SLOT_1_OFF - META_SLOT_0_OFF;
const DATA_REGION_OFFSET: u64 = 4 * 1024 * 1024;
const FILE_IMAGE: u64 = 1;

/// Single-file host DurabilityDevice wrapping one `work.img` file.
struct SingleFileDevice {
    file: Mutex<File>,
}

impl SingleFileDevice {
    fn open(path: &Path) -> FsResult<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self {
            file: Mutex::new(file),
        })
    }
}

impl DurabilityDevice for SingleFileDevice {
    fn write_at(
        &self,
        _file_id: u64,
        offset: u64,
        data: &[u8],
        _reserve: ReserveClass,
    ) -> FsResult<()> {
        let mut f = self.file.lock();
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))
    }

    fn append(&self, _file_id: u64, data: &[u8], _reserve: ReserveClass) -> FsResult<u64> {
        let mut f = self.file.lock();
        let off = f
            .seek(SeekFrom::End(0))
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(off)
    }

    fn read_at(&self, _file_id: u64, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let mut f = self.file.lock();
        let total = f.metadata().map_err(|e| FsError::Io(e.to_string()))?.len();
        if offset >= total {
            return Ok(Vec::new());
        }
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let avail = (total - offset).min(len as u64) as usize;
        let mut buf = vec![0u8; avail];
        f.read_exact(&mut buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(buf)
    }

    fn sync_data(&self, _file_id: u64) -> FsResult<()> {
        self.file
            .lock()
            .sync_data()
            .map_err(|e| FsError::Io(e.to_string()))
    }

    fn sync_all(&self) -> FsResult<()> {
        self.file
            .lock()
            .sync_data()
            .map_err(|e| FsError::Io(e.to_string()))
    }

    fn file_len(&self, _file_id: u64) -> FsResult<u64> {
        Ok(self
            .file
            .lock()
            .metadata()
            .map_err(|e| FsError::Io(e.to_string()))?
            .len())
    }

    fn remove_file(&self, _file_id: u64) -> FsResult<()> {
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct DualSuperblock {
    slot_gen: u64,
    meta_offset: u64,
    meta_len: u64,
    meta_crc32c: u32,
    blob_tail: u64,
}

fn encode_sb(sb: &DualSuperblock) -> [u8; 80] {
    let hdr = FormatHeader::new(MAGIC_DUAL, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
    let mut buf = [0u8; 80];
    buf[0..40].copy_from_slice(&hdr);
    buf[40..48].copy_from_slice(&sb.slot_gen.to_le_bytes());
    buf[48..56].copy_from_slice(&sb.meta_offset.to_le_bytes());
    buf[56..64].copy_from_slice(&sb.meta_len.to_le_bytes());
    buf[64..68].copy_from_slice(&sb.meta_crc32c.to_le_bytes());
    buf[68..76].copy_from_slice(&sb.blob_tail.to_le_bytes());
    let crc = crc32fast::hash(&buf[40..76]);
    buf[76..80].copy_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_sb(bytes: &[u8]) -> FsResult<DualSuperblock> {
    if bytes.len() < 80 {
        return Err(FsError::CorruptionDetected("superblock short".into()));
    }
    let hdr = FormatHeader::decode(&bytes[0..40])?;
    hdr.validate(MAGIC_DUAL, CURRENT_FORMAT_VERSION, 0)?;
    let stored_crc = u32::from_le_bytes(bytes[76..80].try_into().unwrap());
    if crc32fast::hash(&bytes[40..76]) != stored_crc {
        return Err(FsError::CorruptionDetected("superblock crc mismatch".into()));
    }
    Ok(DualSuperblock {
        slot_gen: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
        meta_offset: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
        meta_len: u64::from_le_bytes(bytes[56..64].try_into().unwrap()),
        meta_crc32c: u32::from_le_bytes(bytes[64..68].try_into().unwrap()),
        blob_tail: u64::from_le_bytes(bytes[68..76].try_into().unwrap()),
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DualMetaBranchSer {
    meta: BranchMeta,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DualMetaCommitSer {
    node: CommitNode,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DualMetaSnapshotPayload {
    pool_id: PoolId,
    next_id: u64,
    durable_rev: u64,
    feed_seq: u64,
    next_blob_id: u64,
    used_blob_bytes: u64,
    volumes: Vec<(VolumeId, CommitId)>,
    branches: Vec<DualMetaBranchSer>,
    commits: Vec<DualMetaCommitSer>,
    snapshots: Vec<SnapshotMeta>,
    sync_anchors: Vec<SyncAnchor>,
    objects: Vec<ObjectRecord>,
    feeds: Vec<(BranchId, BranchFeedState)>,
    op_cache: Vec<(OperationId, ([u8; 32], CommitOutcome))>,
}

struct DualInner {
    state: MetadataCoreState,
    slot_gen: u64,
    blob_tail: u64,
    used_blob_bytes: u64,
}

/// Primary `LiveImage` (`work.img`, ADR-0009, ADR-0012):
/// Double-buffered Region A ping-pong superblocks/metadata + Region B sequential append-only blob log.
pub struct DualRegionContainer {
    inner: Mutex<DualInner>,
    device: Arc<dyn DurabilityDevice>,
    durability: DurabilityMode,
    reserves: PoolReservesConfig,
    next_blob_id: AtomicU64,
    _lock: Option<PoolLock>,
}

impl DualRegionContainer {
    pub fn open_file(
        path: &Path,
        pool_id: PoolId,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
    ) -> FsResult<Self> {
        let lock_path = path.with_extension("img.lock");
        let lock = PoolLock::acquire(&lock_path)?;
        let dev = Arc::new(SingleFileDevice::open(path)?);
        Self::open_internal(pool_id, dev, durability, reserves, Some(lock))
    }

    pub fn open_with_device(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
    ) -> FsResult<Self> {
        Self::open_internal(pool_id, device, durability, reserves, None)
    }

    fn open_internal(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        lock: Option<PoolLock>,
    ) -> FsResult<Self> {
        let len = device.file_len(FILE_IMAGE).unwrap_or(0);
        if len == 0 {
            let state = MetadataCoreState::new(pool_id);
            let mut inner = DualInner {
                state,
                slot_gen: 0,
                blob_tail: DATA_REGION_OFFSET,
                used_blob_bytes: 0,
            };
            let next_blob_id = AtomicU64::new(1);
            Self::persist_meta_locked(
                &mut inner,
                device.as_ref(),
                durability,
                reserves,
                next_blob_id.load(Ordering::Relaxed),
            )?;
            return Ok(Self {
                inner: Mutex::new(inner),
                device,
                durability,
                reserves,
                next_blob_id,
                _lock: lock,
            });
        }

        // Probe both ping-pong superblock slots
        let mut candidates: Vec<(DualSuperblock, DualMetaSnapshotPayload)> = Vec::new();
        for sb_off in [SB_SLOT_0_OFF, SB_SLOT_1_OFF] {
            let raw = match device.read_at(FILE_IMAGE, sb_off, 80) {
                Ok(b) if b.len() == 80 => b,
                _ => continue,
            };
            let sb = match decode_sb(&raw) {
                Ok(s) => s,
                Err(e @ FsError::IncompatibleFormat(_)) => return Err(e),
                Err(_) => continue,
            };
            let mbytes = match device.read_at(FILE_IMAGE, sb.meta_offset, sb.meta_len as usize) {
                Ok(b) if b.len() == sb.meta_len as usize => b,
                _ => continue,
            };
            if crc32fast::hash(&mbytes) != sb.meta_crc32c {
                continue;
            }
            if let Ok(payload) = serde_json::from_slice::<DualMetaSnapshotPayload>(&mbytes) {
                candidates.push((sb, payload));
            }
        }

        let (sb, payload) = candidates
            .into_iter()
            .max_by_key(|(sb, _)| sb.slot_gen)
            .ok_or_else(|| {
                FsError::CorruptionDetected("no valid superblock in DualRegionContainer".into())
            })?;

        let next_blob = AtomicU64::new(payload.next_blob_id.max(1));
        let used_blob_bytes = payload.used_blob_bytes;
        let state = Self::hydrate_payload(payload);

        Ok(Self {
            inner: Mutex::new(DualInner {
                state,
                slot_gen: sb.slot_gen,
                blob_tail: sb.blob_tail,
                used_blob_bytes,
            }),
            device,
            durability,
            reserves,
            next_blob_id: next_blob,
            _lock: lock,
        })
    }

    fn hydrate_payload(p: DualMetaSnapshotPayload) -> MetadataCoreState {
        let mut s = MetadataCoreState::new(p.pool_id);
        s.next_id = p.next_id;
        s.durable_rev = p.durable_rev;
        s.feed_seq = p.feed_seq;
        s.volumes = p.volumes.into_iter().collect();
        for b in p.branches {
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
        for c in p.commits {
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
        for snap in p.snapshots {
            s.snapshots.insert(snap.id, snap);
        }
        for anc in p.sync_anchors {
            s.sync_anchors.insert(anc.anchor_id, anc);
        }
        for obj in p.objects {
            s.objects.insert(obj.blob_id, obj);
        }
        s.feeds = p.feeds.into_iter().collect();
        for (op_id, entry) in p.op_cache {
            s.op_order.push_back(op_id);
            s.op_cache.insert(op_id, entry);
        }
        s
    }

    fn build_payload(
        inner: &DualInner,
        next_blob_id: u64,
    ) -> DualMetaSnapshotPayload {
        let s = &inner.state;
        let branches = s
            .branches
            .values()
            .map(|b| {
                let mut inodes = Vec::new();
                b.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                let mut dentries = Vec::new();
                b.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                DualMetaBranchSer {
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
                DualMetaCommitSer {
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
        DualMetaSnapshotPayload {
            pool_id: s.pool_id,
            next_id: s.next_id,
            durable_rev: s.durable_rev,
            feed_seq: s.feed_seq,
            next_blob_id,
            used_blob_bytes: inner.used_blob_bytes,
            volumes: s.volumes.iter().map(|(&k, &v)| (k, v)).collect(),
            branches,
            commits,
            snapshots: s.snapshots.values().cloned().collect(),
            sync_anchors: s.sync_anchors.values().cloned().collect(),
            objects: s.objects.values().cloned().collect(),
            feeds: s.feeds.iter().map(|(&k, v)| (k, v.clone())).collect(),
            op_cache,
        }
    }

    fn persist_meta_locked(
        inner: &mut DualInner,
        device: &dyn DurabilityDevice,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        next_blob_id: u64,
    ) -> FsResult<()> {
        let payload = Self::build_payload(inner, next_blob_id);
        let bytes = serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?;
        let next_gen = inner.slot_gen + 1;

        let meta_offset = if bytes.len() as u64 <= META_SLOT_MAX_LEN {
            if next_gen % 2 == 1 {
                META_SLOT_0_OFF
            } else {
                META_SLOT_1_OFF
            }
        } else {
            let off = inner.blob_tail;
            if inner.used_blob_bytes.saturating_add(bytes.len() as u64)
                > reserves.limit_for(ReserveClass::MetadataReserve)
            {
                return Err(FsError::NoSpace);
            }
            inner.blob_tail = off + bytes.len() as u64;
            off
        };

        device.write_at(FILE_IMAGE, meta_offset, &bytes, ReserveClass::MetadataReserve)?;
        if durability == DurabilityMode::Durable {
            device.sync_data(FILE_IMAGE)?;
        }

        let sb = DualSuperblock {
            slot_gen: next_gen,
            meta_offset,
            meta_len: bytes.len() as u64,
            meta_crc32c: crc32fast::hash(&bytes),
            blob_tail: inner.blob_tail,
        };
        let sb_off = if next_gen % 2 == 1 {
            SB_SLOT_0_OFF
        } else {
            SB_SLOT_1_OFF
        };
        device.write_at(
            FILE_IMAGE,
            sb_off,
            &encode_sb(&sb),
            ReserveClass::MetadataReserve,
        )?;
        if durability == DurabilityMode::Durable {
            device.sync_data(FILE_IMAGE)?;
        }
        inner.slot_gen = next_gen;
        Ok(())
    }

    fn maybe_persist(&self, inner: &mut DualInner, force: bool) -> FsResult<()> {
        if force || self.durability == DurabilityMode::Durable {
            Self::persist_meta_locked(
                inner,
                self.device.as_ref(),
                self.durability,
                self.reserves,
                self.next_blob_id.load(Ordering::Relaxed),
            )?;
        }
        Ok(())
    }
}

impl MetadataStore for DualRegionContainer {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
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
        self.maybe_persist(&mut g, false)?;
        Ok(res)
    }

    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        let mut g = self.inner.lock();
        if let Some(existing) = g.state.lookup_operation(plan.op_id, plan.payload_digest)? {
            return Ok(existing);
        }
        let durable = plan.durability == DurabilityMode::Durable;
        let outcome = g.state.apply_plan(plan)?;
        if matches!(outcome, CommitOutcome::Committed { .. }) && durable {
            g.state.mark_all_durable();
            self.maybe_persist(&mut g, true)?;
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
        self.device.sync_data(FILE_IMAGE)?;
        let rev = g.state.mark_all_durable();
        Self::persist_meta_locked(
            &mut g,
            self.device.as_ref(),
            DurabilityMode::Durable,
            self.reserves,
            self.next_blob_id.load(Ordering::Relaxed),
        )?;
        Ok(rev)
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
            .create_snapshot(volume_id, branch_id, name, durable, now_ns)?;
        if durable {
            g.state.mark_all_durable();
        }
        self.maybe_persist(&mut g, durable)?;
        Ok(snap)
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .snapshots
            .remove(&snap)
            .ok_or(FsError::NotFound)?;
        self.maybe_persist(&mut g, false)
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
            .create_branch(volume_id, name, base_commit, now_ns)?;
        self.maybe_persist(&mut g, false)?;
        Ok(meta)
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.branches.remove(&branch).ok_or(FsError::NotFound)?;
        g.state.feeds.remove(&branch);
        self.maybe_persist(&mut g, false)
    }

    fn rollback_branch(
        &self,
        branch: BranchId,
        target_commit: CommitId,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g.state.rollback_branch(branch, target_commit)?;
        self.maybe_persist(&mut g, self.durability == DurabilityMode::Durable)?;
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
        let node = g.state.publish_commit(branch, message, summary, now_ns)?;
        self.maybe_persist(&mut g, false)?;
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
        g.state.sync_anchors.insert(anchor.anchor_id, anchor);
        self.maybe_persist(&mut g, false)
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .sync_anchors
            .remove(&anchor_id)
            .ok_or(FsError::NotFound)?;
        self.maybe_persist(&mut g, false)
    }

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>> {
        Ok(self.inner.lock().state.objects.get(&blob_id).cloned())
    }

    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> {
        Ok(self.inner.lock().state.objects.values().cloned().collect())
    }

    fn put_object(&self, record: ObjectRecord) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.objects.insert(record.blob_id, record);
        self.maybe_persist(&mut g, false)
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
            return Err(FsError::Conflict("blob state mismatch".into()));
        }
        if expected == BlobState::Reclaimable && next != BlobState::Deleted {
            return Err(FsError::Conflict("reclaimable blob cannot resurrect".into()));
        }
        rec.state = next;
        let out = rec.clone();
        self.maybe_persist(&mut g, false)?;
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
        rec.location = new_location;
        let out = rec.clone();
        self.maybe_persist(&mut g, true)?;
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
        g.state.commits.insert(
            commit_id,
            CommitTreeSnapshot {
                node: commit_node,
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
        g.state.mark_all_durable();
        self.maybe_persist(&mut g, true)?;
        Ok(snap)
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        let mut g = self.inner.lock();
        let base = g.state.alloc_id(count);
        Ok(base)
    }

    fn memory_stats(&self) -> MetadataMemoryStats {
        self.inner.lock().state.memory_stats()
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
            Some(parents),
            Some(lineage_id),
            message,
            ChangeSummary::default(),
            created_ns,
        )?;
        self.maybe_persist(&mut g, self.durability == DurabilityMode::Durable)?;
        Ok(node)
    }
}

impl BlobStore for DualRegionContainer {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
        }
    }

    fn allocate_blob_id(&self) -> BlobId {
        BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed))
    }

    fn write_blob(
        &self,
        _blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let mut g = self.inner.lock();
        let projected = g.used_blob_bytes.saturating_add(data.len() as u64);
        if projected > self.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }
        let offset = g.blob_tail;
        let crc = crc32fast::hash(data);
        self.device.write_at(FILE_IMAGE, offset, data, reserve)?;
        g.blob_tail = offset + data.len() as u64;
        g.used_blob_bytes = projected;
        Ok(PhysicalLocation {
            segment_id: 0,
            offset,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc,
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        if self.durability != DurabilityMode::Volatile {
            self.device.sync_data(FILE_IMAGE)?;
        }
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let buf = self
            .device
            .read_at(FILE_IMAGE, location.offset, location.len as usize)?;
        if buf.len() != location.len as usize {
            return Err(FsError::CorruptionDetected("truncated dual-region blob".into()));
        }
        if crc32fast::hash(&buf) != location.crc32c {
            return Err(FsError::CorruptionDetected("dual-region blob crc mismatch".into()));
        }
        Ok(Bytes::from(buf))
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        if offset >= location.len {
            return Ok(Bytes::new());
        }
        let avail = (location.len - offset).min(len as u64) as usize;
        let buf = self
            .device
            .read_at(FILE_IMAGE, location.offset + offset, avail)?;
        Ok(Bytes::from(buf))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let _ = self.read_blob(location)?;
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.used_blob_bytes = g.used_blob_bytes.saturating_sub(location.len);
        Ok(())
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let g = self.inner.lock();
        PoolCapacityStats {
            total_capacity_bytes: self.reserves.total_capacity_bytes,
            used_bytes: g.used_blob_bytes,
            metadata_reserve_bytes: self.reserves.metadata_reserve_bytes,
            maintenance_reserve_bytes: self.reserves.maintenance_reserve_bytes,
            emergency_reserve_bytes: self.reserves.emergency_reserve_bytes,
        }
    }
}
