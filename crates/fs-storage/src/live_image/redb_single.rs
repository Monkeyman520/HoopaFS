use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobState, BlobStore, BranchId, BranchMeta, ChangeFeedEntry,
    ChangeSummary, CommitId, CommitNode, CommitOutcome, CURRENT_FORMAT_VERSION, DurabilityMode,
    FormatHeader, FsError, FsResult, INLINE_THRESHOLD_DEFAULT, INLINE_THRESHOLD_MAX, InodeId,
    InodeMeta, LocationGeneration, LogicalLineageId, MAGIC_REDB, MetadataMemoryStats,
    MetadataStore, MutationPlan, ObjectRecord, OperationId, PhysicalLocation, PoolCapacityStats,
    PoolId, PoolReservesConfig, ReaddirCookie, ReaddirPage, ReserveClass, RetentionRoots,
    SnapshotId, SnapshotMeta, SyncAnchor, VolumeId,
};
use parking_lot::Mutex;
use redb::{Database, TableDefinition};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::lock::PoolLock;
use crate::metadata::common::{
    BranchFeedState, BranchTreeState, CommitTreeSnapshot, EphemeralView, MetadataCoreState,
    PersistentBTree,
};

const HEADER_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("st005_header");
const STATE_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("st005_state");
const BLOB_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("st005_blobs");

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RedbBranchSer {
    meta: BranchMeta,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RedbCommitSer {
    node: CommitNode,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RedbSnapshotPayload {
    pool_id: PoolId,
    next_id: u64,
    durable_rev: u64,
    feed_seq: u64,
    next_blob_id: u64,
    used_blob_bytes: u64,
    inline_threshold: usize,
    volumes: Vec<(VolumeId, CommitId)>,
    branches: Vec<RedbBranchSer>,
    commits: Vec<RedbCommitSer>,
    snapshots: Vec<SnapshotMeta>,
    sync_anchors: Vec<SyncAnchor>,
    objects: Vec<ObjectRecord>,
    feeds: Vec<(BranchId, BranchFeedState)>,
    op_cache: Vec<(OperationId, ([u8; 32], CommitOutcome))>,
}

struct RedbInner {
    state: MetadataCoreState,
    used_blob_bytes: u64,
}

/// `ST-005` `redb` Single-File Live Image (`work.img`) enforcing strict `1 KiB` default / `16 KiB` hard ceiling
/// inline threshold and `Shared Transaction Domain` (ADR-0009, ADR-0012).
pub struct RedbSingleFileStore {
    db: Database,
    inner: Mutex<RedbInner>,
    durability: DurabilityMode,
    inline_threshold: usize,
    reserves: PoolReservesConfig,
    next_blob_id: AtomicU64,
    _lock: PoolLock,
}

impl RedbSingleFileStore {
    pub fn open_file(
        path: &Path,
        pool_id: PoolId,
        inline_threshold: Option<usize>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
    ) -> FsResult<Self> {
        let threshold = inline_threshold.unwrap_or(INLINE_THRESHOLD_DEFAULT);
        if threshold > INLINE_THRESHOLD_MAX {
            return Err(FsError::InvalidArgument(format!(
                "redb ST-005 inline_threshold {} exceeds hard ceiling {} (ADR-0009)",
                threshold, INLINE_THRESHOLD_MAX
            )));
        }

        let lock_path = path.with_extension("redb.lock");
        let lock = PoolLock::acquire(&lock_path)?;
        let existed = path.exists();
        let db = Database::create(path).map_err(|e| FsError::Io(e.to_string()))?;

        if !existed {
            let state = MetadataCoreState::new(pool_id);
            let mut tx = db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
            if durability == DurabilityMode::Durable {
                tx.set_durability(redb::Durability::Immediate);
            } else {
                tx.set_durability(redb::Durability::None);
            }
            {
                let mut htab = tx
                    .open_table(HEADER_TABLE)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                let hdr = FormatHeader::new(MAGIC_REDB, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
                htab.insert("fmt", hdr.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(BLOB_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
            }
            let inner = RedbInner {
                state,
                used_blob_bytes: 0,
            };
            let payload = Self::build_payload(&inner, 1, threshold);
            let bytes = serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?;
            {
                let mut stab = tx
                    .open_table(STATE_TABLE)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                stab.insert("state", bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
            tx.commit().map_err(|e| FsError::Io(e.to_string()))?;

            return Ok(Self {
                db,
                inner: Mutex::new(inner),
                durability,
                inline_threshold: threshold,
                reserves,
                next_blob_id: AtomicU64::new(1),
                _lock: lock,
            });
        }

        let rx = db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let htab = rx
            .open_table(HEADER_TABLE)
            .map_err(|e| FsError::IncompatibleFormat(e.to_string()))?;
        let hraw = htab
            .get("fmt")
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or_else(|| FsError::IncompatibleFormat("missing FMT-001 header".into()))?;
        let hdr = FormatHeader::decode(hraw.value())?;
        hdr.validate(MAGIC_REDB, CURRENT_FORMAT_VERSION, 0)?;

        let stab = rx
            .open_table(STATE_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let sraw = stab
            .get("state")
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        let payload: RedbSnapshotPayload =
            serde_json::from_slice(sraw.value()).map_err(|e| FsError::Io(e.to_string()))?;
        if payload.inline_threshold > INLINE_THRESHOLD_MAX {
            return Err(FsError::InvalidArgument(
                "persisted redb ST-005 inline_threshold exceeds 16 KiB ceiling".into(),
            ));
        }

        let next_blob = AtomicU64::new(payload.next_blob_id.max(1));
        let used_blob_bytes = payload.used_blob_bytes;
        let saved_thresh = payload.inline_threshold;
        let state = Self::hydrate_payload(payload);

        Ok(Self {
            db,
            inner: Mutex::new(RedbInner {
                state,
                used_blob_bytes,
            }),
            durability,
            inline_threshold: inline_threshold.unwrap_or(saved_thresh),
            reserves,
            next_blob_id: next_blob,
            _lock: lock,
        })
    }

    pub fn inline_threshold(&self) -> usize {
        self.inline_threshold
    }

    fn hydrate_payload(p: RedbSnapshotPayload) -> MetadataCoreState {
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
        inner: &RedbInner,
        next_blob_id: u64,
        inline_threshold: usize,
    ) -> RedbSnapshotPayload {
        let s = &inner.state;
        let branches = s
            .branches
            .values()
            .map(|b| {
                let mut inodes = Vec::new();
                b.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                let mut dentries = Vec::new();
                b.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                RedbBranchSer {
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
                RedbCommitSer {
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
        RedbSnapshotPayload {
            pool_id: s.pool_id,
            next_id: s.next_id,
            durable_rev: s.durable_rev,
            feed_seq: s.feed_seq,
            next_blob_id,
            used_blob_bytes: inner.used_blob_bytes,
            inline_threshold,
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

    fn persist_state(&self, inner: &RedbInner, durable: bool) -> FsResult<()> {
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        if durable && self.durability != DurabilityMode::Volatile {
            tx.set_durability(redb::Durability::Immediate);
        } else {
            tx.set_durability(redb::Durability::None);
        }
        let payload = Self::build_payload(
            inner,
            self.next_blob_id.load(Ordering::Relaxed),
            self.inline_threshold,
        );
        let bytes = serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?;
        {
            let mut stab = tx
                .open_table(STATE_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            stab.insert("state", bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))
    }
}

impl MetadataStore for RedbSingleFileStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: true,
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
        self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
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
            self.persist_state(&g, true)?;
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
        let rev = g.state.mark_all_durable();
        self.persist_state(&g, true)?;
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
        self.persist_state(&g, durable)?;
        Ok(snap)
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .snapshots
            .remove(&snap)
            .ok_or(FsError::NotFound)?;
        self.persist_state(&g, false)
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
        self.persist_state(&g, false)?;
        Ok(meta)
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.branches.remove(&branch).ok_or(FsError::NotFound)?;
        g.state.feeds.remove(&branch);
        self.persist_state(&g, false)
    }

    fn rollback_branch(
        &self,
        branch: BranchId,
        target_commit: CommitId,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g.state.rollback_branch(branch, target_commit)?;
        self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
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
        self.persist_state(&g, false)?;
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
        self.persist_state(&g, false)
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .sync_anchors
            .remove(&anchor_id)
            .ok_or(FsError::NotFound)?;
        self.persist_state(&g, false)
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
        self.persist_state(&g, false)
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
        self.persist_state(&g, false)?;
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
        self.persist_state(&g, true)?;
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
        self.persist_state(&g, true)?;
        Ok(snap)
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        let mut g = self.inner.lock();
        Ok(g.state.alloc_id(count))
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
        self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
        Ok(node)
    }
}

impl BlobStore for RedbSingleFileStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: true,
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
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let mut g = self.inner.lock();
        let projected = g.used_blob_bytes.saturating_add(data.len() as u64);
        if projected > self.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        tx.set_durability(redb::Durability::None);
        {
            let mut btab = tx
                .open_table(BLOB_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            btab.insert(blob_id.0, data)
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        g.used_blob_bytes = projected;
        Ok(PhysicalLocation {
            segment_id: 0,
            offset: blob_id.0,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc32fast::hash(data),
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        if self.durability != DurabilityMode::Volatile {
            let g = self.inner.lock();
            self.persist_state(&g, true)?;
        }
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let btab = rx
            .open_table(BLOB_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = btab
            .get(location.offset)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        let data = raw.value();
        if crc32fast::hash(data) != location.crc32c {
            return Err(FsError::CorruptionDetected("redb ST-005 blob crc mismatch".into()));
        }
        Ok(Bytes::copy_from_slice(data))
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
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let btab = rx
            .open_table(BLOB_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = btab
            .get(location.offset)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        let data = raw.value();
        let start = offset as usize;
        if start >= data.len() {
            return Ok(Bytes::new());
        }
        let end = (start + len).min(data.len());
        Ok(Bytes::copy_from_slice(&data[start..end]))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let _ = self.read_blob(location)?;
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let mut g = self.inner.lock();
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        tx.set_durability(redb::Durability::None);
        {
            let mut btab = tx
                .open_table(BLOB_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            btab.remove(location.offset)
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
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
