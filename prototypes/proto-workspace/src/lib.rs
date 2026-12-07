use parking_lot::Mutex;
use proto_common::{
    BranchEpoch, BranchId, FsError, FsResult, InodeGen, InodeId, InodeMeta, MetaOp,
    MetadataEngine, MutationPlan, OperationId, Predicate, SnapshotId, TxOutcome, TxgCoordinator,
    WorkspaceId,
};
use proto_meta::MemTreeWalEngine;
use proto_txg::TxgEngine;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CheckpointId(pub u64);

#[derive(Debug, Clone)]
pub struct QuotaConfig {
    pub logical_bytes_limit: u64,
    pub logical_inodes_limit: u64,
    pub exclusive_write_budget_bytes: u64,
}

impl Default for QuotaConfig {
    fn default() -> Self {
        Self {
            logical_bytes_limit: 64 * 1024 * 1024,
            logical_inodes_limit: 100_000,
            exclusive_write_budget_bytes: 32 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DualTrackQuotaState {
    pub config: QuotaConfig,
    pub logical_bytes_used: u64,
    pub logical_inodes_used: u64,
    pub exclusive_written_bytes: u64,
    /// Tracks which inodes were written exclusively in this workspace vs inherited from base CoW snapshot.
    pub exclusive_inodes: HashMap<InodeId, u64>,
}

impl DualTrackQuotaState {
    pub fn new(config: QuotaConfig, initial_logical_bytes: u64, initial_inodes: u64) -> Self {
        Self {
            config,
            logical_bytes_used: initial_logical_bytes,
            logical_inodes_used: initial_inodes,
            exclusive_written_bytes: 0,
            exclusive_inodes: HashMap::new(),
        }
    }

    pub fn try_charge_write(
        &mut self,
        inode: InodeId,
        old_logical_len: u64,
        new_logical_len: u64,
        new_physical_bytes: u64,
        is_new_inode: bool,
    ) -> FsResult<()> {
        let next_inodes = if is_new_inode {
            self.logical_inodes_used + 1
        } else {
            self.logical_inodes_used
        };
        let next_logical = self
            .logical_bytes_used
            .saturating_sub(old_logical_len)
            .saturating_add(new_logical_len);
        let next_excl = self.exclusive_written_bytes.saturating_add(new_physical_bytes);

        if next_inodes > self.config.logical_inodes_limit
            || next_logical > self.config.logical_bytes_limit
            || next_excl > self.config.exclusive_write_budget_bytes
        {
            return Err(FsError::NoSpace);
        }
        self.logical_inodes_used = next_inodes;
        self.logical_bytes_used = next_logical;
        self.exclusive_written_bytes = next_excl;
        *self.exclusive_inodes.entry(inode).or_insert(0) += new_physical_bytes;
        Ok(())
    }

    /// Deleting a file reduces `Workspace Logical Quota` in O(1), while `Exclusive Write Budget`
    /// remains charged for un-reclaimed physical blobs written by this workspace (`ADR-068`).
    pub fn record_unlink(&mut self, inode: InodeId, logical_len: u64) {
        self.logical_inodes_used = self.logical_inodes_used.saturating_sub(1);
        self.logical_bytes_used = self.logical_bytes_used.saturating_sub(logical_len);
        let _ = inode;
    }
}

#[derive(Debug, Clone)]
pub enum BatchOp {
    CreateFile { name: String, data: Vec<u8> },
    WriteFile { name: String, data: Vec<u8> },
    PatchFile { name: String, offset: usize, data: Vec<u8> },
    Rename { from: String, to: String, overwrite: bool },
    DeleteFile { name: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitFeedEntry {
    pub seq: u64,
    pub branch: BranchId,
    pub epoch: BranchEpoch,
    pub revision: u64,
    pub op_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchCursor {
    pub next_seq: u64,
    pub epoch: BranchEpoch,
}

struct EphemeralCheckpoint {
    branch: BranchId,
    snapshot_backing: SnapshotId,
    quota_snapshot: DualTrackQuotaState,
    created_rev: u64,
}

struct WorkspaceRecord {
    #[allow(dead_code)]
    id: WorkspaceId,
    branch: BranchId,
    ephemeral: bool,
    discarded: bool,
    quota: DualTrackQuotaState,
}

/// Prototype D: Active Workspace, Lazy Fork, Ephemeral Turn Checkpoint (`VER-013`),
/// Multi-File Atomic Batch (`FS-017` / `INV-030`), Ordered Branch Change Feed (`EVT-001` / `INV-027`),
/// and CoW Dual-Track Quota (`SEC-007` / `ADR-068`).
pub struct WorkspaceManager {
    meta: Arc<MemTreeWalEngine>,
    txg: Arc<TxgEngine<MemTreeWalEngine>>,
    workspaces: Mutex<HashMap<WorkspaceId, WorkspaceRecord>>,
    checkpoints: Mutex<HashMap<CheckpointId, EphemeralCheckpoint>>,
    feed: Mutex<HashMap<BranchId, VecDeque<CommitFeedEntry>>>,
    max_feed_len: usize,
    next_ws_id: AtomicU64,
    next_branch_id: AtomicU64,
    next_snap_id: AtomicU64,
    next_ckpt_id: AtomicU64,
    next_inode_id: AtomicU64,
    next_op_id: AtomicU64,
    next_feed_seq: AtomicU64,
}

impl WorkspaceManager {
    pub fn new(meta: Arc<MemTreeWalEngine>, txg: Arc<TxgEngine<MemTreeWalEngine>>, max_feed_len: usize) -> Self {
        Self {
            meta,
            txg,
            workspaces: Mutex::new(HashMap::new()),
            checkpoints: Mutex::new(HashMap::new()),
            feed: Mutex::new(HashMap::new()),
            max_feed_len: max_feed_len.max(4),
            next_ws_id: AtomicU64::new(1),
            next_branch_id: AtomicU64::new(1),
            next_snap_id: AtomicU64::new(1000),
            next_ckpt_id: AtomicU64::new(1),
            next_inode_id: AtomicU64::new(100),
            next_op_id: AtomicU64::new(1),
            next_feed_seq: AtomicU64::new(1),
        }
    }

    pub fn meta(&self) -> &Arc<MemTreeWalEngine> {
        &self.meta
    }

    pub fn branch_of(&self, ws: WorkspaceId) -> FsResult<BranchId> {
        let g = self.workspaces.lock();
        let rec = g.get(&ws).ok_or(FsError::NotFound)?;
        if rec.discarded {
            return Err(FsError::NotFound);
        }
        Ok(rec.branch)
    }

    pub fn quota_of(&self, ws: WorkspaceId) -> FsResult<DualTrackQuotaState> {
        let g = self.workspaces.lock();
        let rec = g.get(&ws).ok_or(FsError::NotFound)?;
        Ok(rec.quota.clone())
    }

    /// Creates a Lazy-Forked Workspace from an immutable Snapshot (O(1) Arc tree clone).
    pub fn fork_workspace(
        &self,
        base_snapshot: SnapshotId,
        ephemeral: bool,
        quota_cfg: QuotaConfig,
    ) -> FsResult<WorkspaceId> {
        let ws_id = WorkspaceId(self.next_ws_id.fetch_add(1, Ordering::Relaxed));
        let branch_id = BranchId(self.next_branch_id.fetch_add(1, Ordering::Relaxed));
        self.meta.create_branch_from_snapshot(base_snapshot, branch_id)?;

        // Compute baseline visible logical usage from base snapshot
        let root_entries = self.meta.readdir_snapshot(base_snapshot, InodeId(1))?;
        let mut init_bytes = 0u64;
        let init_inodes = root_entries.len() as u64;
        for d in &root_entries {
            if let Some(m) = self.meta.get_snapshot_inode(base_snapshot, d.inode_id)? {
                init_bytes += m.size;
            }
        }

        self.workspaces.lock().insert(
            ws_id,
            WorkspaceRecord {
                id: ws_id,
                branch: branch_id,
                ephemeral,
                discarded: false,
                quota: DualTrackQuotaState::new(quota_cfg, init_bytes, init_inodes),
            },
        );
        Ok(ws_id)
    }

    /// `FS-017` Multi-File Atomic Batch (`INV-030`):
    /// Either all operations + quota charges take effect atomically in a single TXG transaction,
    /// or ZERO mutations are visible on conflict, invalid path, or quota exceedance.
    pub fn apply_batch(&self, ws: WorkspaceId, ops: Vec<BatchOp>) -> FsResult<u64> {
        let (branch, epoch, mut staged_quota) = {
            let g = self.workspaces.lock();
            let rec = g.get(&ws).ok_or(FsError::NotFound)?;
            if rec.discarded {
                return Err(FsError::NotFound);
            }
            let epoch = self.meta.current_epoch(rec.branch)?;
            (rec.branch, epoch, rec.quota.clone())
        };

        let root = InodeId(1);
        // Stage local view for multi-op consistency within the batch
        let mut local_dentries: HashMap<String, Option<InodeId>> = HashMap::new();
        let mut local_inodes: HashMap<InodeId, InodeMeta> = HashMap::new();
        let mut predicates: Vec<Predicate> = Vec::new();
        let mut meta_ops: Vec<MetaOp> = Vec::new();

        let resolve_dentry = |name: &str,
                              local_d: &HashMap<String, Option<InodeId>>|
         -> FsResult<Option<InodeId>> {
            if let Some(v) = local_d.get(name) {
                return Ok(*v);
            }
            self.meta.lookup_dentry(branch, root, name)
        };

        let resolve_inode = |id: InodeId,
                             local_i: &HashMap<InodeId, InodeMeta>|
         -> FsResult<Option<InodeMeta>> {
            if let Some(m) = local_i.get(&id) {
                return Ok(Some(m.clone()));
            }
            self.meta.get_inode(branch, id)
        };

        for bop in ops {
            match bop {
                BatchOp::CreateFile { name, data } => {
                    if name.is_empty() || name.contains('/') || name == ".." || name == "." {
                        return Err(FsError::InvalidArgument(format!("invalid name: {name}")));
                    }
                    if resolve_dentry(&name, &local_dentries)?.is_some() {
                        return Err(FsError::AlreadyExists);
                    }
                    let iid = InodeId(self.next_inode_id.fetch_add(1, Ordering::Relaxed));
                    let data_len = data.len() as u64;
                    staged_quota.try_charge_write(iid, 0, data_len, data_len, true)?;

                    let mut inode = InodeMeta::new_file(iid, InodeGen(1), 0o644);
                    inode.size = data_len;
                    inode.inline_data = Some(data);

                    predicates.push(Predicate::NotExists {
                        parent: root,
                        name: name.clone(),
                    });
                    meta_ops.push(MetaOp::CreateInode {
                        inode: inode.clone(),
                    });
                    meta_ops.push(MetaOp::PutDentry {
                        parent: root,
                        name: name.clone(),
                        target: iid,
                    });
                    local_dentries.insert(name, Some(iid));
                    local_inodes.insert(iid, inode);
                }
                BatchOp::WriteFile { name, data } => {
                    let iid = resolve_dentry(&name, &local_dentries)?.ok_or(FsError::NotFound)?;
                    let mut inode = resolve_inode(iid, &local_inodes)?.ok_or(FsError::NotFound)?;
                    let old_len = inode.size;
                    let new_len = data.len() as u64;
                    staged_quota.try_charge_write(iid, old_len, new_len, new_len, false)?;

                    inode.size = new_len;
                    inode.content_rev += 1;
                    inode.inline_data = Some(data);

                    meta_ops.push(MetaOp::UpdateInode {
                        inode: inode.clone(),
                    });
                    local_inodes.insert(iid, inode);
                }
                BatchOp::PatchFile { name, offset, data } => {
                    let iid = resolve_dentry(&name, &local_dentries)?.ok_or(FsError::NotFound)?;
                    let mut inode = resolve_inode(iid, &local_inodes)?.ok_or(FsError::NotFound)?;
                    let mut buf = inode.inline_data.clone().unwrap_or_default();
                    let old_len = inode.size;
                    let needed = offset + data.len();
                    if buf.len() < needed {
                        buf.resize(needed, 0);
                    }
                    buf[offset..needed].copy_from_slice(&data);
                    let new_len = buf.len() as u64;
                    staged_quota.try_charge_write(
                        iid,
                        old_len,
                        new_len,
                        data.len() as u64,
                        false,
                    )?;

                    inode.size = new_len;
                    inode.content_rev += 1;
                    inode.inline_data = Some(buf);

                    meta_ops.push(MetaOp::UpdateInode {
                        inode: inode.clone(),
                    });
                    local_inodes.insert(iid, inode);
                }
                BatchOp::Rename {
                    from,
                    to,
                    overwrite,
                } => {
                    if to.is_empty() || to.contains('/') || to == ".." || to == "." {
                        return Err(FsError::InvalidArgument(format!("invalid dst name: {to}")));
                    }
                    let src_id = resolve_dentry(&from, &local_dentries)?.ok_or(FsError::NotFound)?;
                    if let Some(dst_id) = resolve_dentry(&to, &local_dentries)? {
                        if !overwrite {
                            return Err(FsError::AlreadyExists);
                        }
                        if let Some(dst_meta) = resolve_inode(dst_id, &local_inodes)? {
                            staged_quota.record_unlink(dst_id, dst_meta.size);
                        }
                    }
                    meta_ops.push(MetaOp::Rename {
                        src_parent: root,
                        src_name: from.clone(),
                        dst_parent: root,
                        dst_name: to.clone(),
                        overwrite,
                    });
                    local_dentries.insert(from, None);
                    local_dentries.insert(to, Some(src_id));
                }
                BatchOp::DeleteFile { name } => {
                    let iid = resolve_dentry(&name, &local_dentries)?.ok_or(FsError::NotFound)?;
                    let inode = resolve_inode(iid, &local_inodes)?.ok_or(FsError::NotFound)?;
                    staged_quota.record_unlink(iid, inode.size);
                    meta_ops.push(MetaOp::RemoveDentry {
                        parent: root,
                        name: name.clone(),
                    });
                    meta_ops.push(MetaOp::DeleteInode { id: iid });
                    local_dentries.insert(name, None);
                    local_inodes.remove(&iid);
                }
            }
        }

        let op_count = meta_ops.len();
        let oid = OperationId(self.next_op_id.fetch_add(1, Ordering::Relaxed));
        let plan = MutationPlan::new(oid, ws, branch, epoch, predicates, meta_ops);
        match self.txg.submit_plan(plan) {
            TxOutcome::Committed { revision } => {
                // Commit staged quota & record change feed entry
                {
                    let mut g = self.workspaces.lock();
                    if let Some(rec) = g.get_mut(&ws) {
                        rec.quota = staged_quota;
                    }
                }
                self.push_feed_entry(branch, epoch, revision, op_count);
                Ok(revision)
            }
            TxOutcome::Conflict(msg) => Err(FsError::Conflict(msg)),
            TxOutcome::Aborted(e) => Err(e),
            TxOutcome::Unknown(id) => Err(FsError::UnknownOutcome(id)),
        }
    }

    fn push_feed_entry(&self, branch: BranchId, epoch: BranchEpoch, revision: u64, op_count: usize) {
        let seq = self.next_feed_seq.fetch_add(1, Ordering::Relaxed);
        let mut fg = self.feed.lock();
        let q = fg.entry(branch).or_default();
        q.push_back(CommitFeedEntry {
            seq,
            branch,
            epoch,
            revision,
            op_count,
        });
        while q.len() > self.max_feed_len {
            q.pop_front();
        }
    }

    /// `EVT-001` Basic Ordered Branch Change Feed (`INV-027`):
    /// Returns `ResyncRequired` if cursor crossed a Rollback (`epoch != current_epoch`)
    /// or fell behind the bounded ring buffer window.
    pub fn watch_commits(
        &self,
        branch: BranchId,
        cursor: Option<WatchCursor>,
    ) -> FsResult<(Vec<CommitFeedEntry>, WatchCursor)> {
        let cur_epoch = self.meta.current_epoch(branch)?;
        let fg = self.feed.lock();
        let Some(q) = fg.get(&branch) else {
            return Ok((
                Vec::new(),
                WatchCursor {
                    next_seq: cursor.map(|c| c.next_seq).unwrap_or(1),
                    epoch: cur_epoch,
                },
            ));
        };
        if let Some(c) = cursor {
            if c.epoch != cur_epoch {
                return Err(FsError::ResyncRequired);
            }
            if let Some(oldest) = q.front() {
                if c.next_seq < oldest.seq {
                    return Err(FsError::ResyncRequired);
                }
            }
        }
        let min_seq = cursor.map(|c| c.next_seq).unwrap_or(0);
        let items: Vec<CommitFeedEntry> = q
            .iter()
            .filter(|e| e.seq >= min_seq && e.epoch == cur_epoch)
            .cloned()
            .collect();
        let next_seq = items
            .last()
            .map(|e| e.seq + 1)
            .unwrap_or_else(|| cursor.map(|c| c.next_seq).unwrap_or(1));
        Ok((
            items,
            WatchCursor {
                next_seq,
                epoch: cur_epoch,
            },
        ))
    }

    /// `VER-013` Ephemeral Turn Checkpoint: captures `Arc`-shared tree state in memory
    /// WITHOUT issuing `fsync` (`ActiveState` checkpoint).
    pub fn create_ephemeral_checkpoint(&self, ws: WorkspaceId) -> FsResult<CheckpointId> {
        let (branch, quota_snapshot) = {
            let g = self.workspaces.lock();
            let rec = g.get(&ws).ok_or(FsError::NotFound)?;
            if rec.discarded {
                return Err(FsError::NotFound);
            }
            (rec.branch, rec.quota.clone())
        };
        let backing_snap = SnapshotId(self.next_snap_id.fetch_add(1, Ordering::Relaxed));
        let rev = self.meta.create_snapshot(branch, backing_snap)?;
        let ckpt_id = CheckpointId(self.next_ckpt_id.fetch_add(1, Ordering::Relaxed));
        self.checkpoints.lock().insert(
            ckpt_id,
            EphemeralCheckpoint {
                branch,
                snapshot_backing: backing_snap,
                quota_snapshot,
                created_rev: rev,
            },
        );
        Ok(ckpt_id)
    }

    /// Millisecond turn rollback without `fsync`: increments `BranchEpoch`, restores quota,
    /// and invalidates prior `watch_commits` cursors (`INV-027`).
    pub fn rollback_to_ephemeral_checkpoint(
        &self,
        ws: WorkspaceId,
        ckpt: CheckpointId,
    ) -> FsResult<BranchEpoch> {
        let cp = {
            let cg = self.checkpoints.lock();
            let c = cg.get(&ckpt).ok_or(FsError::NotFound)?;
            EphemeralCheckpoint {
                branch: c.branch,
                snapshot_backing: c.snapshot_backing,
                quota_snapshot: c.quota_snapshot.clone(),
                created_rev: c.created_rev,
            }
        };
        let new_epoch = self.meta.rollback_branch(cp.branch, cp.snapshot_backing)?;
        {
            let mut wg = self.workspaces.lock();
            if let Some(rec) = wg.get_mut(&ws) {
                rec.quota = cp.quota_snapshot;
            }
        }
        Ok(new_epoch)
    }

    /// Promotes an `EphemeralTurnCheckpoint` into a durable immutable `Snapshot` via `fsync` barrier.
    pub fn promote_checkpoint_to_snapshot(
        &self,
        ckpt: CheckpointId,
        public_snap_id: SnapshotId,
    ) -> FsResult<u64> {
        let (branch, rev) = {
            let cg = self.checkpoints.lock();
            let c = cg.get(&ckpt).ok_or(FsError::NotFound)?;
            (c.branch, c.created_rev)
        };
        // Ensure durable sync before publishing immutable durable snapshot (INV-005 / INV-020)
        self.txg.fsync_branch(branch)?;
        self.meta.create_snapshot(branch, public_snap_id)?;
        Ok(rev)
    }

    pub fn commit_ephemeral(&self, ws: WorkspaceId, out_snapshot: SnapshotId) -> FsResult<u64> {
        let branch = self.branch_of(ws)?;
        self.txg.fsync_branch(branch)?;
        self.meta.create_snapshot(branch, out_snapshot)
    }

    pub fn discard_ephemeral(&self, ws: WorkspaceId) -> FsResult<()> {
        let mut g = self.workspaces.lock();
        let rec = g.get_mut(&ws).ok_or(FsError::NotFound)?;
        if !rec.ephemeral {
            return Err(FsError::InvalidArgument("workspace is not ephemeral".into()));
        }
        rec.discarded = true;
        Ok(())
    }
}
