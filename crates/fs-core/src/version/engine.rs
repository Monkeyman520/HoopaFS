use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::cache::{DirtyBufferManager, DirtyFileState};
use crate::error::{FsError, FsResult};
use crate::io::{HandleFastPath, HandleRegistry};
use crate::traits::{
    BranchMeta, ChangeFeedEntry, ChangeFeedNotice, ChangeSummary, CommitNode, InvalidationHook,
    SharedMetadataStore, SnapshotMeta, SyncAnchor,
};
use crate::transaction::TxgCoordinator;
use crate::types::{
    BranchEpoch, BranchId, ChangeFeedFilter, CheckpointId, CommitId, InodeId, SnapshotId,
    VolumeId,
};
use crate::version::feed::ChangeFeedHub;

#[derive(Debug, Clone)]
pub struct EphemeralCheckpointRecord {
    pub id: CheckpointId,
    pub branch_id: BranchId,
    pub epoch: BranchEpoch,
    pub meta_view_id: u64,
    pub dirty_snapshot: Vec<(InodeId, DirtyFileState)>,
    pub created_ns: u64,
}

/// Version Engine managing Commit DAG, Snapshots, CoW Branches/Clones,
/// `BranchEpoch` `ESTALE` Rollback (`INV-029`), `EphemeralTurnCheckpoint` (`VER-013`),
/// and `watch_commits` (`EVT-001`).
pub struct VersionEngine {
    meta: SharedMetadataStore,
    txg: Arc<TxgCoordinator>,
    fast_path: Arc<HandleFastPath>,
    dirty: Arc<DirtyBufferManager>,
    handles: Arc<HandleRegistry>,
    hooks: Mutex<Vec<Arc<dyn InvalidationHook>>>,
    checkpoints: Mutex<HashMap<CheckpointId, EphemeralCheckpointRecord>>,
    next_ckpt_id: AtomicU64,
    last_published_seq: AtomicU64,
    feed_hub: Arc<ChangeFeedHub>,
}

impl VersionEngine {
    pub fn new(
        meta: SharedMetadataStore,
        txg: Arc<TxgCoordinator>,
        fast_path: Arc<HandleFastPath>,
        dirty: Arc<DirtyBufferManager>,
        handles: Arc<HandleRegistry>,
    ) -> Self {
        Self {
            meta,
            txg,
            fast_path,
            dirty,
            handles,
            hooks: Mutex::new(Vec::new()),
            checkpoints: Mutex::new(HashMap::new()),
            next_ckpt_id: AtomicU64::new(1),
            last_published_seq: AtomicU64::new(0),
            feed_hub: Arc::new(ChangeFeedHub::new()),
        }
    }

    pub fn feed_hub(&self) -> &Arc<ChangeFeedHub> {
        &self.feed_hub
    }

    pub fn subscribe_feed(
        &self,
        branch_id: BranchId,
        filter: ChangeFeedFilter,
        buffer_capacity: usize,
    ) -> u64 {
        self.feed_hub.subscribe(branch_id, filter, buffer_capacity)
    }

    pub fn unsubscribe_feed(&self, sub_id: u64) -> bool {
        self.feed_hub.unsubscribe(sub_id)
    }

    pub fn poll_feed(&self, sub_id: u64, limit: usize) -> FsResult<Vec<ChangeFeedNotice>> {
        self.feed_hub.poll_subscription(sub_id, limit)
    }

    pub fn ack_feed_resync(&self, sub_id: u64) -> FsResult<()> {
        self.feed_hub.ack_resync(sub_id)
    }

    pub fn register_invalidation_hook(&self, hook: Arc<dyn InvalidationHook>) {
        self.hooks.lock().push(hook);
    }

    pub fn unregister_invalidation_hook(&self, hook: &Arc<dyn InvalidationHook>) {
        self.hooks.lock().retain(|h| !Arc::ptr_eq(h, hook));
    }

    pub fn publish_commit(
        &self,
        branch_id: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let summary_clone = summary.clone();
        self.fast_path.flush_branch(branch_id, false, now_ns)?;
        let node = self.meta.publish_commit(branch_id, message, summary, now_ns)?;
        if let Some(last) = self
            .meta
            .watch_commits(branch_id, 0, 512)
            .ok()
            .and_then(|entries| entries.into_iter().rev().find(|e| e.commit_id == node.id))
        {
            self.last_published_seq.fetch_max(last.seq, Ordering::Relaxed);
            self.feed_hub.publish_entry(&last);
        } else if let Some(branch) = self.meta.get_branch(branch_id)? {
            let seq = self.last_published_seq.fetch_add(1, Ordering::Relaxed) + 1;
            self.feed_hub.publish_entry(&ChangeFeedEntry {
                seq,
                branch_id,
                epoch: branch.epoch,
                commit_id: node.id,
                summary: summary_clone,
                created_ns: now_ns,
            });
        }
        Ok(node)
    }

    pub fn create_snapshot(
        &self,
        volume_id: VolumeId,
        branch_id: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let want_durable = durable && self.meta.capabilities().durable_persistence;
        if durable && !self.meta.capabilities().durable_persistence && self.txg.profile().requires_durability() {
            return Err(FsError::CapabilityUnsupported(
                "durable snapshot requested on volatile backend".into(),
            ));
        }
        self.fast_path.flush_branch(branch_id, want_durable, now_ns)?;
        let snap = self
            .meta
            .create_snapshot(volume_id, branch_id, name, want_durable, now_ns)?;
        if want_durable {
            self.txg.fsync_barrier(branch_id)?;
        }
        Ok(snap)
    }

    pub fn delete_snapshot(&self, snap_id: SnapshotId) -> FsResult<()> {
        self.meta.delete_snapshot(snap_id)
    }

    pub fn create_branch(
        &self,
        volume_id: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        self.meta.create_branch(volume_id, name, base_commit, now_ns)
    }

    pub fn clone_from_snapshot(
        &self,
        volume_id: VolumeId,
        snapshot_id: SnapshotId,
        branch_name: String,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let snap = self
            .meta
            .get_snapshot(snapshot_id)?
            .ok_or(FsError::NotFound)?;
        if snap.volume_id != volume_id {
            return Err(FsError::InvalidArgument(
                "snapshot belongs to different volume".into(),
            ));
        }
        self.meta
            .create_branch(volume_id, branch_name, snap.commit_id, now_ns)
    }

    pub fn delete_branch(&self, branch_id: BranchId) -> FsResult<()> {
        self.dirty.discard_branch(branch_id);
        self.handles.on_branch_rollback(branch_id);
        self.checkpoints
            .lock()
            .retain(|_, c| c.branch_id != branch_id);
        self.meta.delete_branch(branch_id)
    }

    /// Atomically rolls back `branch_id` to `target_commit_id`:
    /// switches `HEAD`, increments `BranchEpoch`, discards dirty buffers,
    /// invalidates ephemeral checkpoints, and fires `InvalidationHook`s so
    /// all prior-epoch open handles fail with `ESTALE` (`INV-029`).
    pub fn rollback(
        &self,
        branch_id: BranchId,
        target_commit_id: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let updated = self
            .meta
            .rollback_branch(branch_id, target_commit_id, now_ns)?;
        self.dirty.discard_branch(branch_id);
        self.handles.on_branch_rollback(branch_id);
        let stale_views: Vec<u64> = {
            let mut g = self.checkpoints.lock();
            let mut views = Vec::new();
            g.retain(|_, c| {
                if c.branch_id == branch_id {
                    views.push(c.meta_view_id);
                    false
                } else {
                    true
                }
            });
            views
        };
        for vid in stale_views {
            let _ = self.meta.drop_active_view(vid);
        }
        let hooks = self.hooks.lock().clone();
        for hook in hooks {
            hook.on_branch_rollback(branch_id, updated.epoch);
        }
        self.feed_hub.notify_rollback(branch_id, updated.epoch);
        Ok(updated)
    }

    /// `VER-013` Ephemeral Turn Checkpoint: captures `ActiveState` + dirty buffers
    /// WITHOUT `fsync`. Explicitly non-durable across power loss.
    pub fn create_ephemeral_checkpoint(
        &self,
        branch_id: BranchId,
        now_ns: u64,
    ) -> FsResult<CheckpointId> {
        let branch = self.meta.get_branch(branch_id)?.ok_or(FsError::NotFound)?;
        let meta_view_id = self.meta.capture_active_view(branch_id)?;
        let dirty_snapshot = self.dirty.capture_branch(branch_id);
        let id = CheckpointId(self.next_ckpt_id.fetch_add(1, Ordering::Relaxed));
        self.checkpoints.lock().insert(
            id,
            EphemeralCheckpointRecord {
                id,
                branch_id,
                epoch: branch.epoch,
                meta_view_id,
                dirty_snapshot,
                created_ns: now_ns,
            },
        );
        Ok(id)
    }

    /// Restores active state & dirty buffers to an `EphemeralTurnCheckpoint` without `fsync`.
    pub fn rollback_ephemeral_checkpoint(&self, checkpoint_id: CheckpointId) -> FsResult<()> {
        let ckpt = self
            .checkpoints
            .lock()
            .get(&checkpoint_id)
            .cloned()
            .ok_or(FsError::NotFound)?;
        let branch = self
            .meta
            .get_branch(ckpt.branch_id)?
            .ok_or(FsError::NotFound)?;
        if branch.epoch != ckpt.epoch {
            return Err(FsError::StaleEpoch);
        }
        self.meta
            .restore_active_view(ckpt.branch_id, ckpt.meta_view_id)?;
        self.dirty
            .restore_branch(ckpt.branch_id, ckpt.dirty_snapshot);
        Ok(())
    }

    /// Promotes an `EphemeralTurnCheckpoint` into a durable `Snapshot` (`VER-013`).
    pub fn promote_ephemeral_checkpoint(
        &self,
        checkpoint_id: CheckpointId,
        snapshot_name: String,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let ckpt = self
            .checkpoints
            .lock()
            .get(&checkpoint_id)
            .cloned()
            .ok_or(FsError::NotFound)?;
        let branch = self
            .meta
            .get_branch(ckpt.branch_id)?
            .ok_or(FsError::NotFound)?;
        if branch.epoch != ckpt.epoch {
            return Err(FsError::StaleEpoch);
        }
        if ckpt.dirty_snapshot.is_empty() {
            let snap = self.meta.promote_active_view(
                ckpt.branch_id,
                ckpt.meta_view_id,
                snapshot_name,
                now_ns,
            )?;
            if self.meta.capabilities().durable_persistence {
                self.txg.fsync_barrier(ckpt.branch_id)?;
            }
            Ok(snap)
        } else {
            self.meta
                .restore_active_view(ckpt.branch_id, ckpt.meta_view_id)?;
            self.dirty
                .restore_branch(ckpt.branch_id, ckpt.dirty_snapshot);
            self.create_snapshot(
                branch.volume_id,
                ckpt.branch_id,
                snapshot_name,
                self.meta.capabilities().durable_persistence,
                now_ns,
            )
        }
    }

    pub fn drop_ephemeral_checkpoint(&self, checkpoint_id: CheckpointId) -> FsResult<()> {
        let ckpt = self
            .checkpoints
            .lock()
            .remove(&checkpoint_id)
            .ok_or(FsError::NotFound)?;
        self.meta.drop_active_view(ckpt.meta_view_id)
    }

    /// `EVT-001` Ordered Branch Change Feed polling.
    pub fn watch_commits(
        &self,
        branch_id: BranchId,
        from_seq: u64,
        limit: usize,
    ) -> FsResult<Vec<ChangeFeedEntry>> {
        self.meta.watch_commits(branch_id, from_seq, limit)
    }

    pub fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()> {
        self.meta.register_sync_anchor(anchor)
    }

    pub fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        self.meta.remove_sync_anchor(anchor_id)
    }
}
