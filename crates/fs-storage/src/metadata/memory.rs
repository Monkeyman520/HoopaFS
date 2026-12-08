use fs_core::{
    BackendCapabilities, BlobId, BlobState, BranchEpoch, BranchId, BranchMeta, ChangeFeedEntry,
    ChangeSummary, CommitId, CommitNode, CommitOutcome, CommitTreeExport, FsError, FsResult,
    InodeId, InodeMeta, LocationGeneration, LogicalLineageId, MergeSessionId, MetadataMemoryStats,
    MetadataStore, MutationPlan, ObjectRecord, OperationId, PhysicalLocation, PoolId,
    ReaddirCookie, ReaddirPage, RetentionRoots, SnapshotId, SnapshotMeta, StagedMergeSession,
    SyncAnchor, VolumeId,
};
use parking_lot::RwLock;

use crate::metadata::common::{EphemeralView, MetadataCoreState};

/// Pure in-memory MetadataStore explicitly declaring `durable_persistence = false`.
pub struct MemoryMetadataStore {
    state: RwLock<MetadataCoreState>,
}

impl MemoryMetadataStore {
    pub fn new(pool_id: PoolId) -> Self {
        Self {
            state: RwLock::new(MetadataCoreState::new(pool_id)),
        }
    }
}

impl MetadataStore for MemoryMetadataStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: false,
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
        self.state.read().pool_id
    }

    fn init_volume(
        &self,
        volume_id: VolumeId,
        root_mode: u32,
        now_ns: u64,
    ) -> FsResult<(BranchId, CommitId)> {
        self.state.write().init_volume(volume_id, root_mode, now_ns)
    }

    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        self.state.write().apply_plan(plan)
    }

    fn lookup_operation(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
    ) -> FsResult<Option<CommitOutcome>> {
        self.state.read().lookup_operation(op_id, payload_digest)
    }

    fn sync_durable(&self) -> FsResult<u64> {
        Ok(self.state.write().mark_all_durable())
    }

    fn get_inode(&self, branch: BranchId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let g = self.state.read();
        let b = g.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(b.inodes.get(&inode.0).cloned())
    }

    fn get_inode_at_commit(&self, commit: CommitId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let g = self.state.read();
        let c = g.commits.get(&commit).ok_or(FsError::NotFound)?;
        Ok(c.inodes.get(&inode.0).cloned())
    }

    fn lookup_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.state.read();
        let b = g.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(b.dentries.get(&(parent.0, name.to_string())).map(|id| InodeId(*id)))
    }

    fn lookup_dentry_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.state.read();
        let c = g.commits.get(&commit).ok_or(FsError::NotFound)?;
        Ok(c.dentries.get(&(parent.0, name.to_string())).map(|id| InodeId(*id)))
    }

    fn readdir(
        &self,
        branch: BranchId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.state.read().readdir(branch, parent, cookie, limit)
    }

    fn readdir_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.state
            .read()
            .readdir_at_commit(commit, parent, cookie, limit)
    }

    fn get_branch(&self, branch: BranchId) -> FsResult<Option<BranchMeta>> {
        Ok(self.state.read().branches.get(&branch).map(|b| b.meta.clone()))
    }

    fn list_branches(&self, volume: VolumeId) -> FsResult<Vec<BranchMeta>> {
        Ok(self
            .state
            .read()
            .branches
            .values()
            .filter(|b| b.meta.volume_id == volume)
            .map(|b| b.meta.clone())
            .collect())
    }

    fn get_commit(&self, commit: CommitId) -> FsResult<Option<CommitNode>> {
        Ok(self.state.read().commits.get(&commit).map(|c| c.node.clone()))
    }

    fn get_snapshot(&self, snap: SnapshotId) -> FsResult<Option<SnapshotMeta>> {
        Ok(self.state.read().snapshots.get(&snap).cloned())
    }

    fn list_snapshots(&self, volume: VolumeId) -> FsResult<Vec<SnapshotMeta>> {
        Ok(self
            .state
            .read()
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
        _durable: bool,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        self.state
            .write()
            .create_snapshot(volume_id, branch_id, name, false, now_ns)
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        self.state
            .write()
            .snapshots
            .remove(&snap)
            .map(|_| ())
            .ok_or(FsError::NotFound)
    }

    fn create_branch(
        &self,
        volume_id: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        self.state
            .write()
            .create_branch(volume_id, name, base_commit, now_ns)
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let mut g = self.state.write();
        g.branches.remove(&branch).ok_or(FsError::NotFound)?;
        g.feeds.remove(&branch);
        Ok(())
    }

    fn rollback_branch(
        &self,
        branch: BranchId,
        target_commit: CommitId,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        self.state.write().rollback_branch(branch, target_commit)
    }

    fn publish_commit(
        &self,
        branch: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        self.state
            .write()
            .publish_commit(branch, message, summary, now_ns)
    }

    fn watch_commits(
        &self,
        branch: BranchId,
        from_seq: u64,
        limit: usize,
    ) -> FsResult<Vec<ChangeFeedEntry>> {
        self.state.read().watch_commits(branch, from_seq, limit)
    }

    fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()> {
        self.state.write().sync_anchors.insert(anchor.anchor_id, anchor);
        Ok(())
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        self.state
            .write()
            .sync_anchors
            .remove(&anchor_id)
            .map(|_| ())
            .ok_or(FsError::NotFound)
    }

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>> {
        Ok(self.state.read().objects.get(&blob_id).cloned())
    }

    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> {
        Ok(self.state.read().objects.values().cloned().collect())
    }

    fn put_object(&self, record: ObjectRecord) -> FsResult<()> {
        self.state.write().objects.insert(record.blob_id, record);
        Ok(())
    }

    fn transition_object_state(
        &self,
        blob_id: BlobId,
        expected: BlobState,
        next: BlobState,
    ) -> FsResult<ObjectRecord> {
        let mut g = self.state.write();
        let rec = g.objects.get_mut(&blob_id).ok_or(FsError::NotFound)?;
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
        Ok(rec.clone())
    }

    fn update_object_location(
        &self,
        blob_id: BlobId,
        expected_gen: LocationGeneration,
        new_location: PhysicalLocation,
    ) -> FsResult<ObjectRecord> {
        let mut g = self.state.write();
        let rec = g.objects.get_mut(&blob_id).ok_or(FsError::NotFound)?;
        if rec.location.location_gen != expected_gen {
            return Err(FsError::Conflict("location_gen mismatch".into()));
        }
        rec.location = new_location;
        Ok(rec.clone())
    }

    fn collect_retention_roots(
        &self,
        pinned_inodes: &[InodeId],
        pinned_blobs: &[BlobId],
    ) -> FsResult<RetentionRoots> {
        Ok(self
            .state
            .read()
            .collect_retention_roots(pinned_inodes, pinned_blobs))
    }

    fn capture_active_view(&self, branch: BranchId) -> FsResult<u64> {
        let mut g = self.state.write();
        let b = g.branches.get(&branch).ok_or(FsError::NotFound)?.clone();
        let id = g.next_view_id;
        g.next_view_id += 1;
        g.ephemeral_views.insert(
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
        let mut g = self.state.write();
        let view = g
            .ephemeral_views
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if view.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view belongs to different branch".into(),
            ));
        }
        let b = g.branches.get_mut(&branch).ok_or(FsError::NotFound)?;
        b.inodes = view.inodes;
        b.dentries = view.dentries;
        b.meta.active_rev += 1;
        Ok(())
    }

    fn drop_active_view(&self, view_id: u64) -> FsResult<()> {
        self.state.write().ephemeral_views.remove(&view_id);
        Ok(())
    }

    fn promote_active_view(
        &self,
        branch: BranchId,
        view_id: u64,
        name: String,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let mut g = self.state.write();
        let view = g
            .ephemeral_views
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if view.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view belongs to different branch".into(),
            ));
        }
        let vol_id = g.branches.get(&branch).ok_or(FsError::NotFound)?.meta.volume_id;
        let commit_id = CommitId(g.alloc_id(1));
        let lineage_id = LogicalLineageId(g.alloc_id(1));
        let head = g.branches.get(&branch).unwrap().meta.head_commit;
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
        g.commits.insert(
            commit_id,
            crate::metadata::common::CommitTreeSnapshot {
                node: commit_node,
                inodes: view.inodes,
                dentries: view.dentries,
            },
        );
        let snap_id = SnapshotId(g.alloc_id(1));
        let snap = SnapshotMeta {
            id: snap_id,
            volume_id: vol_id,
            origin_branch: branch,
            commit_id,
            name,
            durable: false,
            created_ns: now_ns,
        };
        g.snapshots.insert(snap_id, snap.clone());
        Ok(snap)
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        Ok(self.state.write().alloc_id(count))
    }

    fn memory_stats(&self) -> MetadataMemoryStats {
        self.state.read().memory_stats()
    }

    fn durable_revision(&self) -> u64 {
        self.state.read().durable_rev
    }

    fn active_revision(&self, branch: BranchId) -> FsResult<u64> {
        self.state
            .read()
            .branches
            .get(&branch)
            .map(|b| b.meta.active_rev)
            .ok_or(FsError::NotFound)
    }

    fn verify_integrity(&self) -> FsResult<Vec<String>> {
        self.state.read().verify_integrity()
    }

    fn list_volumes(&self) -> FsResult<Vec<VolumeId>> {
        Ok(self.state.read().list_volumes())
    }

    fn list_commits(&self, volume: VolumeId) -> FsResult<Vec<CommitNode>> {
        Ok(self.state.read().list_commits(volume))
    }

    fn list_sync_anchors(&self, volume: VolumeId) -> FsResult<Vec<SyncAnchor>> {
        Ok(self.state.read().list_sync_anchors(volume))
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
        let mut g = self.state.write();
        let b_vol = g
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
        g.publish_commit_with_lineage(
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
        self.state
            .write()
            .publish_merge_commit(volume, branch, parents, message, summary, now_ns)
    }

    fn put_merge_session(&self, session: StagedMergeSession) -> FsResult<()> {
        self.state.write().put_merge_session(session);
        Ok(())
    }

    fn get_merge_session(&self, session_id: MergeSessionId) -> FsResult<Option<StagedMergeSession>> {
        Ok(self.state.read().get_merge_session(session_id))
    }

    fn list_merge_sessions(&self, branch: Option<BranchId>) -> FsResult<Vec<StagedMergeSession>> {
        Ok(self.state.read().list_merge_sessions(branch))
    }

    fn delete_merge_session(&self, session_id: MergeSessionId) -> FsResult<bool> {
        Ok(self.state.write().delete_merge_session(session_id))
    }

    fn export_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        self.state.read().export_commit_tree(commit)
    }

    fn import_commit_snapshot(&self, export: CommitTreeExport) -> FsResult<()> {
        self.state.write().import_commit_snapshot(export)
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
        self.state.write().advance_branch_head_checked(
            branch,
            expected_head,
            expected_epoch,
            new_head,
            summary,
            now_ns,
        )
    }
}
