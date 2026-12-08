use fs_core::{
    BackendCapabilities, BlobId, BlobState, BranchEpoch, BranchId, BranchMeta, ChangeFeedEntry,
    ChangeSummary, CommitId, CommitNode, CommitOutcome, CommitTreeExport, FsError, FsResult,
    InodeId, InodeMeta, LeaseGrant, LeaseGuard, LocationGeneration, LogicalLineageId,
    MergeSessionId, MetadataMemoryStats, MetadataStore, MutationBounds, MutationPlan, NodeId,
    ObjectRecord, OperationId, PhysicalLocation, PoolId, ReaddirCookie, ReaddirPage,
    ReadConsistency, RetentionRoots, SnapshotId, SnapshotMeta, StagedMergeSession, SyncAnchor,
    VolumeId, now_unix_ns,
};
use fs_storage::{RouteDMetadataStore, RouteDWalOp};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

use crate::lease::{LeaseManager, lease_record_to_grant};
use crate::transport::{
    ClusterHandler, ClusterRpcRequest, ClusterRpcResponse, ClusterTransport, MetaMutateOp,
    MetaMutateResult, MetaReadOp, MetaReadResult,
};

/// Server-side Stage 7A remote metadata node backed by `RouteDMetadataStore`,
/// `LeaseManager`, and `MutationBounds`.
pub struct RemoteMetadataServer {
    meta: Arc<RouteDMetadataStore>,
    leases: Arc<LeaseManager>,
    bounds: MutationBounds,
}

impl RemoteMetadataServer {
    pub fn new(
        meta: Arc<RouteDMetadataStore>,
        leases: Arc<LeaseManager>,
        bounds: MutationBounds,
    ) -> Self {
        Self {
            meta,
            leases,
            bounds,
        }
    }

    pub fn meta(&self) -> &Arc<RouteDMetadataStore> {
        &self.meta
    }

    pub fn leases(&self) -> &Arc<LeaseManager> {
        &self.leases
    }

    fn require_branch_lease(&self, branch_id: BranchId, lease: Option<LeaseGuard>) -> FsResult<()> {
        let guard = lease.ok_or_else(|| FsError::StaleLease {
            lease_id: 0,
            fencing_token: 0,
            reason: format!("missing lease guard for mutation on {:?}", branch_id),
        })?;
        self.leases.validate_lease(branch_id, guard)?;
        Ok(())
    }

    pub fn handle_read(&self, op: MetaReadOp) -> FsResult<MetaReadResult> {
        let m = self.meta.as_ref();
        match op {
            MetaReadOp::PoolId => Ok(MetaReadResult::PoolId(m.pool_id())),
            MetaReadOp::DurableRevision => Ok(MetaReadResult::U64(m.durable_revision())),
            MetaReadOp::ActiveRevision(b) => Ok(MetaReadResult::U64(m.active_revision(b)?)),
            MetaReadOp::MemoryStats => Ok(MetaReadResult::Stats(m.memory_stats())),
            MetaReadOp::VerifyIntegrity => Ok(MetaReadResult::Strings(m.verify_integrity()?)),
            MetaReadOp::ListVolumes => Ok(MetaReadResult::Volumes(m.list_volumes()?)),
            MetaReadOp::ListCommits(v) => Ok(MetaReadResult::Commits(m.list_commits(v)?)),
            MetaReadOp::ListSyncAnchors(v) => Ok(MetaReadResult::Anchors(m.list_sync_anchors(v)?)),
            MetaReadOp::GetInode { branch, inode } => {
                Ok(MetaReadResult::Inode(m.get_inode(branch, inode)?))
            }
            MetaReadOp::GetInodeAtCommit { commit, inode } => {
                Ok(MetaReadResult::Inode(m.get_inode_at_commit(commit, inode)?))
            }
            MetaReadOp::LookupDentry {
                branch,
                parent,
                name,
            } => Ok(MetaReadResult::OptInodeId(
                m.lookup_dentry(branch, parent, &name)?,
            )),
            MetaReadOp::LookupDentryAtCommit {
                commit,
                parent,
                name,
            } => Ok(MetaReadResult::OptInodeId(
                m.lookup_dentry_at_commit(commit, parent, &name)?,
            )),
            MetaReadOp::Readdir {
                branch,
                parent,
                cookie,
                limit,
            } => Ok(MetaReadResult::Readdir(m.readdir(
                branch,
                parent,
                cookie.as_ref(),
                limit,
            )?)),
            MetaReadOp::ReaddirAtCommit {
                commit,
                parent,
                cookie,
                limit,
            } => Ok(MetaReadResult::Readdir(m.readdir_at_commit(
                commit,
                parent,
                cookie.as_ref(),
                limit,
            )?)),
            MetaReadOp::GetBranch(b) => Ok(MetaReadResult::Branch(m.get_branch(b)?)),
            MetaReadOp::ListBranches(v) => Ok(MetaReadResult::Branches(m.list_branches(v)?)),
            MetaReadOp::GetCommit(c) => Ok(MetaReadResult::Commit(m.get_commit(c)?)),
            MetaReadOp::GetSnapshot(s) => Ok(MetaReadResult::Snapshot(m.get_snapshot(s)?)),
            MetaReadOp::ListSnapshots(v) => Ok(MetaReadResult::Snapshots(m.list_snapshots(v)?)),
            MetaReadOp::WatchCommits {
                branch,
                from_seq,
                limit,
            } => Ok(MetaReadResult::Feed(m.watch_commits(branch, from_seq, limit)?)),
            MetaReadOp::GetObject(bid) => Ok(MetaReadResult::Object(m.get_object(bid)?)),
            MetaReadOp::ListObjects => Ok(MetaReadResult::Objects(m.list_objects()?)),
            MetaReadOp::CollectRetentionRoots {
                pinned_inodes,
                pinned_blobs,
            } => Ok(MetaReadResult::Retention(
                m.collect_retention_roots(&pinned_inodes, &pinned_blobs)?,
            )),
            MetaReadOp::GetMergeSession(sid) => {
                Ok(MetaReadResult::MergeSession(m.get_merge_session(sid)?))
            }
            MetaReadOp::ListMergeSessions(b) => {
                Ok(MetaReadResult::MergeSessions(m.list_merge_sessions(b)?))
            }
            MetaReadOp::ExportCommitTree(c) => {
                Ok(MetaReadResult::CommitExport(m.export_commit_tree(c)?))
            }
        }
    }

    pub fn handle_mutate(
        &self,
        lease: Option<LeaseGuard>,
        op: MetaMutateOp,
    ) -> FsResult<MetaMutateResult> {
        let m = self.meta.as_ref();
        match op {
            MetaMutateOp::InitVolume {
                volume_id,
                root_mode,
                now_ns,
            } => {
                let (branch_id, commit_id) = m.init_volume(volume_id, root_mode, now_ns)?;
                Ok(MetaMutateResult::InitVolume {
                    branch_id,
                    commit_id,
                })
            }
            MetaMutateOp::ApplyPlan(plan) => {
                self.bounds.validate_plan(&plan)?;
                self.require_branch_lease(plan.branch_id, lease)?;
                let out = m.apply_plan(plan)?;
                Ok(MetaMutateResult::CommitOutcome(out))
            }
            MetaMutateOp::SyncDurable => Ok(MetaMutateResult::U64(m.sync_durable()?)),
            MetaMutateOp::CreateSnapshot {
                volume_id,
                branch_id,
                name,
                durable,
                now_ns,
            } => {
                self.require_branch_lease(branch_id, lease)?;
                let snap = m.create_snapshot(volume_id, branch_id, name, durable, now_ns)?;
                Ok(MetaMutateResult::Snapshot(snap))
            }
            MetaMutateOp::DeleteSnapshot(snap) => {
                m.delete_snapshot(snap)?;
                Ok(MetaMutateResult::Unit)
            }
            MetaMutateOp::CreateBranch {
                volume_id,
                name,
                base_commit,
                now_ns,
            } => {
                let b = m.create_branch(volume_id, name, base_commit, now_ns)?;
                Ok(MetaMutateResult::Branch(b))
            }
            MetaMutateOp::DeleteBranch(b) => {
                self.require_branch_lease(b, lease)?;
                m.delete_branch(b)?;
                self.leases.revoke_branch_all(b);
                Ok(MetaMutateResult::Unit)
            }
            MetaMutateOp::RollbackBranch {
                branch_id,
                target_commit,
                now_ns,
            } => {
                self.require_branch_lease(branch_id, lease)?;
                let b = m.rollback_branch(branch_id, target_commit, now_ns)?;
                Ok(MetaMutateResult::Branch(b))
            }
            MetaMutateOp::PublishCommit {
                branch_id,
                message,
                summary,
                now_ns,
            } => {
                self.require_branch_lease(branch_id, lease)?;
                let c = m.publish_commit(branch_id, message, summary, now_ns)?;
                Ok(MetaMutateResult::Commit(c))
            }
            MetaMutateOp::RegisterSyncAnchor(anc) => {
                m.register_sync_anchor(anc)?;
                Ok(MetaMutateResult::Unit)
            }
            MetaMutateOp::RemoveSyncAnchor(id) => {
                m.remove_sync_anchor(id)?;
                Ok(MetaMutateResult::Unit)
            }
            MetaMutateOp::PutObject(rec) => {
                m.put_object(rec)?;
                Ok(MetaMutateResult::Unit)
            }
            MetaMutateOp::TransitionObjectState {
                blob_id,
                expected,
                next,
            } => {
                let rec = m.transition_object_state(blob_id, expected, next)?;
                Ok(MetaMutateResult::Object(rec))
            }
            MetaMutateOp::UpdateObjectLocation {
                blob_id,
                expected_gen,
                new_location,
            } => {
                let rec = m.update_object_location(blob_id, expected_gen, new_location)?;
                Ok(MetaMutateResult::Object(rec))
            }
            MetaMutateOp::AllocateIds(cnt) => Ok(MetaMutateResult::U64(m.allocate_ids(cnt)?)),
            MetaMutateOp::PublishRestoredCommit {
                volume_id,
                branch_id,
                parents,
                lineage_id,
                message,
                created_ns,
            } => {
                self.require_branch_lease(branch_id, lease)?;
                let c = m.publish_restored_commit(
                    volume_id,
                    branch_id,
                    parents,
                    lineage_id,
                    message,
                    created_ns,
                )?;
                Ok(MetaMutateResult::Commit(c))
            }
            MetaMutateOp::PublishMergeCommit {
                volume_id,
                branch_id,
                parents,
                message,
                summary,
                now_ns,
            } => {
                self.require_branch_lease(branch_id, lease)?;
                let c = m.publish_merge_commit(
                    volume_id,
                    branch_id,
                    parents,
                    message,
                    summary,
                    now_ns,
                )?;
                Ok(MetaMutateResult::Commit(c))
            }
            MetaMutateOp::PutMergeSession(s) => {
                self.require_branch_lease(s.target_branch, lease)?;
                m.put_merge_session(s)?;
                Ok(MetaMutateResult::Unit)
            }
            MetaMutateOp::DeleteMergeSession(sid) => {
                Ok(MetaMutateResult::Bool(m.delete_merge_session(sid)?))
            }
            MetaMutateOp::ImportCommitSnapshot(exp) => {
                m.import_commit_snapshot(exp)?;
                Ok(MetaMutateResult::Unit)
            }
            MetaMutateOp::AdvanceBranchHeadChecked {
                branch_id,
                expected_head,
                expected_epoch,
                new_head,
                summary,
                now_ns,
            } => {
                self.require_branch_lease(branch_id, lease)?;
                let b = m.advance_branch_head_checked(
                    branch_id,
                    expected_head,
                    expected_epoch,
                    new_head,
                    summary,
                    now_ns,
                )?;
                Ok(MetaMutateResult::Branch(b))
            }
        }
    }
}

impl ClusterHandler for RemoteMetadataServer {
    fn handle_rpc(&self, _from: NodeId, req: ClusterRpcRequest) -> FsResult<ClusterRpcResponse> {
        match req {
            ClusterRpcRequest::LeaseAcquire {
                branch_id,
                holder,
                ttl_ms,
                ..
            } => {
                let rec = self.leases.acquire_lease(branch_id, holder, ttl_ms, 0)?;
                let _ = self
                    .meta
                    .apply_replicated_wal_op(RouteDWalOp::RecordLease(rec.clone()))?;
                Ok(ClusterRpcResponse::Lease(lease_record_to_grant(&rec)))
            }
            ClusterRpcRequest::LeaseRenew {
                lease_id,
                fencing_token,
                branch_id,
                holder,
                ttl_ms,
                ..
            } => {
                let rec = self.leases.renew_lease(
                    branch_id,
                    lease_id,
                    fencing_token,
                    holder,
                    ttl_ms,
                )?;
                let _ = self
                    .meta
                    .apply_replicated_wal_op(RouteDWalOp::RecordLease(rec.clone()))?;
                Ok(ClusterRpcResponse::Lease(lease_record_to_grant(&rec)))
            }
            ClusterRpcRequest::LeaseRevoke {
                branch_id,
                lease_id,
                fencing_token,
                ..
            } => {
                self.leases.revoke_lease(branch_id, lease_id, fencing_token)?;
                let _ = self.meta.apply_replicated_wal_op(RouteDWalOp::RevokeLease {
                    branch_id,
                    lease_id,
                    fencing_token,
                })?;
                Ok(ClusterRpcResponse::Unit)
            }
            ClusterRpcRequest::LeaseGet { branch_id, .. } => {
                Ok(ClusterRpcResponse::OptLease(self.leases.get_lease(branch_id)))
            }
            ClusterRpcRequest::MetaRead { op, .. } => {
                Ok(ClusterRpcResponse::MetaRead(self.handle_read(op)?))
            }
            ClusterRpcRequest::MetaMutate { lease, op, .. } => {
                Ok(ClusterRpcResponse::MetaMutate(self.handle_mutate(lease, op)?))
            }
            ClusterRpcRequest::MetaLookupOp {
                op_id,
                payload_digest,
                ..
            } => Ok(ClusterRpcResponse::OpLookup(
                self.meta.lookup_operation(op_id, payload_digest)?,
            )),
            other => Err(FsError::CapabilityUnsupported(format!(
                "RemoteMetadataServer does not handle {:?}",
                other
            ))),
        }
    }
}

/// Client-side `MetadataStore` proxy (`RemoteMetadataBackend`) with per-`Branch` lease tracking,
/// local dirty/read-cache invalidation on `StaleLease` (`INV-029`), bounded `MutationPlan` validation,
/// and `OperationId`-based `Unknown` outcome recovery (`INV-024`).
pub struct RemoteMetadataBackend {
    client_id: NodeId,
    server_id: NodeId,
    pool_id: PoolId,
    transport: Arc<dyn ClusterTransport>,
    bounds: MutationBounds,
    lease_ttl_ms: u64,
    consistency: ReadConsistency,
    leases: Mutex<HashMap<BranchId, LeaseGrant>>,
    dirty_branch_cache: Mutex<HashMap<BranchId, Vec<String>>>,
    next_ephemeral_view: Mutex<u64>,
    ephemeral_views: Mutex<HashMap<u64, BranchId>>,
}

impl RemoteMetadataBackend {
    pub fn new(
        client_id: NodeId,
        server_id: NodeId,
        pool_id: PoolId,
        transport: Arc<dyn ClusterTransport>,
    ) -> Self {
        Self {
            client_id,
            server_id,
            pool_id,
            transport,
            bounds: MutationBounds::default(),
            lease_ttl_ms: 5_000,
            consistency: ReadConsistency::Linearizable,
            leases: Mutex::new(HashMap::new()),
            dirty_branch_cache: Mutex::new(HashMap::new()),
            next_ephemeral_view: Mutex::new(1),
            ephemeral_views: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_bounds(mut self, bounds: MutationBounds) -> Self {
        self.bounds = bounds;
        self
    }

    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = ttl_ms.max(1);
        self
    }

    pub fn with_consistency(mut self, consistency: ReadConsistency) -> Self {
        self.consistency = consistency;
        self
    }

    pub fn record_dirty_key(&self, branch_id: BranchId, key: impl Into<String>) {
        self.dirty_branch_cache
            .lock()
            .entry(branch_id)
            .or_default()
            .push(key.into());
    }

    pub fn dirty_key_count(&self, branch_id: BranchId) -> usize {
        self.dirty_branch_cache
            .lock()
            .get(&branch_id)
            .map(|v| v.len())
            .unwrap_or(0)
    }

    pub fn purge_branch_cache(&self, branch_id: BranchId) {
        self.leases.lock().remove(&branch_id);
        self.dirty_branch_cache.lock().remove(&branch_id);
    }

    pub fn inject_stale_lease(&self, grant: LeaseGrant) {
        self.leases.lock().insert(grant.branch_id, grant);
    }

    pub fn current_lease(&self, branch_id: BranchId) -> Option<LeaseGrant> {
        self.leases.lock().get(&branch_id).cloned()
    }

    pub fn acquire_branch_lease(&self, branch_id: BranchId) -> FsResult<LeaseGrant> {
        let resp = self.transport.send_rpc(
            self.client_id,
            self.server_id,
            ClusterRpcRequest::LeaseAcquire {
                shard_id: None,
                branch_id,
                holder: self.client_id,
                ttl_ms: self.lease_ttl_ms,
                now_ns: now_unix_ns(),
            },
        )?;
        match resp {
            ClusterRpcResponse::Lease(grant) => {
                self.leases.lock().insert(branch_id, grant.clone());
                Ok(grant)
            }
            _ => Err(FsError::Io("unexpected lease acquire response".into())),
        }
    }

    pub fn renew_branch_lease(&self, branch_id: BranchId) -> FsResult<LeaseGrant> {
        let existing = self.leases.lock().get(&branch_id).cloned().ok_or_else(|| {
            FsError::StaleLease {
                lease_id: 0,
                fencing_token: 0,
                reason: "no cached lease to renew".into(),
            }
        })?;
        let resp = self.transport.send_rpc(
            self.client_id,
            self.server_id,
            ClusterRpcRequest::LeaseRenew {
                shard_id: None,
                lease_id: existing.lease_id,
                fencing_token: existing.fencing_token,
                branch_id,
                holder: self.client_id,
                ttl_ms: self.lease_ttl_ms,
                now_ns: now_unix_ns(),
            },
        );
        match resp {
            Ok(ClusterRpcResponse::Lease(grant)) => {
                self.leases.lock().insert(branch_id, grant.clone());
                Ok(grant)
            }
            Ok(_) => Err(FsError::Io("unexpected lease renew response".into())),
            Err(e @ FsError::StaleLease { .. }) => {
                self.purge_branch_cache(branch_id);
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    pub fn revoke_branch_lease(&self, branch_id: BranchId) -> FsResult<()> {
        let Some(existing) = self.leases.lock().get(&branch_id).cloned() else {
            return Ok(());
        };
        self.transport.send_rpc(
            self.client_id,
            self.server_id,
            ClusterRpcRequest::LeaseRevoke {
                shard_id: None,
                branch_id,
                lease_id: existing.lease_id,
                fencing_token: existing.fencing_token,
            },
        )?;
        self.purge_branch_cache(branch_id);
        Ok(())
    }

    fn lease_guard_for(&self, branch_id: BranchId) -> FsResult<LeaseGuard> {
        if let Some(g) = self.leases.lock().get(&branch_id).cloned() {
            if !g.revoked {
                return Ok(LeaseGuard {
                    lease_id: g.lease_id,
                    fencing_token: g.fencing_token,
                });
            }
        }
        let g = self.acquire_branch_lease(branch_id)?;
        Ok(LeaseGuard {
            lease_id: g.lease_id,
            fencing_token: g.fencing_token,
        })
    }

    fn read_rpc(&self, op: MetaReadOp) -> FsResult<MetaReadResult> {
        match self.transport.send_rpc(
            self.client_id,
            self.server_id,
            ClusterRpcRequest::MetaRead {
                shard_id: None,
                consistency: self.consistency,
                op,
            },
        )? {
            ClusterRpcResponse::MetaRead(r) => Ok(r),
            _ => Err(FsError::Io("unexpected read rpc response".into())),
        }
    }

    fn mutate_rpc(&self, branch_hint: Option<BranchId>, op: MetaMutateOp) -> FsResult<MetaMutateResult> {
        let lease = match branch_hint {
            Some(bid) => Some(self.lease_guard_for(bid)?),
            None => None,
        };
        let res = self.transport.send_rpc(
            self.client_id,
            self.server_id,
            ClusterRpcRequest::MetaMutate {
                shard_id: None,
                lease,
                op,
            },
        );
        match res {
            Ok(ClusterRpcResponse::MetaMutate(r)) => Ok(r),
            Ok(_) => Err(FsError::Io("unexpected mutate rpc response".into())),
            Err(e @ FsError::StaleLease { .. }) | Err(e @ FsError::StaleEpoch) => {
                if let Some(bid) = branch_hint {
                    self.purge_branch_cache(bid);
                }
                Err(e)
            }
            Err(e) => Err(e),
        }
    }
}

impl MetadataStore for RemoteMetadataBackend {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: true,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: false,
            supports_snapshots: true,
            supports_remote_metadata: true,
            supports_leases_and_fencing: true,
            ..Default::default()
        }
    }

    fn pool_id(&self) -> PoolId {
        self.pool_id
    }

    fn init_volume(&self, volume_id: VolumeId, root_mode: u32, now_ns: u64) -> FsResult<(BranchId, CommitId)> {
        match self.mutate_rpc(
            None,
            MetaMutateOp::InitVolume {
                volume_id,
                root_mode,
                now_ns,
            },
        )? {
            MetaMutateResult::InitVolume {
                branch_id,
                commit_id,
            } => Ok((branch_id, commit_id)),
            _ => Err(FsError::Io("unexpected init_volume response".into())),
        }
    }

    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        self.bounds.validate_plan(&plan)?;
        let op_id = plan.op_id;
        let digest = plan.payload_digest;
        let branch_id = plan.branch_id;
        match self.mutate_rpc(Some(branch_id), MetaMutateOp::ApplyPlan(plan)) {
            Ok(MetaMutateResult::CommitOutcome(CommitOutcome::Unknown { .. }))
            | Err(FsError::UnknownOutcome(_)) => {
                if let Some(resolved) = self.lookup_operation(op_id, digest)? {
                    Ok(resolved)
                } else {
                    Ok(CommitOutcome::Unknown { op_id })
                }
            }
            Ok(MetaMutateResult::CommitOutcome(out)) => Ok(out),
            Ok(_) => Err(FsError::Io("unexpected apply_plan response".into())),
            Err(e) => Err(e),
        }
    }

    fn lookup_operation(&self, op_id: OperationId, payload_digest: [u8; 32]) -> FsResult<Option<CommitOutcome>> {
        match self.transport.send_rpc(
            self.client_id,
            self.server_id,
            ClusterRpcRequest::MetaLookupOp {
                shard_id: None,
                op_id,
                payload_digest,
            },
        )? {
            ClusterRpcResponse::OpLookup(out) => Ok(out),
            _ => Err(FsError::Io("unexpected lookup_operation response".into())),
        }
    }

    fn sync_durable(&self) -> FsResult<u64> {
        match self.mutate_rpc(None, MetaMutateOp::SyncDurable)? {
            MetaMutateResult::U64(v) => Ok(v),
            _ => Err(FsError::Io("unexpected sync_durable response".into())),
        }
    }

    fn get_inode(&self, branch: BranchId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        match self.read_rpc(MetaReadOp::GetInode { branch, inode })? {
            MetaReadResult::Inode(v) => Ok(v),
            _ => Err(FsError::Io("unexpected get_inode response".into())),
        }
    }

    fn get_inode_at_commit(&self, commit: CommitId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        match self.read_rpc(MetaReadOp::GetInodeAtCommit { commit, inode })? {
            MetaReadResult::Inode(v) => Ok(v),
            _ => Err(FsError::Io("unexpected get_inode_at_commit response".into())),
        }
    }

    fn lookup_dentry(&self, branch: BranchId, parent: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        match self.read_rpc(MetaReadOp::LookupDentry {
            branch,
            parent,
            name: name.to_string(),
        })? {
            MetaReadResult::OptInodeId(v) => Ok(v),
            _ => Err(FsError::Io("unexpected lookup_dentry response".into())),
        }
    }

    fn lookup_dentry_at_commit(&self, commit: CommitId, parent: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        match self.read_rpc(MetaReadOp::LookupDentryAtCommit {
            commit,
            parent,
            name: name.to_string(),
        })? {
            MetaReadResult::OptInodeId(v) => Ok(v),
            _ => Err(FsError::Io("unexpected lookup_dentry_at_commit response".into())),
        }
    }

    fn readdir(&self, branch: BranchId, parent: InodeId, cookie: Option<&ReaddirCookie>, limit: usize) -> FsResult<ReaddirPage> {
        match self.read_rpc(MetaReadOp::Readdir {
            branch,
            parent,
            cookie: cookie.cloned(),
            limit,
        })? {
            MetaReadResult::Readdir(p) => Ok(p),
            _ => Err(FsError::Io("unexpected readdir response".into())),
        }
    }

    fn readdir_at_commit(&self, commit: CommitId, parent: InodeId, cookie: Option<&ReaddirCookie>, limit: usize) -> FsResult<ReaddirPage> {
        match self.read_rpc(MetaReadOp::ReaddirAtCommit {
            commit,
            parent,
            cookie: cookie.cloned(),
            limit,
        })? {
            MetaReadResult::Readdir(p) => Ok(p),
            _ => Err(FsError::Io("unexpected readdir_at_commit response".into())),
        }
    }

    fn get_branch(&self, branch: BranchId) -> FsResult<Option<BranchMeta>> {
        match self.read_rpc(MetaReadOp::GetBranch(branch))? {
            MetaReadResult::Branch(b) => Ok(b),
            _ => Err(FsError::Io("unexpected get_branch response".into())),
        }
    }

    fn list_branches(&self, volume: VolumeId) -> FsResult<Vec<BranchMeta>> {
        match self.read_rpc(MetaReadOp::ListBranches(volume))? {
            MetaReadResult::Branches(b) => Ok(b),
            _ => Err(FsError::Io("unexpected list_branches response".into())),
        }
    }

    fn get_commit(&self, commit: CommitId) -> FsResult<Option<CommitNode>> {
        match self.read_rpc(MetaReadOp::GetCommit(commit))? {
            MetaReadResult::Commit(c) => Ok(c),
            _ => Err(FsError::Io("unexpected get_commit response".into())),
        }
    }

    fn get_snapshot(&self, snap: SnapshotId) -> FsResult<Option<SnapshotMeta>> {
        match self.read_rpc(MetaReadOp::GetSnapshot(snap))? {
            MetaReadResult::Snapshot(s) => Ok(s),
            _ => Err(FsError::Io("unexpected get_snapshot response".into())),
        }
    }

    fn list_snapshots(&self, volume: VolumeId) -> FsResult<Vec<SnapshotMeta>> {
        match self.read_rpc(MetaReadOp::ListSnapshots(volume))? {
            MetaReadResult::Snapshots(s) => Ok(s),
            _ => Err(FsError::Io("unexpected list_snapshots response".into())),
        }
    }

    fn create_snapshot(&self, volume: VolumeId, branch: BranchId, name: String, durable: bool, now_ns: u64) -> FsResult<SnapshotMeta> {
        match self.mutate_rpc(
            Some(branch),
            MetaMutateOp::CreateSnapshot {
                volume_id: volume,
                branch_id: branch,
                name,
                durable,
                now_ns,
            },
        )? {
            MetaMutateResult::Snapshot(s) => Ok(s),
            _ => Err(FsError::Io("unexpected create_snapshot response".into())),
        }
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        self.mutate_rpc(None, MetaMutateOp::DeleteSnapshot(snap))?;
        Ok(())
    }

    fn create_branch(&self, volume: VolumeId, name: String, base_commit: CommitId, now_ns: u64) -> FsResult<BranchMeta> {
        match self.mutate_rpc(
            None,
            MetaMutateOp::CreateBranch {
                volume_id: volume,
                name,
                base_commit,
                now_ns,
            },
        )? {
            MetaMutateResult::Branch(b) => Ok(b),
            _ => Err(FsError::Io("unexpected create_branch response".into())),
        }
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        self.mutate_rpc(Some(branch), MetaMutateOp::DeleteBranch(branch))?;
        self.purge_branch_cache(branch);
        Ok(())
    }

    fn rollback_branch(&self, branch: BranchId, target_commit: CommitId, now_ns: u64) -> FsResult<BranchMeta> {
        let res = match self.mutate_rpc(
            Some(branch),
            MetaMutateOp::RollbackBranch {
                branch_id: branch,
                target_commit,
                now_ns,
            },
        )? {
            MetaMutateResult::Branch(b) => Ok(b),
            _ => Err(FsError::Io("unexpected rollback_branch response".into())),
        }?;
        self.dirty_branch_cache.lock().remove(&branch);
        Ok(res)
    }

    fn publish_commit(&self, branch: BranchId, message: Option<String>, summary: ChangeSummary, now_ns: u64) -> FsResult<CommitNode> {
        match self.mutate_rpc(
            Some(branch),
            MetaMutateOp::PublishCommit {
                branch_id: branch,
                message,
                summary,
                now_ns,
            },
        )? {
            MetaMutateResult::Commit(c) => Ok(c),
            _ => Err(FsError::Io("unexpected publish_commit response".into())),
        }
    }

    fn watch_commits(&self, branch: BranchId, from_seq: u64, limit: usize) -> FsResult<Vec<ChangeFeedEntry>> {
        match self.read_rpc(MetaReadOp::WatchCommits {
            branch,
            from_seq,
            limit,
        })? {
            MetaReadResult::Feed(f) => Ok(f),
            _ => Err(FsError::Io("unexpected watch_commits response".into())),
        }
    }

    fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()> {
        self.mutate_rpc(None, MetaMutateOp::RegisterSyncAnchor(anchor))?;
        Ok(())
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        self.mutate_rpc(None, MetaMutateOp::RemoveSyncAnchor(anchor_id))?;
        Ok(())
    }

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>> {
        match self.read_rpc(MetaReadOp::GetObject(blob_id))? {
            MetaReadResult::Object(o) => Ok(o),
            _ => Err(FsError::Io("unexpected get_object response".into())),
        }
    }

    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> {
        match self.read_rpc(MetaReadOp::ListObjects)? {
            MetaReadResult::Objects(o) => Ok(o),
            _ => Err(FsError::Io("unexpected list_objects response".into())),
        }
    }

    fn put_object(&self, record: ObjectRecord) -> FsResult<()> {
        self.mutate_rpc(None, MetaMutateOp::PutObject(record))?;
        Ok(())
    }

    fn transition_object_state(&self, blob_id: BlobId, expected: BlobState, next: BlobState) -> FsResult<ObjectRecord> {
        match self.mutate_rpc(
            None,
            MetaMutateOp::TransitionObjectState {
                blob_id,
                expected,
                next,
            },
        )? {
            MetaMutateResult::Object(o) => Ok(o),
            _ => Err(FsError::Io("unexpected transition_object_state response".into())),
        }
    }

    fn update_object_location(&self, blob_id: BlobId, expected_gen: LocationGeneration, new_location: PhysicalLocation) -> FsResult<ObjectRecord> {
        match self.mutate_rpc(
            None,
            MetaMutateOp::UpdateObjectLocation {
                blob_id,
                expected_gen,
                new_location,
            },
        )? {
            MetaMutateResult::Object(o) => Ok(o),
            _ => Err(FsError::Io("unexpected update_object_location response".into())),
        }
    }

    fn collect_retention_roots(&self, pinned_inodes: &[InodeId], pinned_blobs: &[BlobId]) -> FsResult<RetentionRoots> {
        match self.read_rpc(MetaReadOp::CollectRetentionRoots {
            pinned_inodes: pinned_inodes.to_vec(),
            pinned_blobs: pinned_blobs.to_vec(),
        })? {
            MetaReadResult::Retention(r) => Ok(r),
            _ => Err(FsError::Io("unexpected collect_retention_roots response".into())),
        }
    }

    fn capture_active_view(&self, branch: BranchId) -> FsResult<u64> {
        let mut g = self.next_ephemeral_view.lock();
        let id = *g;
        *g += 1;
        self.ephemeral_views.lock().insert(id, branch);
        Ok(id)
    }

    fn restore_active_view(&self, _branch: BranchId, _view_id: u64) -> FsResult<()> {
        Err(FsError::CapabilityUnsupported(
            "remote metadata backend does not support ephemeral checkpoints".into(),
        ))
    }

    fn drop_active_view(&self, view_id: u64) -> FsResult<()> {
        self.ephemeral_views.lock().remove(&view_id);
        Ok(())
    }

    fn promote_active_view(&self, _branch: BranchId, _view_id: u64, _name: String, _now_ns: u64) -> FsResult<SnapshotMeta> {
        Err(FsError::CapabilityUnsupported(
            "remote metadata backend does not support ephemeral checkpoint promotion".into(),
        ))
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        match self.mutate_rpc(None, MetaMutateOp::AllocateIds(count))? {
            MetaMutateResult::U64(base) => Ok(base),
            _ => Err(FsError::Io("unexpected allocate_ids response".into())),
        }
    }

    fn memory_stats(&self) -> MetadataMemoryStats {
        match self.read_rpc(MetaReadOp::MemoryStats) {
            Ok(MetaReadResult::Stats(s)) => s,
            _ => MetadataMemoryStats::default(),
        }
    }

    fn durable_revision(&self) -> u64 {
        match self.read_rpc(MetaReadOp::DurableRevision) {
            Ok(MetaReadResult::U64(v)) => v,
            _ => 0,
        }
    }

    fn active_revision(&self, branch: BranchId) -> FsResult<u64> {
        match self.read_rpc(MetaReadOp::ActiveRevision(branch))? {
            MetaReadResult::U64(v) => Ok(v),
            _ => Err(FsError::Io("unexpected active_revision response".into())),
        }
    }

    fn verify_integrity(&self) -> FsResult<Vec<String>> {
        match self.read_rpc(MetaReadOp::VerifyIntegrity)? {
            MetaReadResult::Strings(v) => Ok(v),
            _ => Err(FsError::Io("unexpected verify_integrity response".into())),
        }
    }

    fn list_volumes(&self) -> FsResult<Vec<VolumeId>> {
        match self.read_rpc(MetaReadOp::ListVolumes)? {
            MetaReadResult::Volumes(v) => Ok(v),
            _ => Err(FsError::Io("unexpected list_volumes response".into())),
        }
    }

    fn list_commits(&self, volume: VolumeId) -> FsResult<Vec<CommitNode>> {
        match self.read_rpc(MetaReadOp::ListCommits(volume))? {
            MetaReadResult::Commits(v) => Ok(v),
            _ => Err(FsError::Io("unexpected list_commits response".into())),
        }
    }

    fn list_sync_anchors(&self, volume: VolumeId) -> FsResult<Vec<SyncAnchor>> {
        match self.read_rpc(MetaReadOp::ListSyncAnchors(volume))? {
            MetaReadResult::Anchors(v) => Ok(v),
            _ => Err(FsError::Io("unexpected list_sync_anchors response".into())),
        }
    }

    fn publish_restored_commit(&self, volume: VolumeId, branch: BranchId, parents: Vec<CommitId>, lineage_id: LogicalLineageId, message: Option<String>, created_ns: u64) -> FsResult<CommitNode> {
        match self.mutate_rpc(
            Some(branch),
            MetaMutateOp::PublishRestoredCommit {
                volume_id: volume,
                branch_id: branch,
                parents,
                lineage_id,
                message,
                created_ns,
            },
        )? {
            MetaMutateResult::Commit(c) => Ok(c),
            _ => Err(FsError::Io("unexpected publish_restored_commit response".into())),
        }
    }

    fn publish_merge_commit(&self, volume: VolumeId, branch: BranchId, parents: Vec<CommitId>, message: Option<String>, summary: ChangeSummary, now_ns: u64) -> FsResult<CommitNode> {
        match self.mutate_rpc(
            Some(branch),
            MetaMutateOp::PublishMergeCommit {
                volume_id: volume,
                branch_id: branch,
                parents,
                message,
                summary,
                now_ns,
            },
        )? {
            MetaMutateResult::Commit(c) => Ok(c),
            _ => Err(FsError::Io("unexpected publish_merge_commit response".into())),
        }
    }

    fn put_merge_session(&self, session: StagedMergeSession) -> FsResult<()> {
        let bid = session.target_branch;
        self.mutate_rpc(Some(bid), MetaMutateOp::PutMergeSession(session))?;
        Ok(())
    }

    fn get_merge_session(&self, session_id: MergeSessionId) -> FsResult<Option<StagedMergeSession>> {
        match self.read_rpc(MetaReadOp::GetMergeSession(session_id))? {
            MetaReadResult::MergeSession(s) => Ok(s),
            _ => Err(FsError::Io("unexpected get_merge_session response".into())),
        }
    }

    fn list_merge_sessions(&self, branch: Option<BranchId>) -> FsResult<Vec<StagedMergeSession>> {
        match self.read_rpc(MetaReadOp::ListMergeSessions(branch))? {
            MetaReadResult::MergeSessions(v) => Ok(v),
            _ => Err(FsError::Io("unexpected list_merge_sessions response".into())),
        }
    }

    fn delete_merge_session(&self, session_id: MergeSessionId) -> FsResult<bool> {
        match self.mutate_rpc(None, MetaMutateOp::DeleteMergeSession(session_id))? {
            MetaMutateResult::Bool(b) => Ok(b),
            _ => Err(FsError::Io("unexpected delete_merge_session response".into())),
        }
    }

    fn export_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        match self.read_rpc(MetaReadOp::ExportCommitTree(commit))? {
            MetaReadResult::CommitExport(e) => Ok(e),
            _ => Err(FsError::Io("unexpected export_commit_tree response".into())),
        }
    }

    fn import_commit_snapshot(&self, export: CommitTreeExport) -> FsResult<()> {
        self.mutate_rpc(None, MetaMutateOp::ImportCommitSnapshot(export))?;
        Ok(())
    }

    fn advance_branch_head_checked(&self, branch: BranchId, expected_head: CommitId, expected_epoch: BranchEpoch, new_head: CommitId, summary: ChangeSummary, now_ns: u64) -> FsResult<BranchMeta> {
        match self.mutate_rpc(
            Some(branch),
            MetaMutateOp::AdvanceBranchHeadChecked {
                branch_id: branch,
                expected_head,
                expected_epoch,
                new_head,
                summary,
                now_ns,
            },
        )? {
            MetaMutateResult::Branch(b) => Ok(b),
            _ => Err(FsError::Io("unexpected advance_branch_head_checked response".into())),
        }
    }
}
