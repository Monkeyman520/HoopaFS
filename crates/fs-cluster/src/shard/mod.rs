use fs_core::{
    BackendCapabilities, BlobId, BlobState, BranchEpoch, BranchId, BranchMeta, ChangeFeedEntry,
    ChangeSummary, CommitId, CommitNode, CommitOutcome, CommitTreeExport, FsError,
    FsResult, InodeId, InodeMeta, LeaseGrant, LeaseGuard, LocationGeneration, LogicalLineageId,
    MergeSessionId, MetadataMemoryStats, MetadataStore, MutationBounds, MutationPlan, NodeId,
    ObjectRecord, OperationId, PhysicalLocation, PoolId, ReaddirCookie, ReaddirPage, ReadCheck,
    ReadConsistency, RetentionRoots, ShardAssignment, ShardEpoch, ShardId, ShardMapSnapshot,
    SnapshotId, SnapshotMeta, StagedMergeSession, SyncAnchor, VolumeId, now_unix_ns,
};
use fs_storage::RouteDWalOp;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::dataplane::quorum_chunk::ChunkNodeStore;
use crate::raft::RaftMetadataGroup;
use crate::transport::{
    ClusterHandler, ClusterRpcRequest, ClusterRpcResponse, ClusterTransport, MetaMutateOp,
    MetaMutateResult, MetaReadOp, MetaReadResult,
};

/// Multi-shard node dispatcher routing `ClusterRpcRequest`s to per-`ShardId` `RaftMetadataGroup`s
/// and managing replicated `ShardMapSnapshot` updates on Shard `0`.
pub struct ShardNodeMux {
    node_id: NodeId,
    pool_id: PoolId,
    shard_count: u32,
    shards: Mutex<HashMap<ShardId, Arc<RaftMetadataGroup>>>,
    chunk_store: Mutex<Option<Arc<ChunkNodeStore>>>,
}

impl ShardNodeMux {
    pub fn new(node_id: NodeId, pool_id: PoolId, shard_count: u32) -> Self {
        Self {
            node_id,
            pool_id,
            shard_count: shard_count.max(1),
            shards: Mutex::new(HashMap::new()),
            chunk_store: Mutex::new(None),
        }
    }

    pub fn set_chunk_store(&self, store: Arc<ChunkNodeStore>) {
        *self.chunk_store.lock() = Some(store);
    }

    pub fn add_shard(&self, group: Arc<RaftMetadataGroup>) {
        self.shards.lock().insert(group.shard_id(), group);
    }

    pub fn shard(&self, shard_id: ShardId) -> Option<Arc<RaftMetadataGroup>> {
        self.shards.lock().get(&shard_id).cloned()
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    fn control_shard(&self) -> FsResult<Arc<RaftMetadataGroup>> {
        self.shards
            .lock()
            .get(&ShardId(0))
            .cloned()
            .ok_or_else(|| FsError::NotFound)
    }

    pub fn build_or_get_shard_map(&self) -> FsResult<ShardMapSnapshot> {
        let ctrl = self.control_shard()?;
        if let Some(existing) = ctrl.meta().get_shard_map() {
            return Ok(existing);
        }
        let mut shards_map = BTreeMap::new();
        let guard = self.shards.lock();
        for sid in 0..self.shard_count {
            let s = ShardId(sid as u64);
            let (replicas, leader_hint) = if let Some(g) = guard.get(&s) {
                (g.voters(), g.leader_id())
            } else {
                (vec![self.node_id], Some(self.node_id))
            };
            shards_map.insert(
                s,
                ShardAssignment {
                    shard_id: s,
                    replicas,
                    leader_hint,
                },
            );
        }
        Ok(ShardMapSnapshot {
            pool_id: self.pool_id,
            epoch: ShardEpoch(1),
            shard_count: self.shard_count,
            volume_shards: BTreeMap::new(),
            shards: shards_map,
        })
    }
}

impl ClusterHandler for ShardNodeMux {
    fn handle_rpc(&self, from: NodeId, req: ClusterRpcRequest) -> FsResult<ClusterRpcResponse> {
        match req {
            ClusterRpcRequest::ShardGetMap => {
                let mut map = self.build_or_get_shard_map()?;
                // Refresh live leader hints from local shard cores
                let guard = self.shards.lock();
                for (sid, assign) in &mut map.shards {
                    if let Some(g) = guard.get(sid) {
                        assign.replicas = g.voters();
                        if let Some(lid) = g.leader_id() {
                            assign.leader_hint = Some(lid);
                        }
                    }
                }
                Ok(ClusterRpcResponse::ShardMap(map))
            }
            ClusterRpcRequest::ShardAssignVolume {
                volume_id,
                shard_id,
            } => {
                let ctrl = self.control_shard()?;
                ctrl.check_read_consistency(ReadConsistency::Linearizable)?;
                let mut map = self.build_or_get_shard_map()?;
                if shard_id.0 >= self.shard_count as u64 {
                    return Err(FsError::InvalidArgument(format!(
                        "shard {:?} exceeds shard_count {}",
                        shard_id, self.shard_count
                    )));
                }
                map.volume_shards.insert(volume_id, shard_id);
                map.epoch = ShardEpoch(map.epoch.0 + 1);
                ctrl.propose_wal_op_blocking(RouteDWalOp::SetShardMap(map.clone()), None)?;
                Ok(ClusterRpcResponse::ShardMap(map))
            }
            ClusterRpcRequest::Raft(ref env) => {
                let target = self
                    .shard(env.shard_id)
                    .ok_or(FsError::WrongShard {
                        expected_shard: 0,
                        shard_epoch: 0,
                    })?;
                target.handle_rpc(from, req)
            }
            ClusterRpcRequest::Chunk(_) => {
                let store = self
                    .chunk_store
                    .lock()
                    .clone()
                    .ok_or(FsError::NotSupported)?;
                store.handle_rpc(from, req)
            }
            ref other => {
                let sid = match other {
                    ClusterRpcRequest::LeaseAcquire { shard_id, .. }
                    | ClusterRpcRequest::LeaseRenew { shard_id, .. }
                    | ClusterRpcRequest::LeaseRevoke { shard_id, .. }
                    | ClusterRpcRequest::LeaseGet { shard_id, .. }
                    | ClusterRpcRequest::MetaRead { shard_id, .. }
                    | ClusterRpcRequest::MetaMutate { shard_id, .. }
                    | ClusterRpcRequest::MetaLookupOp { shard_id, .. } => {
                        shard_id.unwrap_or(ShardId(0))
                    }
                    _ => ShardId(0),
                };
                let target = self.shard(sid).ok_or(FsError::WrongShard {
                    expected_shard: 0,
                    shard_epoch: 0,
                })?;
                target.handle_rpc(from, req)
            }
        }
    }
}

/// Client-side `MetadataStore` router mapping `VolumeId` -> `ShardId` (`1..N` shards per Pool),
/// transparently refreshing `ShardMapSnapshot` on `NotLeader`/`WrongShard` redirects, and
/// rejecting cross-`Volume` atomic transactions fail-closed with `CrossShardNotSupported` (`EXDEV`, `INV-025`).
pub struct ShardedMetadataRouter {
    client_id: NodeId,
    pool_id: PoolId,
    seed_nodes: Vec<NodeId>,
    transport: Arc<dyn ClusterTransport>,
    bounds: MutationBounds,
    lease_ttl_ms: u64,
    consistency: ReadConsistency,
    shard_map: Mutex<Option<ShardMapSnapshot>>,
    branch_volumes: Mutex<HashMap<BranchId, VolumeId>>,
    commit_volumes: Mutex<HashMap<CommitId, VolumeId>>,
    snapshot_volumes: Mutex<HashMap<SnapshotId, VolumeId>>,
    leases: Mutex<HashMap<BranchId, LeaseGrant>>,
    local_mux: Mutex<Option<Arc<ShardNodeMux>>>,
    fallback_id_seq: AtomicU64,
}

impl ShardedMetadataRouter {
    pub fn new(
        client_id: NodeId,
        pool_id: PoolId,
        seed_nodes: Vec<NodeId>,
        transport: Arc<dyn ClusterTransport>,
    ) -> Self {
        Self {
            client_id,
            pool_id,
            seed_nodes,
            transport,
            bounds: MutationBounds::default(),
            lease_ttl_ms: 5_000,
            consistency: ReadConsistency::Linearizable,
            shard_map: Mutex::new(None),
            branch_volumes: Mutex::new(HashMap::new()),
            commit_volumes: Mutex::new(HashMap::new()),
            snapshot_volumes: Mutex::new(HashMap::new()),
            leases: Mutex::new(HashMap::new()),
            local_mux: Mutex::new(None),
            fallback_id_seq: AtomicU64::new(1),
        }
    }

    pub fn with_consistency(mut self, consistency: ReadConsistency) -> Self {
        self.consistency = consistency;
        self
    }

    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = ttl_ms.max(1);
        self
    }

    pub fn with_local_mux(self, mux: Arc<ShardNodeMux>) -> Self {
        *self.local_mux.lock() = Some(mux);
        self
    }

    fn rpc_to_node(&self, target: NodeId, req: ClusterRpcRequest) -> FsResult<ClusterRpcResponse> {
        if target == self.client_id {
            let local = self.local_mux.lock().clone();
            if let Some(m) = local {
                return m.handle_rpc(self.client_id, req);
            }
        }
        self.transport.send_rpc(self.client_id, target, req)
    }

    pub fn cached_shard_map(&self) -> Option<ShardMapSnapshot> {
        self.shard_map.lock().clone()
    }

    pub fn inject_stale_shard_map(&self, stale: ShardMapSnapshot) {
        *self.shard_map.lock() = Some(stale);
    }

    pub fn refresh_shard_map(&self) -> FsResult<ShardMapSnapshot> {
        let mut last_err = FsError::Io("no reachable seed node for ShardMap".into());
        for &node in &self.seed_nodes {
            match self.rpc_to_node(node, ClusterRpcRequest::ShardGetMap)
            {
                Ok(ClusterRpcResponse::ShardMap(map)) => {
                    *self.shard_map.lock() = Some(map.clone());
                    return Ok(map);
                }
                Ok(_) => {}
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    fn get_or_refresh_shard_map(&self) -> FsResult<ShardMapSnapshot> {
        let cached = self.shard_map.lock().clone();
        match cached {
            Some(m) => Ok(m),
            None => self.refresh_shard_map(),
        }
    }

    pub fn assign_volume_shard(&self, volume_id: VolumeId, shard_id: ShardId) -> FsResult<ShardMapSnapshot> {
        let map = self.refresh_shard_map()?;
        let ctrl_candidates = map
            .shards
            .get(&ShardId(0))
            .map(|a| {
                let mut v = Vec::new();
                if let Some(l) = a.leader_hint {
                    v.push(l);
                }
                for &r in &a.replicas {
                    if !v.contains(&r) {
                        v.push(r);
                    }
                }
                v
            })
            .unwrap_or_else(|| self.seed_nodes.clone());
        let mut last_err = FsError::NotLeader {
            leader_hint: None,
            term: 0,
        };
        for target in ctrl_candidates {
            match self.rpc_to_node(
                target,
                ClusterRpcRequest::ShardAssignVolume {
                    volume_id,
                    shard_id,
                },
            ) {
                Ok(ClusterRpcResponse::ShardMap(updated)) => {
                    *self.shard_map.lock() = Some(updated.clone());
                    return Ok(updated);
                }
                Ok(_) => {}
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    pub fn shard_for_volume(&self, volume_id: VolumeId) -> FsResult<ShardId> {
        let map = self.get_or_refresh_shard_map()?;
        if let Some(&sid) = map.volume_shards.get(&volume_id) {
            return Ok(sid);
        }
        let refreshed = self.refresh_shard_map()?;
        if let Some(&sid) = refreshed.volume_shards.get(&volume_id) {
            return Ok(sid);
        }
        let count = refreshed.shard_count.max(1) as u64;
        Ok(ShardId(volume_id.0 % count))
    }

    /// Validates that two `VolumeId`s reside in the same Volume/Shard or fails closed with `EXDEV` (`INV-025`).
    pub fn ensure_same_volume_atomic(&self, vol_a: VolumeId, vol_b: VolumeId) -> FsResult<()> {
        if vol_a != vol_b {
            return Err(FsError::CrossShardNotSupported(format!(
                "atomic transaction cannot span {:?} and {:?}",
                vol_a, vol_b
            )));
        }
        Ok(())
    }

    fn send_to_shard(
        &self,
        shard_id: ShardId,
        build_req: impl Fn(ShardId) -> ClusterRpcRequest,
    ) -> FsResult<ClusterRpcResponse> {
        let mut attempt = 0;
        let mut last_err = FsError::Io("no shard replica available".into());
        while attempt < 6 {
            attempt += 1;
            let map = self.get_or_refresh_shard_map()?;
            let candidates: Vec<NodeId> = if let Some(assign) = map.shards.get(&shard_id) {
                let mut v = Vec::new();
                if let Some(l) = assign.leader_hint {
                    v.push(l);
                }
                for &r in &assign.replicas {
                    if !v.contains(&r) {
                        v.push(r);
                    }
                }
                v
            } else {
                self.seed_nodes.clone()
            };

            let mut redirected = false;
            for node in candidates {
                match self.rpc_to_node(node, build_req(shard_id))
                {
                    Ok(resp) => return Ok(resp),
                    Err(e @ FsError::NotLeader { .. }) | Err(e @ FsError::WrongShard { .. }) => {
                        last_err = e;
                        redirected = true;
                        continue;
                    }
                    Err(e @ FsError::Io(_)) => {
                        last_err = e;
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            if redirected {
                let _ = self.refresh_shard_map();
            } else {
                let _ = self.refresh_shard_map();
            }
        }
        Err(last_err)
    }

    fn shard_for_branch(&self, branch_id: BranchId) -> FsResult<ShardId> {
        let cached_vol = self.branch_volumes.lock().get(&branch_id).copied();
        if let Some(vol) = cached_vol {
            return self.shard_for_volume(vol);
        }
        // Discover branch across shards
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let Ok(ClusterRpcResponse::MetaRead(MetaReadResult::Branch(Some(b)))) =
                self.send_to_shard(sid, |s| ClusterRpcRequest::MetaRead {
                    shard_id: Some(s),
                    consistency: ReadConsistency::BoundedStale,
                    op: MetaReadOp::GetBranch(branch_id),
                })
            {
                self.branch_volumes.lock().insert(branch_id, b.volume_id);
                return Ok(sid);
            }
        }
        Err(FsError::NotFound)
    }

    fn shard_for_commit(&self, commit_id: CommitId) -> FsResult<ShardId> {
        let cached_vol = self.commit_volumes.lock().get(&commit_id).copied();
        if let Some(vol) = cached_vol {
            return self.shard_for_volume(vol);
        }
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let Ok(ClusterRpcResponse::MetaRead(MetaReadResult::Commit(Some(c)))) =
                self.send_to_shard(sid, |s| ClusterRpcRequest::MetaRead {
                    shard_id: Some(s),
                    consistency: ReadConsistency::BoundedStale,
                    op: MetaReadOp::GetCommit(commit_id),
                })
            {
                self.commit_volumes.lock().insert(commit_id, c.volume_id);
                return Ok(sid);
            }
        }
        Err(FsError::NotFound)
    }

    fn shard_for_snapshot(&self, snap_id: SnapshotId) -> FsResult<ShardId> {
        let cached_vol = self.snapshot_volumes.lock().get(&snap_id).copied();
        if let Some(vol) = cached_vol {
            return self.shard_for_volume(vol);
        }
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let Ok(ClusterRpcResponse::MetaRead(MetaReadResult::Snapshot(Some(sn)))) =
                self.send_to_shard(sid, |s| ClusterRpcRequest::MetaRead {
                    shard_id: Some(s),
                    consistency: ReadConsistency::BoundedStale,
                    op: MetaReadOp::GetSnapshot(snap_id),
                })
            {
                self.snapshot_volumes.lock().insert(snap_id, sn.volume_id);
                return Ok(sid);
            }
        }
        Err(FsError::NotFound)
    }

    pub fn acquire_branch_lease(&self, branch_id: BranchId) -> FsResult<LeaseGrant> {
        let sid = self.shard_for_branch(branch_id)?;
        match self.send_to_shard(sid, |s| ClusterRpcRequest::LeaseAcquire {
            shard_id: Some(s),
            branch_id,
            holder: self.client_id,
            ttl_ms: self.lease_ttl_ms,
            now_ns: now_unix_ns(),
        })? {
            ClusterRpcResponse::Lease(grant) => {
                self.leases.lock().insert(branch_id, grant.clone());
                Ok(grant)
            }
            _ => Err(FsError::Io("unexpected lease acquire response".into())),
        }
    }

    fn lease_guard_for(&self, branch_id: BranchId) -> FsResult<LeaseGuard> {
        let cached_lease = self.leases.lock().get(&branch_id).cloned();
        if let Some(g) = cached_lease {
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

    fn mutate_on_shard(
        &self,
        sid: ShardId,
        branch_hint: Option<BranchId>,
        op: MetaMutateOp,
    ) -> FsResult<MetaMutateResult> {
        let lease = match branch_hint {
            Some(bid) => Some(self.lease_guard_for(bid)?),
            None => None,
        };
        let res = self.send_to_shard(sid, |s| ClusterRpcRequest::MetaMutate {
            shard_id: Some(s),
            lease,
            op: op.clone(),
        });
        match res {
            Ok(ClusterRpcResponse::MetaMutate(r)) => Ok(r),
            Ok(_) => Err(FsError::Io("unexpected mutate response".into())),
            Err(e @ FsError::StaleLease { .. }) | Err(e @ FsError::StaleEpoch) => {
                if let Some(bid) = branch_hint {
                    self.leases.lock().remove(&bid);
                }
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    fn read_on_shard(&self, sid: ShardId, op: MetaReadOp) -> FsResult<MetaReadResult> {
        match self.send_to_shard(sid, |s| ClusterRpcRequest::MetaRead {
            shard_id: Some(s),
            consistency: self.consistency,
            op: op.clone(),
        })? {
            ClusterRpcResponse::MetaRead(r) => Ok(r),
            _ => Err(FsError::Io("unexpected read response".into())),
        }
    }

    /// Executes a batch of `MutationPlan`s atomically iff all belong to the same `VolumeId` / `ShardId`;
    /// rejects cross-Volume atomic batches fail-closed with `FsError::CrossShardNotSupported` (`EXDEV`, `INV-025`).
    pub fn apply_atomic_plans(&self, plans: &[MutationPlan]) -> FsResult<Vec<CommitOutcome>> {
        if plans.is_empty() {
            return Ok(Vec::new());
        }
        let mut expected_vol: Option<VolumeId> = None;
        for plan in plans {
            let sid = self.shard_for_branch(plan.branch_id)?;
            let vol = self
                .branch_volumes
                .lock()
                .get(&plan.branch_id)
                .copied()
                .ok_or(FsError::NotFound)?;
            if let Some(ev) = expected_vol {
                self.ensure_same_volume_atomic(ev, vol)?;
            } else {
                expected_vol = Some(vol);
            }
            let _ = sid;
        }
        let mut outs = Vec::with_capacity(plans.len());
        for plan in plans {
            outs.push(self.apply_plan(plan.clone())?);
        }
        Ok(outs)
    }
}

impl MetadataStore for ShardedMetadataRouter {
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
            supports_consensus_ha: true,
            supports_sharding: true,
            ..Default::default()
        }
    }

    fn pool_id(&self) -> PoolId {
        self.pool_id
    }

    fn init_volume(&self, volume_id: VolumeId, root_mode: u32, now_ns: u64) -> FsResult<(BranchId, CommitId)> {
        let map = self.refresh_shard_map()?;
        let count = map.shard_count.max(1) as u64;
        let target_shard = map
            .volume_shards
            .get(&volume_id)
            .copied()
            .unwrap_or_else(|| ShardId(volume_id.0 % count));
        let _ = self.assign_volume_shard(volume_id, target_shard)?;

        match self.mutate_on_shard(
            target_shard,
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
            } => {
                self.branch_volumes.lock().insert(branch_id, volume_id);
                self.commit_volumes.lock().insert(commit_id, volume_id);
                Ok((branch_id, commit_id))
            }
            _ => Err(FsError::Io("unexpected init_volume response".into())),
        }
    }

    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        self.bounds.validate_plan(&plan)?;
        let sid = self.shard_for_branch(plan.branch_id)?;
        let plan_vol = self.branch_volumes.lock().get(&plan.branch_id).copied();
        for chk in &plan.checks {
            if let ReadCheck::BranchEpochMatches(other_bid, _) = chk {
                if *other_bid != plan.branch_id {
                    let _ = self.shard_for_branch(*other_bid)?;
                    let other_vol = self.branch_volumes.lock().get(other_bid).copied();
                    if let (Some(va), Some(vb)) = (plan_vol, other_vol) {
                        self.ensure_same_volume_atomic(va, vb)?;
                    }
                }
            }
        }
        let op_id = plan.op_id;
        let digest = plan.payload_digest;
        let bid = plan.branch_id;
        match self.mutate_on_shard(sid, Some(bid), MetaMutateOp::ApplyPlan(plan)) {
            Ok(MetaMutateResult::CommitOutcome(CommitOutcome::Unknown { .. }))
            | Err(FsError::UnknownOutcome(_)) => {
                if let Some(resolved) = self.lookup_operation(op_id, digest)? {
                    Ok(resolved)
                } else {
                    Ok(CommitOutcome::Unknown { op_id })
                }
            }
            Ok(MetaMutateResult::CommitOutcome(o)) => Ok(o),
            Ok(_) => Err(FsError::Io("unexpected apply_plan response".into())),
            Err(e) => Err(e),
        }
    }

    fn lookup_operation(&self, op_id: OperationId, payload_digest: [u8; 32]) -> FsResult<Option<CommitOutcome>> {
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let Ok(ClusterRpcResponse::OpLookup(Some(out))) =
                self.send_to_shard(sid, |s| ClusterRpcRequest::MetaLookupOp {
                    shard_id: Some(s),
                    op_id,
                    payload_digest,
                })
            {
                return Ok(Some(out));
            }
        }
        Ok(None)
    }

    fn sync_durable(&self) -> FsResult<u64> {
        let map = self.get_or_refresh_shard_map()?;
        let mut max_rev = 0u64;
        for &sid in map.shards.keys() {
            if let MetaMutateResult::U64(r) =
                self.mutate_on_shard(sid, None, MetaMutateOp::SyncDurable)?
            {
                max_rev = max_rev.max(r);
            }
        }
        Ok(max_rev)
    }

    fn get_inode(&self, branch: BranchId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let sid = self.shard_for_branch(branch)?;
        match self.read_on_shard(sid, MetaReadOp::GetInode { branch, inode })? {
            MetaReadResult::Inode(v) => Ok(v),
            _ => Err(FsError::Io("unexpected get_inode response".into())),
        }
    }

    fn get_inode_at_commit(&self, commit: CommitId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let sid = self.shard_for_commit(commit)?;
        match self.read_on_shard(sid, MetaReadOp::GetInodeAtCommit { commit, inode })? {
            MetaReadResult::Inode(v) => Ok(v),
            _ => Err(FsError::Io("unexpected get_inode_at_commit response".into())),
        }
    }

    fn lookup_dentry(&self, branch: BranchId, parent: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        let sid = self.shard_for_branch(branch)?;
        match self.read_on_shard(
            sid,
            MetaReadOp::LookupDentry {
                branch,
                parent,
                name: name.to_string(),
            },
        )? {
            MetaReadResult::OptInodeId(v) => Ok(v),
            _ => Err(FsError::Io("unexpected lookup_dentry response".into())),
        }
    }

    fn lookup_dentry_at_commit(&self, commit: CommitId, parent: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        let sid = self.shard_for_commit(commit)?;
        match self.read_on_shard(
            sid,
            MetaReadOp::LookupDentryAtCommit {
                commit,
                parent,
                name: name.to_string(),
            },
        )? {
            MetaReadResult::OptInodeId(v) => Ok(v),
            _ => Err(FsError::Io("unexpected lookup_dentry_at_commit response".into())),
        }
    }

    fn readdir(&self, branch: BranchId, parent: InodeId, cookie: Option<&ReaddirCookie>, limit: usize) -> FsResult<ReaddirPage> {
        let sid = self.shard_for_branch(branch)?;
        match self.read_on_shard(
            sid,
            MetaReadOp::Readdir {
                branch,
                parent,
                cookie: cookie.cloned(),
                limit,
            },
        )? {
            MetaReadResult::Readdir(p) => Ok(p),
            _ => Err(FsError::Io("unexpected readdir response".into())),
        }
    }

    fn readdir_at_commit(&self, commit: CommitId, parent: InodeId, cookie: Option<&ReaddirCookie>, limit: usize) -> FsResult<ReaddirPage> {
        let sid = self.shard_for_commit(commit)?;
        match self.read_on_shard(
            sid,
            MetaReadOp::ReaddirAtCommit {
                commit,
                parent,
                cookie: cookie.cloned(),
                limit,
            },
        )? {
            MetaReadResult::Readdir(p) => Ok(p),
            _ => Err(FsError::Io("unexpected readdir_at_commit response".into())),
        }
    }

    fn get_branch(&self, branch: BranchId) -> FsResult<Option<BranchMeta>> {
        match self.shard_for_branch(branch) {
            Ok(sid) => match self.read_on_shard(sid, MetaReadOp::GetBranch(branch))? {
                MetaReadResult::Branch(b) => Ok(b),
                _ => Err(FsError::Io("unexpected get_branch response".into())),
            },
            Err(FsError::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn list_branches(&self, volume: VolumeId) -> FsResult<Vec<BranchMeta>> {
        let sid = self.shard_for_volume(volume)?;
        match self.read_on_shard(sid, MetaReadOp::ListBranches(volume))? {
            MetaReadResult::Branches(v) => Ok(v),
            _ => Err(FsError::Io("unexpected list_branches response".into())),
        }
    }

    fn get_commit(&self, commit: CommitId) -> FsResult<Option<CommitNode>> {
        match self.shard_for_commit(commit) {
            Ok(sid) => match self.read_on_shard(sid, MetaReadOp::GetCommit(commit))? {
                MetaReadResult::Commit(c) => Ok(c),
                _ => Err(FsError::Io("unexpected get_commit response".into())),
            },
            Err(FsError::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn get_snapshot(&self, snap: SnapshotId) -> FsResult<Option<SnapshotMeta>> {
        match self.shard_for_snapshot(snap) {
            Ok(sid) => match self.read_on_shard(sid, MetaReadOp::GetSnapshot(snap))? {
                MetaReadResult::Snapshot(s) => Ok(s),
                _ => Err(FsError::Io("unexpected get_snapshot response".into())),
            },
            Err(FsError::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn list_snapshots(&self, volume: VolumeId) -> FsResult<Vec<SnapshotMeta>> {
        let sid = self.shard_for_volume(volume)?;
        match self.read_on_shard(sid, MetaReadOp::ListSnapshots(volume))? {
            MetaReadResult::Snapshots(v) => Ok(v),
            _ => Err(FsError::Io("unexpected list_snapshots response".into())),
        }
    }

    fn create_snapshot(&self, volume: VolumeId, branch: BranchId, name: String, durable: bool, now_ns: u64) -> FsResult<SnapshotMeta> {
        let sid = self.shard_for_volume(volume)?;
        match self.mutate_on_shard(
            sid,
            Some(branch),
            MetaMutateOp::CreateSnapshot {
                volume_id: volume,
                branch_id: branch,
                name,
                durable,
                now_ns,
            },
        )? {
            MetaMutateResult::Snapshot(s) => {
                self.snapshot_volumes.lock().insert(s.id, volume);
                self.commit_volumes.lock().insert(s.commit_id, volume);
                Ok(s)
            }
            _ => Err(FsError::Io("unexpected create_snapshot response".into())),
        }
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        let sid = self.shard_for_snapshot(snap)?;
        self.mutate_on_shard(sid, None, MetaMutateOp::DeleteSnapshot(snap))?;
        Ok(())
    }

    fn create_branch(&self, volume: VolumeId, name: String, base_commit: CommitId, now_ns: u64) -> FsResult<BranchMeta> {
        let sid = self.shard_for_volume(volume)?;
        match self.mutate_on_shard(
            sid,
            None,
            MetaMutateOp::CreateBranch {
                volume_id: volume,
                name,
                base_commit,
                now_ns,
            },
        )? {
            MetaMutateResult::Branch(b) => {
                self.branch_volumes.lock().insert(b.id, volume);
                Ok(b)
            }
            _ => Err(FsError::Io("unexpected create_branch response".into())),
        }
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let sid = self.shard_for_branch(branch)?;
        self.mutate_on_shard(sid, Some(branch), MetaMutateOp::DeleteBranch(branch))?;
        self.branch_volumes.lock().remove(&branch);
        self.leases.lock().remove(&branch);
        Ok(())
    }

    fn rollback_branch(&self, branch: BranchId, target_commit: CommitId, now_ns: u64) -> FsResult<BranchMeta> {
        let sid = self.shard_for_branch(branch)?;
        match self.mutate_on_shard(
            sid,
            Some(branch),
            MetaMutateOp::RollbackBranch {
                branch_id: branch,
                target_commit,
                now_ns,
            },
        )? {
            MetaMutateResult::Branch(b) => Ok(b),
            _ => Err(FsError::Io("unexpected rollback_branch response".into())),
        }
    }

    fn publish_commit(&self, branch: BranchId, message: Option<String>, summary: ChangeSummary, now_ns: u64) -> FsResult<CommitNode> {
        let sid = self.shard_for_branch(branch)?;
        match self.mutate_on_shard(
            sid,
            Some(branch),
            MetaMutateOp::PublishCommit {
                branch_id: branch,
                message,
                summary,
                now_ns,
            },
        )? {
            MetaMutateResult::Commit(c) => {
                self.commit_volumes.lock().insert(c.id, c.volume_id);
                Ok(c)
            }
            _ => Err(FsError::Io("unexpected publish_commit response".into())),
        }
    }

    fn watch_commits(&self, branch: BranchId, from_seq: u64, limit: usize) -> FsResult<Vec<ChangeFeedEntry>> {
        let sid = self.shard_for_branch(branch)?;
        match self.read_on_shard(
            sid,
            MetaReadOp::WatchCommits {
                branch,
                from_seq,
                limit,
            },
        )? {
            MetaReadResult::Feed(f) => Ok(f),
            _ => Err(FsError::Io("unexpected watch_commits response".into())),
        }
    }

    fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()> {
        let sid = self.shard_for_volume(anchor.volume_id)?;
        self.mutate_on_shard(sid, None, MetaMutateOp::RegisterSyncAnchor(anchor))?;
        Ok(())
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if self
                .mutate_on_shard(sid, None, MetaMutateOp::RemoveSyncAnchor(anchor_id))
                .is_ok()
            {
                return Ok(());
            }
        }
        Err(FsError::NotFound)
    }

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>> {
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let MetaReadResult::Object(Some(o)) =
                self.read_on_shard(sid, MetaReadOp::GetObject(blob_id))?
            {
                return Ok(Some(o));
            }
        }
        Ok(None)
    }

    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> {
        let map = self.get_or_refresh_shard_map()?;
        let mut all = Vec::new();
        for &sid in map.shards.keys() {
            if let MetaReadResult::Objects(objs) =
                self.read_on_shard(sid, MetaReadOp::ListObjects)?
            {
                all.extend(objs);
            }
        }
        Ok(all)
    }

    fn put_object(&self, record: ObjectRecord) -> FsResult<()> {
        self.mutate_on_shard(ShardId(0), None, MetaMutateOp::PutObject(record))?;
        Ok(())
    }

    fn transition_object_state(&self, blob_id: BlobId, expected: BlobState, next: BlobState) -> FsResult<ObjectRecord> {
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let Ok(MetaReadResult::Object(Some(_))) =
                self.read_on_shard(sid, MetaReadOp::GetObject(blob_id))
            {
                match self.mutate_on_shard(
                    sid,
                    None,
                    MetaMutateOp::TransitionObjectState {
                        blob_id,
                        expected,
                        next,
                    },
                )? {
                    MetaMutateResult::Object(o) => return Ok(o),
                    _ => return Err(FsError::Io("unexpected transition_object_state".into())),
                }
            }
        }
        Err(FsError::NotFound)
    }

    fn update_object_location(&self, blob_id: BlobId, expected_gen: LocationGeneration, new_location: PhysicalLocation) -> FsResult<ObjectRecord> {
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let Ok(MetaReadResult::Object(Some(_))) =
                self.read_on_shard(sid, MetaReadOp::GetObject(blob_id))
            {
                match self.mutate_on_shard(
                    sid,
                    None,
                    MetaMutateOp::UpdateObjectLocation {
                        blob_id,
                        expected_gen,
                        new_location,
                    },
                )? {
                    MetaMutateResult::Object(o) => return Ok(o),
                    _ => return Err(FsError::Io("unexpected update_object_location".into())),
                }
            }
        }
        Err(FsError::NotFound)
    }

    fn collect_retention_roots(&self, pinned_inodes: &[InodeId], pinned_blobs: &[BlobId]) -> FsResult<RetentionRoots> {
        let map = self.get_or_refresh_shard_map()?;
        let mut combined = RetentionRoots::default();
        for &sid in map.shards.keys() {
            if let MetaReadResult::Retention(r) = self.read_on_shard(
                sid,
                MetaReadOp::CollectRetentionRoots {
                    pinned_inodes: pinned_inodes.to_vec(),
                    pinned_blobs: pinned_blobs.to_vec(),
                },
            )? {
                combined.live_blobs.extend(r.live_blobs);
                combined.active_inodes.extend(r.active_inodes);
                combined.snapshot_commits.extend(r.snapshot_commits);
                combined.sync_anchor_commits.extend(r.sync_anchor_commits);
            }
        }
        Ok(combined)
    }

    fn capture_active_view(&self, _branch: BranchId) -> FsResult<u64> {
        Err(FsError::CapabilityUnsupported(
            "sharded router does not support local ephemeral views".into(),
        ))
    }

    fn restore_active_view(&self, _branch: BranchId, _view_id: u64) -> FsResult<()> {
        Err(FsError::CapabilityUnsupported(
            "sharded router does not support local ephemeral views".into(),
        ))
    }

    fn drop_active_view(&self, _view_id: u64) -> FsResult<()> {
        Ok(())
    }

    fn promote_active_view(&self, _branch: BranchId, _view_id: u64, _name: String, _now_ns: u64) -> FsResult<SnapshotMeta> {
        Err(FsError::CapabilityUnsupported(
            "sharded router does not support local ephemeral views".into(),
        ))
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        let pre_election = self
            .local_mux
            .lock()
            .as_ref()
            .and_then(|m| m.shard(ShardId(0)))
            .is_some_and(|g| g.leader_id().is_none());
        if pre_election {
            let seq = self
                .fallback_id_seq
                .fetch_add(count.max(1), Ordering::Relaxed);
            return Ok((self.client_id.0 << 24) | seq);
        }
        match self.mutate_on_shard(ShardId(0), None, MetaMutateOp::AllocateIds(count)) {
            Ok(MetaMutateResult::U64(b)) => Ok(b),
            Ok(_) => Err(FsError::Io("unexpected allocate_ids response".into())),
            Err(FsError::NotLeader { .. }) | Err(FsError::Io(_)) => {
                let seq = self
                    .fallback_id_seq
                    .fetch_add(count.max(1), Ordering::Relaxed);
                Ok((self.client_id.0 << 24) | seq)
            }
            Err(e) => Err(e),
        }
    }

    fn memory_stats(&self) -> MetadataMemoryStats {
        match self.read_on_shard(ShardId(0), MetaReadOp::MemoryStats) {
            Ok(MetaReadResult::Stats(s)) => s,
            _ => MetadataMemoryStats::default(),
        }
    }

    fn durable_revision(&self) -> u64 {
        match self.read_on_shard(ShardId(0), MetaReadOp::DurableRevision) {
            Ok(MetaReadResult::U64(v)) => v,
            _ => 0,
        }
    }

    fn active_revision(&self, branch: BranchId) -> FsResult<u64> {
        let sid = self.shard_for_branch(branch)?;
        match self.read_on_shard(sid, MetaReadOp::ActiveRevision(branch))? {
            MetaReadResult::U64(v) => Ok(v),
            _ => Err(FsError::Io("unexpected active_revision response".into())),
        }
    }

    fn verify_integrity(&self) -> FsResult<Vec<String>> {
        let map = self.get_or_refresh_shard_map()?;
        let mut issues = Vec::new();
        for &sid in map.shards.keys() {
            if let MetaReadResult::Strings(v) =
                self.read_on_shard(sid, MetaReadOp::VerifyIntegrity)?
            {
                issues.extend(v);
            }
        }
        Ok(issues)
    }

    fn list_volumes(&self) -> FsResult<Vec<VolumeId>> {
        let map = self.get_or_refresh_shard_map()?;
        let mut vols = Vec::new();
        for &sid in map.shards.keys() {
            if let MetaReadResult::Volumes(v) =
                self.read_on_shard(sid, MetaReadOp::ListVolumes)?
            {
                vols.extend(v);
            }
        }
        Ok(vols)
    }

    fn list_commits(&self, volume: VolumeId) -> FsResult<Vec<CommitNode>> {
        let sid = self.shard_for_volume(volume)?;
        match self.read_on_shard(sid, MetaReadOp::ListCommits(volume))? {
            MetaReadResult::Commits(c) => Ok(c),
            _ => Err(FsError::Io("unexpected list_commits response".into())),
        }
    }

    fn list_sync_anchors(&self, volume: VolumeId) -> FsResult<Vec<SyncAnchor>> {
        let sid = self.shard_for_volume(volume)?;
        match self.read_on_shard(sid, MetaReadOp::ListSyncAnchors(volume))? {
            MetaReadResult::Anchors(a) => Ok(a),
            _ => Err(FsError::Io("unexpected list_sync_anchors response".into())),
        }
    }

    fn publish_restored_commit(&self, volume: VolumeId, branch: BranchId, parents: Vec<CommitId>, lineage_id: LogicalLineageId, message: Option<String>, created_ns: u64) -> FsResult<CommitNode> {
        let sid = self.shard_for_volume(volume)?;
        match self.mutate_on_shard(
            sid,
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
            MetaMutateResult::Commit(c) => {
                self.commit_volumes.lock().insert(c.id, volume);
                Ok(c)
            }
            _ => Err(FsError::Io("unexpected publish_restored_commit response".into())),
        }
    }

    fn publish_merge_commit(&self, volume: VolumeId, branch: BranchId, parents: Vec<CommitId>, message: Option<String>, summary: ChangeSummary, now_ns: u64) -> FsResult<CommitNode> {
        let sid = self.shard_for_volume(volume)?;
        match self.mutate_on_shard(
            sid,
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
            MetaMutateResult::Commit(c) => {
                self.commit_volumes.lock().insert(c.id, volume);
                Ok(c)
            }
            _ => Err(FsError::Io("unexpected publish_merge_commit response".into())),
        }
    }

    fn put_merge_session(&self, session: StagedMergeSession) -> FsResult<()> {
        let sid = self.shard_for_volume(session.volume_id)?;
        let bid = session.target_branch;
        self.mutate_on_shard(sid, Some(bid), MetaMutateOp::PutMergeSession(session))?;
        Ok(())
    }

    fn get_merge_session(&self, session_id: MergeSessionId) -> FsResult<Option<StagedMergeSession>> {
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let MetaReadResult::MergeSession(Some(s)) =
                self.read_on_shard(sid, MetaReadOp::GetMergeSession(session_id))?
            {
                return Ok(Some(s));
            }
        }
        Ok(None)
    }

    fn list_merge_sessions(&self, branch: Option<BranchId>) -> FsResult<Vec<StagedMergeSession>> {
        if let Some(b) = branch {
            let sid = self.shard_for_branch(b)?;
            if let MetaReadResult::MergeSessions(v) =
                self.read_on_shard(sid, MetaReadOp::ListMergeSessions(Some(b)))?
            {
                return Ok(v);
            }
            return Ok(Vec::new());
        }
        let map = self.get_or_refresh_shard_map()?;
        let mut all = Vec::new();
        for &sid in map.shards.keys() {
            if let MetaReadResult::MergeSessions(v) =
                self.read_on_shard(sid, MetaReadOp::ListMergeSessions(None))?
            {
                all.extend(v);
            }
        }
        Ok(all)
    }

    fn delete_merge_session(&self, session_id: MergeSessionId) -> FsResult<bool> {
        let map = self.get_or_refresh_shard_map()?;
        for &sid in map.shards.keys() {
            if let MetaMutateResult::Bool(true) =
                self.mutate_on_shard(sid, None, MetaMutateOp::DeleteMergeSession(session_id))?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn export_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        let sid = self.shard_for_commit(commit)?;
        match self.read_on_shard(sid, MetaReadOp::ExportCommitTree(commit))? {
            MetaReadResult::CommitExport(e) => Ok(e),
            _ => Err(FsError::Io("unexpected export_commit_tree response".into())),
        }
    }

    fn import_commit_snapshot(&self, export: CommitTreeExport) -> FsResult<()> {
        let sid = self.shard_for_volume(export.node.volume_id)?;
        let cid = export.node.id;
        let vol = export.node.volume_id;
        self.mutate_on_shard(sid, None, MetaMutateOp::ImportCommitSnapshot(export))?;
        self.commit_volumes.lock().insert(cid, vol);
        Ok(())
    }

    fn advance_branch_head_checked(&self, branch: BranchId, expected_head: CommitId, expected_epoch: BranchEpoch, new_head: CommitId, summary: ChangeSummary, now_ns: u64) -> FsResult<BranchMeta> {
        let sid = self.shard_for_branch(branch)?;
        match self.mutate_on_shard(
            sid,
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