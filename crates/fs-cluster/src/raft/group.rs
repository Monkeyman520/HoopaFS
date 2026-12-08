use fs_core::{
    BranchId, CommitOutcome, FsError, FsResult, LeaseRecord, MetadataStore, NodeId, OperationId,
    ReadConsistency, ShardId,
};
use fs_storage::{RouteDApplyOutput, RouteDMetadataStore, RouteDWalOp};
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::lease::{LeaseManager, lease_record_to_grant};
use crate::raft::core::{RaftAction, RaftConfig, RaftCore, Role};
use crate::raft::storage::{RaftLogEntry, RaftStorage};
use crate::remote_meta::RemoteMetadataServer;
use crate::transport::{
    ClusterHandler, ClusterRpcRequest, ClusterRpcResponse, ClusterTransport, MetaMutateOp,
    MetaMutateResult, RaftRpcEnvelope, RaftRpcKind, RaftWireEntryKind,
};

#[derive(Debug)]
struct OutgoingMsg {
    to: NodeId,
    payload: RaftRpcKind,
}

/// Consensus-replicated metadata shard binding [`RaftCore`] + [`RaftStorage`] +
/// [`RouteDMetadataStore`] + [`LeaseManager`] + [`ClusterTransport`] (`T0003`).
pub struct RaftMetadataGroup {
    core: Mutex<RaftCore>,
    storage: Arc<dyn RaftStorage>,
    meta: Arc<RouteDMetadataStore>,
    leases: Arc<LeaseManager>,
    read_server: RemoteMetadataServer,
    transport: Arc<dyn ClusterTransport>,
    shard_id: ShardId,
    outbox: Mutex<VecDeque<OutgoingMsg>>,
    next_req_id: AtomicU64,
    proposal_results: Mutex<HashMap<u64, FsResult<RouteDApplyOutput>>>,
    proposal_wait: Mutex<HashMap<u64, FsResult<u64>>>,
    read_wait: Mutex<HashMap<u64, FsResult<u64>>>,
    applied_index: AtomicU64,
}

impl RaftMetadataGroup {
    pub fn open(
        cfg: RaftConfig,
        initial_voters: Vec<NodeId>,
        storage: Arc<dyn RaftStorage>,
        meta: Arc<RouteDMetadataStore>,
        leases: Arc<LeaseManager>,
        transport: Arc<dyn ClusterTransport>,
    ) -> FsResult<Self> {
        meta.set_shard_namespace(cfg.shard_id.0);
        let hs = storage.load_hard_state()?;
        let entries = storage.load_entries()?;
        let snap = storage.load_snapshot()?;
        if let Some(ref s) = snap {
            meta.install_snapshot_bytes(&s.data)?;
        }
        // Replay any uncompacted committed entries above snapshot into Route D
        let snap_idx = snap.as_ref().map(|s| s.meta.last_included_index).unwrap_or(0);
        for e in &entries {
            if e.index <= hs.commit_index && e.index > snap_idx {
                if let RaftWireEntryKind::WalOp(ref bytes) = e.kind {
                    let op = RouteDMetadataStore::decode_wal_op(bytes)?;
                    let _ = meta.apply_replicated_wal_op(op)?;
                }
            }
        }
        for rec in meta.list_branch_leases() {
            leases.sync_from_replicated(rec);
        }
        leases.advance_term(hs.current_term.max(1));

        let shard_id = cfg.shard_id;
        let core = RaftCore::new(cfg, initial_voters, hs, entries, snap);
        let applied_init = core.last_applied();
        let read_server = RemoteMetadataServer::new(
            Arc::clone(&meta),
            Arc::clone(&leases),
            Default::default(),
        );
        Ok(Self {
            core: Mutex::new(core),
            storage,
            meta,
            leases,
            read_server,
            transport,
            shard_id,
            outbox: Mutex::new(VecDeque::new()),
            next_req_id: AtomicU64::new(1),
            proposal_results: Mutex::new(HashMap::new()),
            proposal_wait: Mutex::new(HashMap::new()),
            read_wait: Mutex::new(HashMap::new()),
            applied_index: AtomicU64::new(applied_init),
        })
    }

    pub fn node_id(&self) -> NodeId {
        self.core.lock().node_id()
    }

    pub fn shard_id(&self) -> ShardId {
        self.shard_id
    }

    pub fn role(&self) -> Role {
        self.core.lock().role()
    }

    pub fn current_term(&self) -> u64 {
        self.core.lock().current_term()
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.core.lock().leader_id()
    }

    pub fn commit_index(&self) -> u64 {
        self.core.lock().commit_index()
    }

    pub fn applied_index(&self) -> u64 {
        self.applied_index.load(Ordering::Acquire)
    }

    pub fn voters(&self) -> Vec<NodeId> {
        self.core.lock().voters()
    }

    pub fn meta(&self) -> &Arc<RouteDMetadataStore> {
        &self.meta
    }

    pub fn leases(&self) -> &Arc<LeaseManager> {
        &self.leases
    }

    pub fn state_hash(&self) -> [u8; 32] {
        self.meta.state_hash()
    }

    pub fn tick(&self) {
        let actions = {
            let mut c = self.core.lock();
            c.step(crate::raft::core::RaftEvent::Tick)
        };
        let _ = self.process_actions(actions);
    }

    pub fn step_and_flush(&self) -> usize {
        self.tick();
        self.flush_outbox()
    }

    pub fn handle_raft_rpc(&self, from: NodeId, payload: RaftRpcKind) -> FsResult<()> {
        let actions = {
            let mut c = self.core.lock();
            c.step(crate::raft::core::RaftEvent::Rpc { from, payload })
        };
        self.process_actions(actions)
    }

    pub fn flush_outbox(&self) -> usize {
        let mut sent = 0;
        let from = self.node_id();
        loop {
            let msg = self.outbox.lock().pop_front();
            let Some(msg) = msg else {
                break;
            };
            sent += 1;
            let _ = self.transport.send_rpc(
                from,
                msg.to,
                ClusterRpcRequest::Raft(RaftRpcEnvelope {
                    shard_id: self.shard_id,
                    payload: msg.payload,
                }),
            );
        }
        sent
    }

    fn process_actions(&self, actions: Vec<RaftAction>) -> FsResult<()> {
        let mut snap_req: Option<(u64, u64)> = None;
        for action in actions {
            match action {
                RaftAction::SendRpc { to, payload } => {
                    self.outbox.lock().push_back(OutgoingMsg { to, payload });
                }
                RaftAction::PersistHardState(hs) => {
                    self.storage.save_hard_state(&hs)?;
                }
                RaftAction::PersistLog(entries) => {
                    self.storage.save_entries(&entries)?;
                }
                RaftAction::PersistSnapshot(snap) => {
                    self.storage.save_snapshot(&snap)?;
                }
                RaftAction::InstallSnapshotState(data) => {
                    self.meta.install_snapshot_bytes(&data)?;
                    for rec in self.meta.list_branch_leases() {
                        self.leases.sync_from_replicated(rec);
                    }
                }
                RaftAction::ApplyCommitted(entries) => {
                    self.apply_entries(entries)?;
                }
                RaftAction::RequestSnapshotBuild {
                    last_included_index,
                    last_included_term,
                } => {
                    snap_req = Some((last_included_index, last_included_term));
                }
                RaftAction::CompleteProposal {
                    proposal_id,
                    result,
                } => {
                    self.proposal_wait.lock().insert(proposal_id, result);
                }
                RaftAction::CompleteReadIndex { read_id, result } => {
                    self.read_wait.lock().insert(read_id, result);
                }
                RaftAction::LeadershipChanged { new_leader, term } => {
                    let _ = new_leader;
                    self.leases.advance_term(term.max(1));
                }
            }
        }
        if let Some((idx, term)) = snap_req {
            let data = self.meta.export_snapshot_bytes()?;
            let follow = {
                let mut c = self.core.lock();
                c.step(crate::raft::core::RaftEvent::SnapshotBuilt {
                    last_included_index: idx,
                    last_included_term: term,
                    data,
                })
            };
            self.process_actions(follow)?;
        }
        Ok(())
    }

    fn apply_entries(&self, entries: Vec<RaftLogEntry>) -> FsResult<()> {
        for e in entries {
            let res = match e.kind {
                RaftWireEntryKind::WalOp(ref bytes) => {
                    let op = RouteDMetadataStore::decode_wal_op(bytes)?;
                    if let RouteDWalOp::RecordLease(ref rec) = op {
                        self.leases.sync_from_replicated(rec.clone());
                    } else if let RouteDWalOp::RevokeLease {
                        branch_id,
                        lease_id,
                        fencing_token,
                    } = op
                    {
                        let _ = self
                            .leases
                            .revoke_lease(branch_id, lease_id, fencing_token);
                    }
                    self.meta.apply_replicated_wal_op(op)
                }
                RaftWireEntryKind::AddNode(_)
                | RaftWireEntryKind::RemoveNode(_)
                | RaftWireEntryKind::Noop => Ok(RouteDApplyOutput::Unit),
            };
            self.proposal_results.lock().insert(e.index, res);
            self.applied_index.store(e.index, Ordering::Release);
        }
        Ok(())
    }

    /// Starts a proposal on this node (must be leader) and returns its `proposal_id` + log index if single-node.
    pub fn start_propose(&self, kind: RaftWireEntryKind) -> u64 {
        let pid = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let actions = {
            let mut c = self.core.lock();
            c.step(crate::raft::core::RaftEvent::ClientPropose {
                proposal_id: pid,
                kind,
            })
        };
        let _ = self.process_actions(actions);
        pid
    }

    pub fn poll_proposal(&self, proposal_id: u64) -> Option<FsResult<RouteDApplyOutput>> {
        let res = self.proposal_wait.lock().remove(&proposal_id)?;
        match res {
            Ok(log_idx) => Some(
                self.proposal_results
                    .lock()
                    .remove(&log_idx)
                    .unwrap_or(Ok(RouteDApplyOutput::Unit)),
            ),
            Err(e) => Some(Err(e)),
        }
    }

    pub fn start_read_index(&self) -> u64 {
        let rid = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let actions = {
            let mut c = self.core.lock();
            c.step(crate::raft::core::RaftEvent::ClientReadIndex { read_id: rid })
        };
        let _ = self.process_actions(actions);
        rid
    }

    pub fn poll_read_index(&self, read_id: u64) -> Option<FsResult<u64>> {
        let res = self.read_wait.lock().get(&read_id).cloned()?;
        match res {
            Ok(idx) => {
                if self.applied_index.load(Ordering::Acquire) >= idx {
                    self.read_wait.lock().remove(&read_id);
                    Some(Ok(idx))
                } else {
                    None
                }
            }
            Err(e) => {
                self.read_wait.lock().remove(&read_id);
                Some(Err(e))
            }
        }
    }

    pub fn check_read_consistency(&self, consistency: ReadConsistency) -> FsResult<()> {
        let c = self.core.lock();
        match consistency {
            ReadConsistency::BoundedStale => Ok(()),
            ReadConsistency::LeaseRead => {
                if c.has_valid_leader_lease() {
                    Ok(())
                } else {
                    Err(FsError::NotLeader {
                        leader_hint: c.leader_id().map(|n| n.0),
                        term: c.current_term(),
                    })
                }
            }
            ReadConsistency::Linearizable => {
                if c.role() != Role::Leader {
                    return Err(FsError::NotLeader {
                        leader_hint: c.leader_id().map(|n| n.0),
                        term: c.current_term(),
                    });
                }
                // For single-node or valid leader lease / confirmed round, caller can also pump ReadIndex
                if c.voters().len() <= 1 || c.has_valid_leader_lease() {
                    Ok(())
                } else {
                    Err(FsError::NotLeader {
                        leader_hint: c.leader_id().map(|n| n.0),
                        term: c.current_term(),
                    })
                }
            }
        }
    }

    /// Synchronous replicated proposal when driving in-process or over loopback transport.
    pub fn propose_wal_op_blocking(
        &self,
        op: RouteDWalOp,
        peers: Option<&[Arc<RaftMetadataGroup>]>,
    ) -> FsResult<RouteDApplyOutput> {
        let bytes = RouteDMetadataStore::encode_wal_op(&op)?;
        let pid = self.start_propose(RaftWireEntryKind::WalOp(bytes));
        for iter in 0..64 {
            let mut moved = 0;
            if let Some(p) = peers {
                for node in p {
                    moved += node.flush_outbox();
                }
            } else {
                moved += self.flush_outbox();
            }
            if let Some(res) = self.poll_proposal(pid) {
                return res;
            }
            if moved == 0 && iter > 0 {
                std::thread::sleep(std::time::Duration::from_millis(5));
                self.tick();
            }
        }
        Err(FsError::Conflict("raft proposal timed out waiting for quorum".into()))
    }

    pub fn lookup_operation_replicated(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
    ) -> FsResult<Option<CommitOutcome>> {
        self.check_read_consistency(ReadConsistency::Linearizable)?;
        self.meta.lookup_operation(op_id, payload_digest)
    }
}

impl ClusterHandler for RaftMetadataGroup {
    fn handle_rpc(&self, from: NodeId, req: ClusterRpcRequest) -> FsResult<ClusterRpcResponse> {
        match req {
            ClusterRpcRequest::Raft(env) => {
                if env.shard_id != self.shard_id {
                    return Err(FsError::WrongShard {
                        expected_shard: self.shard_id.0,
                        shard_epoch: 0,
                    });
                }
                self.handle_raft_rpc(from, env.payload)?;
                if self.role() != Role::Leader {
                    self.flush_outbox();
                }
                Ok(ClusterRpcResponse::Unit)
            }
            ClusterRpcRequest::LeaseAcquire {
                branch_id,
                holder,
                ttl_ms,
                ..
            } => {
                self.check_read_consistency(ReadConsistency::Linearizable)?;
                let idx = self.commit_index() + 1;
                let rec: LeaseRecord = self.leases.acquire_lease(branch_id, holder, ttl_ms, idx)?;
                self.propose_wal_op_blocking(RouteDWalOp::RecordLease(rec.clone()), None)?;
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
                self.check_read_consistency(ReadConsistency::Linearizable)?;
                let rec = self.leases.renew_lease(
                    branch_id,
                    lease_id,
                    fencing_token,
                    holder,
                    ttl_ms,
                )?;
                self.propose_wal_op_blocking(RouteDWalOp::RecordLease(rec.clone()), None)?;
                Ok(ClusterRpcResponse::Lease(lease_record_to_grant(&rec)))
            }
            ClusterRpcRequest::LeaseRevoke {
                branch_id,
                lease_id,
                fencing_token,
                ..
            } => {
                self.check_read_consistency(ReadConsistency::Linearizable)?;
                self.leases.revoke_lease(branch_id, lease_id, fencing_token)?;
                self.propose_wal_op_blocking(
                    RouteDWalOp::RevokeLease {
                        branch_id,
                        lease_id,
                        fencing_token,
                    },
                    None,
                )?;
                Ok(ClusterRpcResponse::Unit)
            }
            ClusterRpcRequest::LeaseGet { branch_id, .. } => {
                self.check_read_consistency(ReadConsistency::Linearizable)?;
                Ok(ClusterRpcResponse::OptLease(self.leases.get_lease(branch_id)))
            }
            ClusterRpcRequest::MetaRead {
                consistency, op, ..
            } => {
                self.check_read_consistency(consistency)?;
                Ok(ClusterRpcResponse::MetaRead(self.read_server.handle_read(op)?))
            }
            ClusterRpcRequest::MetaLookupOp {
                op_id,
                payload_digest,
                ..
            } => Ok(ClusterRpcResponse::OpLookup(
                self.lookup_operation_replicated(op_id, payload_digest)?,
            )),
            ClusterRpcRequest::MetaMutate { lease, op, .. } => {
                self.check_read_consistency(ReadConsistency::Linearizable)?;
                let wal_op = mutate_op_to_wal_op(&self.leases, &self.meta, lease, op)?;
                let out = self.propose_wal_op_blocking(wal_op, None)?;
                Ok(ClusterRpcResponse::MetaMutate(apply_output_to_mutate_result(out)))
            }
            other => Err(FsError::CapabilityUnsupported(format!(
                "RaftMetadataGroup does not handle {:?}",
                other
            ))),
        }
    }
}

fn mutate_op_to_wal_op(
    leases: &LeaseManager,
    meta: &RouteDMetadataStore,
    lease: Option<fs_core::LeaseGuard>,
    op: MetaMutateOp,
) -> FsResult<RouteDWalOp> {
    let require_lease = |bid: BranchId| -> FsResult<()> {
        let g = lease.ok_or_else(|| FsError::StaleLease {
            lease_id: 0,
            fencing_token: 0,
            reason: format!("missing lease for branch {:?}", bid),
        })?;
        leases.validate_lease(bid, g)?;
        Ok(())
    };
    match op {
        MetaMutateOp::InitVolume {
            volume_id,
            root_mode,
            now_ns,
        } => Ok(RouteDWalOp::InitVolume {
            volume_id,
            root_mode,
            now_ns,
        }),
        MetaMutateOp::ApplyPlan(plan) => {
            require_lease(plan.branch_id)?;
            Ok(RouteDWalOp::ApplyPlan(plan))
        }
        MetaMutateOp::SyncDurable => {
            let _ = meta.sync_durable()?;
            Ok(RouteDWalOp::AllocIds(0))
        }
        MetaMutateOp::CreateSnapshot {
            volume_id,
            branch_id,
            name,
            durable,
            now_ns,
        } => {
            require_lease(branch_id)?;
            Ok(RouteDWalOp::CreateSnapshot {
                volume_id,
                branch_id,
                name,
                durable,
                now_ns,
            })
        }
        MetaMutateOp::DeleteSnapshot(s) => Ok(RouteDWalOp::DeleteSnapshot(s)),
        MetaMutateOp::CreateBranch {
            volume_id,
            name,
            base_commit,
            now_ns,
        } => Ok(RouteDWalOp::CreateBranch {
            volume_id,
            name,
            base_commit,
            now_ns,
        }),
        MetaMutateOp::DeleteBranch(b) => {
            require_lease(b)?;
            Ok(RouteDWalOp::DeleteBranch(b))
        }
        MetaMutateOp::RollbackBranch {
            branch_id,
            target_commit,
            ..
        } => {
            require_lease(branch_id)?;
            Ok(RouteDWalOp::RollbackBranch {
                branch_id,
                target_commit,
            })
        }
        MetaMutateOp::PublishCommit {
            branch_id,
            message,
            summary,
            now_ns,
        } => {
            require_lease(branch_id)?;
            Ok(RouteDWalOp::PublishCommit {
                branch_id,
                message,
                summary,
                now_ns,
            })
        }
        MetaMutateOp::RegisterSyncAnchor(a) => Ok(RouteDWalOp::RegisterSyncAnchor(a)),
        MetaMutateOp::RemoveSyncAnchor(id) => Ok(RouteDWalOp::RemoveSyncAnchor(id)),
        MetaMutateOp::PutObject(r) => Ok(RouteDWalOp::PutObject(r)),
        MetaMutateOp::TransitionObjectState {
            blob_id,
            expected,
            next,
        } => Ok(RouteDWalOp::TransitionObject {
            blob_id,
            expected,
            next,
        }),
        MetaMutateOp::UpdateObjectLocation {
            blob_id,
            expected_gen,
            new_location,
        } => Ok(RouteDWalOp::UpdateObjectLocation {
            blob_id,
            expected_gen,
            new_location,
        }),
        MetaMutateOp::AllocateIds(c) => Ok(RouteDWalOp::AllocIds(c)),
        MetaMutateOp::PublishRestoredCommit {
            volume_id,
            branch_id,
            parents,
            lineage_id,
            message,
            created_ns,
        } => {
            require_lease(branch_id)?;
            Ok(RouteDWalOp::PublishRestoredCommit {
                volume_id,
                branch_id,
                parents,
                lineage_id,
                message,
                created_ns,
            })
        }
        MetaMutateOp::PublishMergeCommit {
            volume_id,
            branch_id,
            parents,
            message,
            summary,
            now_ns,
        } => {
            require_lease(branch_id)?;
            Ok(RouteDWalOp::PublishMergeCommit {
                volume_id,
                branch_id,
                parents,
                message,
                summary,
                now_ns,
            })
        }
        MetaMutateOp::PutMergeSession(s) => {
            require_lease(s.target_branch)?;
            Ok(RouteDWalOp::PutMergeSession(s))
        }
        MetaMutateOp::DeleteMergeSession(id) => Ok(RouteDWalOp::DeleteMergeSession(id)),
        MetaMutateOp::ImportCommitSnapshot(exp) => Ok(RouteDWalOp::ImportCommitSnapshot(exp)),
        MetaMutateOp::AdvanceBranchHeadChecked {
            branch_id,
            expected_head,
            expected_epoch,
            new_head,
            summary,
            now_ns,
        } => {
            require_lease(branch_id)?;
            Ok(RouteDWalOp::AdvanceBranchHeadChecked {
                branch_id,
                expected_head,
                expected_epoch,
                new_head,
                summary,
                now_ns,
            })
        }
    }
}

fn apply_output_to_mutate_result(out: RouteDApplyOutput) -> MetaMutateResult {
    match out {
        RouteDApplyOutput::Unit => MetaMutateResult::Unit,
        RouteDApplyOutput::InitVolume {
            branch_id,
            commit_id,
        } => MetaMutateResult::InitVolume {
            branch_id,
            commit_id,
        },
        RouteDApplyOutput::CommitOutcome(o) => MetaMutateResult::CommitOutcome(o),
        RouteDApplyOutput::BranchMeta(b) => MetaMutateResult::Branch(b),
        RouteDApplyOutput::SnapshotMeta(s) => MetaMutateResult::Snapshot(s),
        RouteDApplyOutput::CommitNode(c) => MetaMutateResult::Commit(c),
        RouteDApplyOutput::AllocBase(u) => MetaMutateResult::U64(u),
        RouteDApplyOutput::Bool(b) => MetaMutateResult::Bool(b),
    }
}

/// Deterministic multi-node simulator for `RaftMetadataGroup` over `InMemoryFaultTransport`.
pub struct RaftClusterHarness {
    pub nodes: HashMap<NodeId, Arc<RaftMetadataGroup>>,
}

impl RaftClusterHarness {
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
        }
    }

    pub fn add_node(&mut self, group: Arc<RaftMetadataGroup>) {
        self.nodes.insert(group.node_id(), group);
    }

    pub fn step_ticks(&self, ticks: usize) {
        let mut ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        ids.sort();
        for _ in 0..ticks {
            for id in &ids {
                if let Some(n) = self.nodes.get(id) {
                    n.tick();
                }
            }
            for _ in 0..4 {
                let mut moved = 0;
                for id in &ids {
                    if let Some(n) = self.nodes.get(id) {
                        moved += n.flush_outbox();
                    }
                }
                if moved == 0 {
                    break;
                }
            }
        }
    }

    pub fn elect_leader(&self, max_ticks: usize) -> Option<Arc<RaftMetadataGroup>> {
        for _ in 0..max_ticks {
            self.step_ticks(1);
            if let Some(l) = self.unique_highest_term_leader(None) {
                return Some(l);
            }
        }
        None
    }

    pub fn elect_new_leader(
        &self,
        excluding: NodeId,
        max_ticks: usize,
    ) -> Option<Arc<RaftMetadataGroup>> {
        for _ in 0..max_ticks {
            self.step_ticks(1);
            if let Some(l) = self.unique_highest_term_leader(Some(excluding)) {
                return Some(l);
            }
        }
        None
    }

    fn unique_highest_term_leader(&self, excluding: Option<NodeId>) -> Option<Arc<RaftMetadataGroup>> {
        let mut leaders: Vec<_> = self
            .nodes
            .values()
            .filter(|n| n.role() == Role::Leader && excluding != Some(n.node_id()))
            .cloned()
            .collect();
        if leaders.is_empty() {
            return None;
        }
        let max_term = leaders.iter().map(|n| n.current_term()).max().unwrap_or(0);
        leaders.retain(|n| n.current_term() == max_term);
        if leaders.len() == 1 {
            Some(leaders.into_iter().next().unwrap())
        } else {
            None
        }
    }

    pub fn leader(&self) -> Option<Arc<RaftMetadataGroup>> {
        let mut leaders: Vec<_> = self
            .nodes
            .values()
            .filter(|n| n.role() == Role::Leader)
            .cloned()
            .collect();
        leaders.sort_by_key(|n| std::cmp::Reverse(n.current_term()));
        leaders.into_iter().next()
    }

    pub fn leaders_in_term(&self, term: u64) -> Vec<NodeId> {
        self.nodes
            .values()
            .filter(|n| n.role() == Role::Leader && n.current_term() == term)
            .map(|n| n.node_id())
            .collect()
    }

    pub fn propose_wal_op(
        &self,
        leader_id: NodeId,
        op: RouteDWalOp,
    ) -> FsResult<RouteDApplyOutput> {
        let leader = self
            .nodes
            .get(&leader_id)
            .ok_or(FsError::NotFound)?;
        let bytes = RouteDMetadataStore::encode_wal_op(&op)?;
        let pid = leader.start_propose(RaftWireEntryKind::WalOp(bytes));
        for _ in 0..40 {
            self.step_ticks(1);
            if let Some(res) = leader.poll_proposal(pid) {
                return res;
            }
        }
        Err(FsError::Conflict("raft proposal timed out".into()))
    }

    pub fn add_voter(&self, leader_id: NodeId, new_node: NodeId) -> FsResult<()> {
        let leader = self.nodes.get(&leader_id).ok_or(FsError::NotFound)?;
        let pid = leader.start_propose(RaftWireEntryKind::AddNode(new_node));
        for _ in 0..40 {
            self.step_ticks(1);
            if let Some(res) = leader.poll_proposal(pid) {
                return res.map(|_| ());
            }
        }
        Err(FsError::Conflict("add_voter timed out".into()))
    }

    pub fn remove_voter(&self, leader_id: NodeId, old_node: NodeId) -> FsResult<()> {
        let leader = self.nodes.get(&leader_id).ok_or(FsError::NotFound)?;
        let pid = leader.start_propose(RaftWireEntryKind::RemoveNode(old_node));
        for _ in 0..40 {
            self.step_ticks(1);
            if let Some(res) = leader.poll_proposal(pid) {
                return res.map(|_| ());
            }
        }
        Err(FsError::Conflict("remove_voter timed out".into()))
    }

    pub fn read_index(&self, leader_id: NodeId) -> FsResult<u64> {
        let leader = self.nodes.get(&leader_id).ok_or(FsError::NotFound)?;
        let rid = leader.start_read_index();
        for _ in 0..40 {
            self.step_ticks(1);
            if let Some(res) = leader.poll_read_index(rid) {
                return res;
            }
        }
        Err(FsError::NotLeader {
            leader_hint: leader.leader_id().map(|n| n.0),
            term: leader.current_term(),
        })
    }
}
