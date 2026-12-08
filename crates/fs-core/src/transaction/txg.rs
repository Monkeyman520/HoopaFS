use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{FsError, FsResult};
use crate::profile::FilesystemProfile;
use crate::traits::{
    CommitOutcome, MetaOp, MutationPlan, ObjectRecord, SharedBlobStore, SharedMetadataStore,
};
use crate::types::{
    BlobState, BranchId, DurabilityMode, OperationId, ReserveClass, StorageTier, TxgId,
};

/// Transaction Group lifecycle state machine (TX-001, ADR-0003).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TxgState {
    Open,
    Quiescing,
    Syncing,
    Committed,
    Failed,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxgRecord {
    pub id: TxgId,
    pub state: TxgState,
    pub ops_count: usize,
    pub durable_rev: u64,
}

#[derive(Debug, Clone)]
pub struct TxgConfig {
    pub profile: FilesystemProfile,
    pub default_durability: DurabilityMode,
    pub max_group_ops: usize,
    pub max_history: usize,
}

impl Default for TxgConfig {
    fn default() -> Self {
        Self {
            profile: FilesystemProfile::DurableStorage,
            default_durability: DurabilityMode::Durable,
            max_group_ops: 64,
            max_history: 128,
        }
    }
}

/// Single-Pool TXG Coordinator enforcing Data-First ordering, Group Commit,
/// fsync barriers, capability honesty, and `OperationId` idempotency.
pub struct TxgCoordinator {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
    cfg: TxgConfig,
    commit_lock: Mutex<()>,
    next_txg_id: AtomicU64,
    op_epoch_prefix: u64,
    next_op_seq: AtomicU64,
    history: Mutex<VecDeque<TxgRecord>>,
}

impl TxgCoordinator {
    pub fn new(
        meta: SharedMetadataStore,
        blob: SharedBlobStore,
        cfg: TxgConfig,
    ) -> FsResult<Self> {
        let meta_caps = meta.capabilities();
        let blob_caps = blob.capabilities();
        cfg.profile.validate(&meta_caps, &blob_caps)?;
        if cfg.default_durability == DurabilityMode::Durable
            && (!meta_caps.durable_persistence || !blob_caps.durable_persistence)
        {
            return Err(FsError::CapabilityUnsupported(
                "durable TXG mode requires durable metadata and blob backends".into(),
            ));
        }

        let op_epoch = meta.allocate_ids(1)?;
        Ok(Self {
            meta,
            blob,
            cfg,
            commit_lock: Mutex::new(()),
            next_txg_id: AtomicU64::new(1),
            op_epoch_prefix: op_epoch << 32,
            next_op_seq: AtomicU64::new(1),
            history: Mutex::new(VecDeque::new()),
        })
    }

    pub fn profile(&self) -> FilesystemProfile {
        self.cfg.profile
    }

    pub fn default_durability(&self) -> DurabilityMode {
        self.cfg.default_durability
    }

    pub fn next_op_id(&self) -> OperationId {
        OperationId(self.op_epoch_prefix | self.next_op_seq.fetch_add(1, Ordering::Relaxed))
    }

    /// Stages immutable blob data in `BlobStore` under `Staged` protection (Data-First step 1).
    pub fn stage_blob(
        &self,
        data: &[u8],
        reserve: ReserveClass,
        exclusive_workspace_id: Option<u64>,
        active_rev: u64,
    ) -> FsResult<ObjectRecord> {
        let blob_id = self.blob.allocate_blob_id();
        let location = self.blob.write_blob(blob_id, data, reserve)?;
        Ok(ObjectRecord {
            blob_id,
            state: BlobState::Staged,
            location,
            size: data.len() as u64,
            exclusive_workspace_id,
            created_rev: active_rev,
            storage_tier: StorageTier::Hot,
            content_hash: None,
            security_domain: None,
        })
    }

    /// Commits a bounded `MutationPlan` through the single Pool writer TXG pipeline.
    /// Enforces `Data-First, Metadata-Second` when `!shared_transaction_domain`.
    pub fn commit_txg(
        &self,
        mut plan: MutationPlan,
        staged_objects: Vec<ObjectRecord>,
    ) -> FsResult<CommitOutcome> {
        if plan.durability == DurabilityMode::Durable
            && (!self.meta.capabilities().durable_persistence
                || !self.blob.capabilities().durable_persistence)
        {
            return Err(FsError::CapabilityUnsupported(
                "cannot commit Durable TXG on volatile backend".into(),
            ));
        }

        let txg_id = TxgId(self.next_txg_id.fetch_add(1, Ordering::Relaxed));
        let _writer_guard = self.commit_lock.lock();

        if let Some(existing) = self
            .meta
            .lookup_operation(plan.op_id, plan.payload_digest)?
        {
            return Ok(existing);
        }

        let shared_domain = self.meta.capabilities().shared_transaction_domain
            && self.blob.capabilities().shared_transaction_domain;

        // Data-First: flush staged blobs to durable storage before publishing metadata references (INV-003).
        if !staged_objects.is_empty() && !shared_domain {
            if let Err(e) = self.blob.sync_staged() {
                self.record_txg(TxgRecord {
                    id: txg_id,
                    state: TxgState::Failed,
                    ops_count: plan.ops.len(),
                    durable_rev: self.meta.durable_revision(),
                });
                return Err(e);
            }
        }

        // Promote staged objects to Published inside the atomic metadata transaction.
        // Preserve caller's original `plan.payload_digest` for `OperationId` idempotency lookup (INV-024).
        for mut obj in staged_objects {
            obj.state = BlobState::Published;
            plan.ops.push(MetaOp::RegisterObject(obj));
        }

        let is_durable = plan.durability == DurabilityMode::Durable;
        let outcome = match self.meta.apply_plan(plan) {
            Ok(out) => out,
            Err(e) => {
                self.record_txg(TxgRecord {
                    id: txg_id,
                    state: TxgState::Failed,
                    ops_count: 0,
                    durable_rev: self.meta.durable_revision(),
                });
                return Err(e);
            }
        };

        let durable_rev = if is_durable && matches!(outcome, CommitOutcome::Committed { .. }) {
            self.meta.sync_durable()?
        } else {
            self.meta.durable_revision()
        };

        self.record_txg(TxgRecord {
            id: txg_id,
            state: TxgState::Retired,
            ops_count: 1,
            durable_rev,
        });

        Ok(outcome)
    }

    /// Executes a group of independent plans in a single TXG barrier (Group Commit, ADR-0008).
    pub fn commit_group(
        &self,
        plans: Vec<(MutationPlan, Vec<ObjectRecord>)>,
        force_sync: bool,
    ) -> FsResult<Vec<FsResult<CommitOutcome>>> {
        let txg_id = TxgId(self.next_txg_id.fetch_add(1, Ordering::Relaxed));
        let _writer_guard = self.commit_lock.lock();

        let has_blobs = plans.iter().any(|(_, objs)| !objs.is_empty());
        let shared_domain = self.meta.capabilities().shared_transaction_domain
            && self.blob.capabilities().shared_transaction_domain;
        if has_blobs && !shared_domain {
            self.blob.sync_staged()?;
        }

        let mut results = Vec::with_capacity(plans.len());
        let mut any_durable = force_sync;
        let ops_total = plans.len();

        for (mut plan, staged_objects) in plans {
            if plan.durability == DurabilityMode::Durable {
                any_durable = true;
            }
            // Defer fsync to the end of the group for Group Commit throughput
            let saved_dur = plan.durability;
            if !shared_domain {
                plan.durability = DurabilityMode::Writeback;
            }
            for mut obj in staged_objects {
                obj.state = BlobState::Published;
                plan.ops.push(MetaOp::RegisterObject(obj));
            }
            let res = self.meta.apply_plan(plan);
            let _ = saved_dur;
            results.push(res);
        }

        let durable_rev = if any_durable {
            self.meta.sync_durable()?
        } else {
            self.meta.durable_revision()
        };

        self.record_txg(TxgRecord {
            id: txg_id,
            state: TxgState::Retired,
            ops_count: ops_total,
            durable_rev,
        });

        Ok(results)
    }

    /// Explicit `fsync` barrier guaranteeing all prior accepted branch writes reach `DurableState` (INV-010, INV-020).
    pub fn fsync_barrier(&self, _branch_id: BranchId) -> FsResult<u64> {
        if !self.meta.capabilities().durable_persistence
            || !self.blob.capabilities().durable_persistence
        {
            return Err(FsError::CapabilityUnsupported(
                "fsync barrier unsupported on volatile pool".into(),
            ));
        }
        let _writer_guard = self.commit_lock.lock();
        self.blob.sync_staged()?;
        let rev = self.meta.sync_durable()?;
        let txg_id = TxgId(self.next_txg_id.fetch_add(1, Ordering::Relaxed));
        self.record_txg(TxgRecord {
            id: txg_id,
            state: TxgState::Retired,
            ops_count: 0,
            durable_rev: rev,
        });
        Ok(rev)
    }

    /// Resolves an `Unknown` commit outcome idempotently by `OperationId` + payload digest (INV-024).
    pub fn resolve_unknown(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
        retry_plan: Option<(MutationPlan, Vec<ObjectRecord>)>,
    ) -> FsResult<CommitOutcome> {
        if let Some(outcome) = self.meta.lookup_operation(op_id, payload_digest)? {
            return Ok(outcome);
        }
        match retry_plan {
            Some((plan, objs)) => self.commit_txg(plan, objs),
            None => Ok(CommitOutcome::Unknown { op_id }),
        }
    }

    pub fn recent_txgs(&self) -> Vec<TxgRecord> {
        self.history.lock().iter().cloned().collect()
    }

    fn record_txg(&self, rec: TxgRecord) {
        let mut h = self.history.lock();
        if h.len() >= self.cfg.max_history {
            h.pop_front();
        }
        h.push_back(rec);
    }
}
