use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::types::{BranchEpoch, BranchId, CommitId};

/// Explicit separation of ActiveState (runtime), DurableState (crash-recoverable prefix),
/// and PublishedState (immutable Commit DAG node) per Branch (ARC-001, ADR-0003).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchStateSnapshot {
    pub branch_id: BranchId,
    pub epoch: BranchEpoch,
    pub active_rev: u64,
    pub durable_rev: u64,
    pub published_commit: CommitId,
}

#[derive(Debug, Default)]
pub struct ThreeStateTracker {
    branches: HashMap<BranchId, BranchStateSnapshot>,
}

impl ThreeStateTracker {
    pub fn record_branch(&mut self, snap: BranchStateSnapshot) {
        self.branches.insert(snap.branch_id, snap);
    }

    pub fn advance_active(&mut self, branch_id: BranchId, active_rev: u64) {
        if let Some(b) = self.branches.get_mut(&branch_id) {
            b.active_rev = active_rev;
        }
    }

    pub fn advance_durable(&mut self, durable_rev: u64) {
        for b in self.branches.values_mut() {
            if b.active_rev <= durable_rev {
                b.durable_rev = b.active_rev;
            }
        }
    }

    pub fn record_published(&mut self, branch_id: BranchId, commit_id: CommitId) {
        if let Some(b) = self.branches.get_mut(&branch_id) {
            b.published_commit = commit_id;
        }
    }

    pub fn record_rollback(&mut self, branch_id: BranchId, new_epoch: BranchEpoch, commit_id: CommitId, active_rev: u64) {
        if let Some(b) = self.branches.get_mut(&branch_id) {
            b.epoch = new_epoch;
            b.published_commit = commit_id;
            b.active_rev = active_rev;
        }
    }

    pub fn get(&self, branch_id: BranchId) -> Option<&BranchStateSnapshot> {
        self.branches.get(&branch_id)
    }
}
