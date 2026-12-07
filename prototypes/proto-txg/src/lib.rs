use parking_lot::{Condvar, Mutex};
use proto_common::{
    BranchId, DurabilityMode, FsError, FsResult, MetadataEngine, MutationPlan, TxOutcome,
    TxgCoordinator, TxgId, WorkspaceId,
};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxgState {
    Open,
    Quiescing,
    Syncing,
    Committed,
    Failed,
    Retired,
}

#[derive(Debug, Clone)]
pub struct TxgRecord {
    pub id: TxgId,
    pub state: TxgState,
    pub branch_max_rev: HashMap<BranchId, u64>,
}

struct PendingSubmission {
    plan: MutationPlan,
    enqueued_at: Instant,
    done: Arc<(Mutex<Option<(TxOutcome, Duration)>>, Condvar)>,
}

struct SyncWaiter {
    branch: BranchId,
    target_rev: u64,
    done: Arc<(Mutex<Option<FsResult<TxgId>>>, Condvar)>,
}

struct SchedulerState {
    /// Bounded per-workspace submission queues for round-robin fairness.
    queues: BTreeMap<WorkspaceId, VecDeque<PendingSubmission>>,
    rr_order: VecDeque<WorkspaceId>,
    max_queue_per_workspace: usize,
    max_batch_size: usize,
    sync_waiters: Vec<SyncWaiter>,
    active_rev: HashMap<BranchId, u64>,
    durable_rev: HashMap<BranchId, u64>,
    txg_history: VecDeque<TxgRecord>,
    next_txg_id: u64,
    last_committed_txg: TxgId,
    inject_next_sync_failure: bool,
    failed_txg_pending: bool,
    shutdown: bool,
}

pub struct TxgMetricsSnapshot {
    pub total_committed: u64,
    pub total_conflicts: u64,
    pub total_aborted: u64,
    pub total_batches: u64,
    pub total_txgs: u64,
}

/// Prototype B: Single Authoritative Pool Writer with Parallel Prepare,
/// Per-Workspace Fairness, Group Commit (intra-batch visibility), and TXG/fsync Barrier.
pub struct TxgEngine<M: MetadataEngine + 'static> {
    meta: Arc<M>,
    state: Arc<(Mutex<SchedulerState>, Condvar)>,
    #[allow(dead_code)]
    durability: DurabilityMode,
    total_committed: Arc<AtomicU64>,
    total_conflicts: Arc<AtomicU64>,
    total_aborted: Arc<AtomicU64>,
    total_batches: Arc<AtomicU64>,
    total_txgs: Arc<AtomicU64>,
    stop_flag: Arc<AtomicBool>,
    writer_thread: Option<JoinHandle<()>>,
}

impl<M: MetadataEngine + 'static> TxgEngine<M> {
    pub fn new(
        meta: Arc<M>,
        max_queue_per_workspace: usize,
        max_batch_size: usize,
    ) -> Self {
        let durability = meta.durability_mode();
        Self::new_with_batch_durability(meta, max_queue_per_workspace, max_batch_size, durability)
    }

    pub fn new_with_batch_durability(
        meta: Arc<M>,
        max_queue_per_workspace: usize,
        max_batch_size: usize,
        durability: DurabilityMode,
    ) -> Self {
        let state = Arc::new((
            Mutex::new(SchedulerState {
                queues: BTreeMap::new(),
                rr_order: VecDeque::new(),
                max_queue_per_workspace: max_queue_per_workspace.max(1),
                max_batch_size: max_batch_size.max(1),
                sync_waiters: Vec::new(),
                active_rev: HashMap::new(),
                durable_rev: HashMap::new(),
                txg_history: VecDeque::new(),
                next_txg_id: 1,
                last_committed_txg: TxgId(0),
                inject_next_sync_failure: false,
                failed_txg_pending: false,
                shutdown: false,
            }),
            Condvar::new(),
        ));
        let total_committed = Arc::new(AtomicU64::new(0));
        let total_conflicts = Arc::new(AtomicU64::new(0));
        let total_aborted = Arc::new(AtomicU64::new(0));
        let total_batches = Arc::new(AtomicU64::new(0));
        let total_txgs = Arc::new(AtomicU64::new(0));
        let stop_flag = Arc::new(AtomicBool::new(false));

        let w_meta = Arc::clone(&meta);
        let w_state = Arc::clone(&state);
        let w_committed = Arc::clone(&total_committed);
        let w_conflicts = Arc::clone(&total_conflicts);
        let w_aborted = Arc::clone(&total_aborted);
        let w_batches = Arc::clone(&total_batches);
        let w_txgs = Arc::clone(&total_txgs);

        let handle = thread::spawn(move || {
            Self::writer_loop(
                w_meta,
                w_state,
                durability,
                w_committed,
                w_conflicts,
                w_aborted,
                w_batches,
                w_txgs,
            );
        });

        Self {
            meta,
            state,
            durability,
            total_committed,
            total_conflicts,
            total_aborted,
            total_batches,
            total_txgs,
            stop_flag,
            writer_thread: Some(handle),
        }
    }

    pub fn meta(&self) -> &Arc<M> {
        &self.meta
    }

    pub fn metrics(&self) -> TxgMetricsSnapshot {
        TxgMetricsSnapshot {
            total_committed: self.total_committed.load(Ordering::Relaxed),
            total_conflicts: self.total_conflicts.load(Ordering::Relaxed),
            total_aborted: self.total_aborted.load(Ordering::Relaxed),
            total_batches: self.total_batches.load(Ordering::Relaxed),
            total_txgs: self.total_txgs.load(Ordering::Relaxed),
        }
    }

    pub fn inject_next_txg_sync_failure(&self) {
        let (lock, cvar) = &*self.state;
        let mut g = lock.lock();
        g.inject_next_sync_failure = true;
        cvar.notify_all();
    }

    pub fn retry_failed_txgs(&self) -> FsResult<TxgId> {
        {
            let (lock, cvar) = &*self.state;
            let mut g = lock.lock();
            g.inject_next_sync_failure = false;
            g.failed_txg_pending = false;
            cvar.notify_all();
        }
        self.meta.sync_durable()?;
        let (lock, cvar) = &*self.state;
        let mut g = lock.lock();
        // Promote all Failed TXGs in order.
        let mut last_id = g.last_committed_txg;
        let mut promoted_revs: HashMap<BranchId, u64> = HashMap::new();
        for rec in &mut g.txg_history {
            if rec.state == TxgState::Failed {
                rec.state = TxgState::Committed;
                last_id = rec.id;
                for (&b, &r) in &rec.branch_max_rev {
                    let entry = promoted_revs.entry(b).or_insert(0);
                    if r > *entry {
                        *entry = r;
                    }
                }
            }
        }
        for (b, r) in promoted_revs {
            let cur = g.durable_rev.entry(b).or_insert(0);
            if r > *cur {
                *cur = r;
            }
        }
        g.last_committed_txg = last_id;
        Self::wake_satisfied_sync_waiters(&mut g, last_id);
        cvar.notify_all();
        Ok(last_id)
    }

    pub fn submit_with_queue_wait(&self, plan: MutationPlan) -> (TxOutcome, Duration) {
        let done = Arc::new((Mutex::new(None), Condvar::new()));
        let sub = PendingSubmission {
            plan,
            enqueued_at: Instant::now(),
            done: Arc::clone(&done),
        };
        {
            let (lock, cvar) = &*self.state;
            let mut g = lock.lock();
            let ws = sub.plan.workspace_id;
            while g
                .queues
                .get(&ws)
                .map(|q| q.len() >= g.max_queue_per_workspace)
                .unwrap_or(false)
            {
                if g.shutdown {
                    return (
                        TxOutcome::Aborted(FsError::Io("txg engine shutdown".into())),
                        Duration::ZERO,
                    );
                }
                cvar.wait(&mut g);
            }
            if !g.queues.contains_key(&ws) {
                g.queues.insert(ws, VecDeque::new());
                g.rr_order.push_back(ws);
            }
            g.queues.get_mut(&ws).unwrap().push_back(sub);
            cvar.notify_all();
        }
        let (lock, cvar) = &*done;
        let mut res = lock.lock();
        while res.is_none() {
            cvar.wait(&mut res);
        }
        res.take().unwrap()
    }

    fn wake_satisfied_sync_waiters(g: &mut SchedulerState, committed_txg: TxgId) {
        if g.failed_txg_pending {
            return;
        }
        let mut remaining = Vec::new();
        for w in std::mem::take(&mut g.sync_waiters) {
            let dur = g.durable_rev.get(&w.branch).copied().unwrap_or(0);
            if dur >= w.target_rev {
                let (wl, wc) = &*w.done;
                *wl.lock() = Some(Ok(committed_txg));
                wc.notify_all();
            } else {
                remaining.push(w);
            }
        }
        g.sync_waiters = remaining;
    }

    #[allow(clippy::too_many_arguments)]
    fn writer_loop(
        meta: Arc<M>,
        state: Arc<(Mutex<SchedulerState>, Condvar)>,
        durability: DurabilityMode,
        total_committed: Arc<AtomicU64>,
        total_conflicts: Arc<AtomicU64>,
        total_aborted: Arc<AtomicU64>,
        total_batches: Arc<AtomicU64>,
        total_txgs: Arc<AtomicU64>,
    ) {
        let (lock, cvar) = &*state;
        loop {
            let mut batch: Vec<PendingSubmission> = Vec::new();
            let mut has_sync_waiters;

            {
                let mut g = lock.lock();
                loop {
                    let any_queued = g.queues.values().any(|q| !q.is_empty());
                    has_sync_waiters = !g.sync_waiters.is_empty();
                    if any_queued || (has_sync_waiters && !g.failed_txg_pending) || g.shutdown {
                        break;
                    }
                    cvar.wait(&mut g);
                }
                if g.shutdown && !g.queues.values().any(|q| !q.is_empty()) {
                    return;
                }

                // Round-robin fairness drain across workspaces (1 item per workspace per turn up to max_batch_size)
                let max_b = g.max_batch_size;
                let mut empty_rounds = 0usize;
                while batch.len() < max_b && !g.rr_order.is_empty() {
                    let ws = g.rr_order.pop_front().unwrap();
                    let popped = g.queues.get_mut(&ws).and_then(|q| q.pop_front());
                    if let Some(sub) = popped {
                        batch.push(sub);
                        empty_rounds = 0;
                    } else {
                        empty_rounds += 1;
                    }
                    let still_nonempty = g.queues.get(&ws).map(|q| !q.is_empty()).unwrap_or(false);
                    if still_nonempty {
                        g.rr_order.push_back(ws);
                    } else {
                        g.queues.remove(&ws);
                    }
                    if empty_rounds >= g.rr_order.len().max(1) && batch.is_empty() {
                        break;
                    }
                }
                cvar.notify_all(); // wake blocked submitters if queue drained
            }

            let mut branch_revs: HashMap<BranchId, u64> = HashMap::new();
            if !batch.is_empty() {
                total_batches.fetch_add(1, Ordering::Relaxed);
                for sub in batch {
                    let qwait = sub.enqueued_at.elapsed();
                    let branch = sub.plan.branch_id;
                    let outcome = meta.apply_plan(&sub.plan);
                    match &outcome {
                        TxOutcome::Committed { revision } => {
                            total_committed.fetch_add(1, Ordering::Relaxed);
                            let entry = branch_revs.entry(branch).or_insert(0);
                            if *revision > *entry {
                                *entry = *revision;
                            }
                        }
                        TxOutcome::Conflict(_) => {
                            total_conflicts.fetch_add(1, Ordering::Relaxed);
                        }
                        TxOutcome::Aborted(_) | TxOutcome::Unknown(_) => {
                            total_aborted.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    let (dl, dc) = &*sub.done;
                    *dl.lock() = Some((outcome, qwait));
                    dc.notify_all();
                }
            }

            // Open -> Quiescing -> Syncing -> Committed / Failed -> Retired
            let should_sync = {
                let mut g = lock.lock();
                for (&b, &r) in &branch_revs {
                    let cur = g.active_rev.entry(b).or_insert(0);
                    if r > *cur {
                        *cur = r;
                    }
                }
                !branch_revs.is_empty() || (!g.sync_waiters.is_empty() && !g.failed_txg_pending)
            };

            if should_sync {
                let txg_id = {
                    let mut g = lock.lock();
                    let id = TxgId(g.next_txg_id);
                    g.next_txg_id += 1;
                    g.txg_history.push_back(TxgRecord {
                        id,
                        state: TxgState::Syncing,
                        branch_max_rev: branch_revs.clone(),
                    });
                    while g.txg_history.len() > 256 {
                        if let Some(front) = g.txg_history.front() {
                            if front.state == TxgState::Failed {
                                break;
                            }
                        }
                        g.txg_history.pop_front();
                    }
                    id
                };
                total_txgs.fetch_add(1, Ordering::Relaxed);

                let (fail_injected, already_failed_blocking) = {
                    let mut g = lock.lock();
                    let inj = if g.inject_next_sync_failure {
                        g.inject_next_sync_failure = false;
                        true
                    } else {
                        false
                    };
                    (inj, g.failed_txg_pending)
                };

                let sync_res = if fail_injected {
                    Err(FsError::Io("injected TXG sync failure".into()))
                } else if durability == DurabilityMode::Durable || has_sync_waiters {
                    meta.sync_durable()
                } else {
                    Ok(())
                };

                let mut g = lock.lock();
                if sync_res.is_err() || already_failed_blocking {
                    g.failed_txg_pending = true;
                    if let Some(rec) = g.txg_history.iter_mut().find(|r| r.id == txg_id) {
                        rec.state = TxgState::Failed;
                    }
                    // INV-020: fail/block dependent sync waiters rather than reporting premature success!
                    if fail_injected {
                        for w in std::mem::take(&mut g.sync_waiters) {
                            let (wl, wc) = &*w.done;
                            *wl.lock() = Some(Err(FsError::Io(
                                "TXG barrier failed; durable state preserved".into(),
                            )));
                            wc.notify_all();
                        }
                    }
                } else {
                    if let Some(rec) = g.txg_history.iter_mut().find(|r| r.id == txg_id) {
                        rec.state = TxgState::Committed;
                    }
                    for (&b, &r) in &branch_revs {
                        let cur = g.durable_rev.entry(b).or_insert(0);
                        if r > *cur {
                            *cur = r;
                        }
                    }
                    // Also cover current active_rev if no branch_revs were in this tick (e.g. explicit fsync after prior writeback).
                    for (b, ar) in g.active_rev.clone() {
                        let cur = g.durable_rev.entry(b).or_insert(0);
                        if ar > *cur {
                            *cur = ar;
                        }
                    }
                    g.last_committed_txg = txg_id;
                    Self::wake_satisfied_sync_waiters(&mut g, txg_id);
                }
            }
        }
    }
}

impl<M: MetadataEngine + 'static> TxgCoordinator for TxgEngine<M> {
    fn submit_plan(&self, plan: MutationPlan) -> TxOutcome {
        self.submit_with_queue_wait(plan).0
    }

    fn fsync_branch(&self, branch: BranchId) -> FsResult<TxgId> {
        let target_rev = {
            let (lock, _) = &*self.state;
            let g = lock.lock();
            if g.failed_txg_pending {
                return Err(FsError::Io(
                    "earlier TXG failed; cannot advance durable fsync barrier".into(),
                ));
            }
            let active = g
                .active_rev
                .get(&branch)
                .copied()
                .unwrap_or_else(|| self.meta.current_revision(branch).unwrap_or(0));
            let durable = g.durable_rev.get(&branch).copied().unwrap_or(0);
            if durable >= active && active > 0 {
                return Ok(g.last_committed_txg);
            }
            active
        };

        let done = Arc::new((Mutex::new(None), Condvar::new()));
        {
            let (lock, cvar) = &*self.state;
            let mut g = lock.lock();
            if g.failed_txg_pending {
                return Err(FsError::Io(
                    "earlier TXG failed; cannot advance durable fsync barrier".into(),
                ));
            }
            g.sync_waiters.push(SyncWaiter {
                branch,
                target_rev,
                done: Arc::clone(&done),
            });
            cvar.notify_all();
        }
        let (wl, wc) = &*done;
        let mut res = wl.lock();
        while res.is_none() {
            wc.wait(&mut res);
        }
        res.take().unwrap()
    }

    fn durable_revision(&self, branch: BranchId) -> FsResult<u64> {
        let (lock, _) = &*self.state;
        Ok(lock.lock().durable_rev.get(&branch).copied().unwrap_or(0))
    }
}

impl<M: MetadataEngine + 'static> Drop for TxgEngine<M> {
    fn drop(&mut self) {
        self.stop_flag.store(true, Ordering::Relaxed);
        {
            let (lock, cvar) = &*self.state;
            let mut g = lock.lock();
            g.shutdown = true;
            cvar.notify_all();
        }
        if let Some(h) = self.writer_thread.take() {
            let _ = h.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto_common::{BranchEpoch, InodeGen, InodeId, InodeMeta, MetaOp, OperationId, Predicate};
    use proto_meta::{MemKv, MemTreeWalEngine, MutableHeadEngine};
    use tempfile::tempdir;

    fn make_create_plan(
        op_id: u64,
        ws: WorkspaceId,
        branch: BranchId,
        parent: InodeId,
        name: &str,
        inode_id: InodeId,
    ) -> MutationPlan {
        MutationPlan::new(
            OperationId(op_id),
            ws,
            branch,
            BranchEpoch(1),
            vec![Predicate::NotExists {
                parent,
                name: name.to_string(),
            }],
            vec![
                MetaOp::CreateInode {
                    inode: InodeMeta::new_file(inode_id, InodeGen(1), 0o644),
                },
                MetaOp::PutDentry {
                    parent,
                    name: name.to_string(),
                    target: inode_id,
                },
            ],
        )
    }

    #[test]
    fn parallel_disjoint_workers_commit_without_spurious_head_conflicts() {
        let meta = Arc::new(MemTreeWalEngine::new_volatile());
        let txg = Arc::new(TxgEngine::new(meta.clone(), 64, 32));
        let mut handles = Vec::new();

        for w in 0..32u64 {
            let t = Arc::clone(&txg);
            handles.push(thread::spawn(move || {
                for j in 0..20u64 {
                    let iid = InodeId(1000 + w * 100 + j);
                    let name = format!("w{w}_f{j}");
                    let plan = make_create_plan(
                        w * 100 + j,
                        WorkspaceId(w + 1),
                        BranchId(0),
                        InodeId(1),
                        &name,
                        iid,
                    );
                    let out = t.submit_plan(plan);
                    assert!(matches!(out, TxOutcome::Committed { .. }), "{out:?}");
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        txg.fsync_branch(BranchId(0)).unwrap();
        let m = txg.metrics();
        assert_eq!(m.total_committed, 640);
        assert_eq!(m.total_conflicts, 0);
        assert_eq!(txg.durable_revision(BranchId(0)).unwrap(), 641);
    }

    #[test]
    fn intra_batch_visibility_and_structural_conflict_validation() {
        let meta = Arc::new(MutableHeadEngine::new("mh", Arc::new(MemKv::new())).unwrap());
        let txg = Arc::new(TxgEngine::new(meta.clone(), 64, 16));

        // Create parent dir /d
        let d_plan = MutationPlan::new(
            OperationId(1),
            WorkspaceId(1),
            BranchId(0),
            BranchEpoch(1),
            vec![Predicate::NotExists {
                parent: InodeId(1),
                name: "d".into(),
            }],
            vec![
                MetaOp::CreateInode {
                    inode: InodeMeta::new_dir(InodeId(10), InodeGen(1), 0o755),
                },
                MetaOp::PutDentry {
                    parent: InodeId(1),
                    name: "d".into(),
                    target: InodeId(10),
                },
            ],
        );
        assert!(matches!(txg.submit_plan(d_plan), TxOutcome::Committed { .. }));

        // Create child inside /d, then test rmdir with DirEmpty predicate fails cleanly
        let c_plan = make_create_plan(2, WorkspaceId(1), BranchId(0), InodeId(10), "child", InodeId(11));
        assert!(matches!(txg.submit_plan(c_plan), TxOutcome::Committed { .. }));

        let rmdir_plan = MutationPlan::new(
            OperationId(3),
            WorkspaceId(1),
            BranchId(0),
            BranchEpoch(1),
            vec![Predicate::DirEmpty { dir: InodeId(10) }],
            vec![
                MetaOp::RemoveDentry {
                    parent: InodeId(1),
                    name: "d".into(),
                },
                MetaOp::DeleteInode { id: InodeId(10) },
            ],
        );
        assert_eq!(txg.submit_plan(rmdir_plan), TxOutcome::Aborted(FsError::NotEmpty));

        // Two sequential plans for same file name: second sees first in Group Commit and fails AlreadyExists
        let p1 = make_create_plan(4, WorkspaceId(1), BranchId(0), InodeId(1), "dup", InodeId(12));
        let p2 = make_create_plan(5, WorkspaceId(2), BranchId(0), InodeId(1), "dup", InodeId(13));
        assert!(matches!(txg.submit_plan(p1), TxOutcome::Committed { .. }));
        assert_eq!(txg.submit_plan(p2), TxOutcome::Aborted(FsError::AlreadyExists));
    }

    #[test]
    fn failed_txg_blocks_dependent_fsync_until_safe_retry() {
        let tmp = tempdir().unwrap();
        let meta = Arc::new(
            MemTreeWalEngine::open_or_recover(tmp.path(), DurabilityMode::Writeback, 1000).unwrap(),
        );
        let txg = Arc::new(TxgEngine::new(meta.clone(), 32, 8));

        txg.inject_next_txg_sync_failure();
        let out = txg.submit_plan(make_create_plan(
            1,
            WorkspaceId(1),
            BranchId(0),
            InodeId(1),
            "a",
            InodeId(50),
        ));
        assert!(matches!(out, TxOutcome::Committed { .. }));

        // Subsequent fsync MUST fail/block because the earlier TXG sync failed (INV-020).
        let err = txg.fsync_branch(BranchId(0)).unwrap_err();
        assert!(matches!(err, FsError::Io(_)));
        assert_eq!(txg.durable_revision(BranchId(0)).unwrap(), 0);

        // Retry promotes failed TXG safely; durable revision advances!
        txg.retry_failed_txgs().unwrap();
        assert!(txg.durable_revision(BranchId(0)).unwrap() >= 2);
        drop(txg);
    }

    #[test]
    fn workspace_fairness_prevents_starvation() {
        let meta = Arc::new(MemTreeWalEngine::new_volatile());
        let txg = Arc::new(TxgEngine::new(meta, 8, 8));

        let t_heavy = {
            let t = Arc::clone(&txg);
            thread::spawn(move || {
                for i in 0..200u64 {
                    let p = make_create_plan(
                        1000 + i,
                        WorkspaceId(1),
                        BranchId(0),
                        InodeId(1),
                        &format!("heavy_{i}"),
                        InodeId(2000 + i),
                    );
                    let _ = t.submit_plan(p);
                }
            })
        };

        let mut light_max_wait = Duration::ZERO;
        for i in 0..20u64 {
            let p = make_create_plan(
                5000 + i,
                WorkspaceId(2),
                BranchId(0),
                InodeId(1),
                &format!("light_{i}"),
                InodeId(6000 + i),
            );
            let (out, wait) = txg.submit_with_queue_wait(p);
            assert!(matches!(out, TxOutcome::Committed { .. }));
            if wait > light_max_wait {
                light_max_wait = wait;
            }
        }
        t_heavy.join().unwrap();
        assert!(light_max_wait < Duration::from_secs(1));
    }
}
