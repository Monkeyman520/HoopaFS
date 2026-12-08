use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use fs_core::{
    AutoSyncPolicy, AutoSyncTrigger, BranchId, ChangeFeedHub, ChangeFeedNotice, FsError, FsResult,
    now_unix_ns,
};
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};

use crate::bidirectional::{
    BidirectionalSyncEngine, BidirectionalSyncOptions, BidirectionalSyncOutcome,
};
use crate::transport::SyncTransport;

/// Observable telemetry reported by [`AutoSyncScheduler`] (`SYN-011`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoSyncStats {
    pub cycles_run: u64,
    pub merges_published: u64,
    pub conflicts_staged: u64,
    pub failures: u64,
    pub backoff_events: u64,
    pub resync_notices: u64,
    pub running: bool,
    pub last_error: Option<String>,
}

struct SchedulerState {
    stats: AutoSyncStats,
    consecutive_failures: u32,
    next_allowed_ns: u64,
    last_event_ns: u64,
    pending_event: bool,
}

/// Bounded multi-device automatic synchronization scheduler (`SYN-011`) supporting
/// `Interval` and `ChangeFeedHub`-triggered sync with debounce, exponential backoff,
/// and concurrency caps.
pub struct AutoSyncScheduler {
    engine: Arc<BidirectionalSyncEngine>,
    remote: Arc<dyn SyncTransport>,
    local_branch: BranchId,
    remote_branch: BranchId,
    policy: AutoSyncPolicy,
    options: BidirectionalSyncOptions,
    state: Arc<Mutex<SchedulerState>>,
    stop_flag: Arc<AtomicBool>,
    wake_cv: Arc<(Mutex<bool>, Condvar)>,
    active_workers: Arc<AtomicUsize>,
    cycle_seq: AtomicU64,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl AutoSyncScheduler {
    pub fn new(
        engine: Arc<BidirectionalSyncEngine>,
        remote: Arc<dyn SyncTransport>,
        local_branch: BranchId,
        remote_branch: BranchId,
        policy: AutoSyncPolicy,
        options: BidirectionalSyncOptions,
    ) -> Self {
        Self {
            engine,
            remote,
            local_branch,
            remote_branch,
            policy,
            options,
            state: Arc::new(Mutex::new(SchedulerState {
                stats: AutoSyncStats::default(),
                consecutive_failures: 0,
                next_allowed_ns: 0,
                last_event_ns: 0,
                pending_event: false,
            })),
            stop_flag: Arc::new(AtomicBool::new(false)),
            wake_cv: Arc::new((Mutex::new(false), Condvar::new())),
            active_workers: Arc::new(AtomicUsize::new(0)),
            cycle_seq: AtomicU64::new(0),
            worker: Mutex::new(None),
        }
    }

    pub fn policy(&self) -> &AutoSyncPolicy {
        &self.policy
    }

    pub fn stats(&self) -> AutoSyncStats {
        self.state.lock().stats.clone()
    }

    /// Processes a `ChangeFeedNotice` (`EVT-001`), marking pending work for debounce (`INV-027`).
    pub fn notify_change_feed(&self, notice: &ChangeFeedNotice, now_ns: u64) {
        let mut g = self.state.lock();
        match notice {
            ChangeFeedNotice::Entry(e) if e.branch_id == self.local_branch => {
                g.pending_event = true;
                g.last_event_ns = now_ns;
            }
            ChangeFeedNotice::ResyncRequired { branch_id, .. }
                if *branch_id == self.local_branch =>
            {
                g.stats.resync_notices += 1;
                g.pending_event = true;
                g.last_event_ns = now_ns;
            }
            _ => {}
        }
        let (lock, cv) = &*self.wake_cv;
        *lock.lock() = true;
        cv.notify_all();
    }

    /// Subscribes to a `ChangeFeedHub` and drains pending notices into `notify_change_feed`.
    pub fn poll_feed_hub(
        &self,
        hub: &ChangeFeedHub,
        sub_id: u64,
        now_ns: u64,
    ) -> usize {
        let mut count = 0;
        if let Ok(notices) = hub.poll_subscription(sub_id, 64) {
            for notice in notices {
                if matches!(notice, ChangeFeedNotice::ResyncRequired { .. }) {
                    let _ = hub.ack_resync(sub_id);
                }
                self.notify_change_feed(&notice, now_ns);
                count += 1;
            }
        }
        count
    }

    /// Runs a single bounded synchronization attempt honoring concurrency, backoff, and debounce.
    pub fn run_once(&self, now_ns: u64) -> FsResult<Option<BidirectionalSyncOutcome>> {
        let max_conc = self.policy.max_concurrency.max(1);
        let prev = self.active_workers.fetch_add(1, Ordering::AcqRel);
        if prev >= max_conc {
            self.active_workers.fetch_sub(1, Ordering::AcqRel);
            return Err(FsError::WouldBlock(
                "auto-sync concurrency limit reached".into(),
            ));
        }

        let guard = ActiveGuard(&self.active_workers);
        {
            let g = self.state.lock();
            if now_ns < g.next_allowed_ns {
                return Ok(None);
            }
            if let AutoSyncTrigger::ChangeFeed { debounce_ms } = self.policy.trigger {
                if !g.pending_event {
                    return Ok(None);
                }
                let debounce_ns = debounce_ms.saturating_mul(1_000_000);
                if now_ns.saturating_sub(g.last_event_ns) < debounce_ns {
                    return Ok(None);
                }
            }
        }

        let seq = self.cycle_seq.fetch_add(1, Ordering::Relaxed);
        let mut opts = self.options.clone();
        opts.conflict_policy = self.policy.conflict_policy;
        opts.sync_options.max_bytes_per_sec = Some(self.policy.max_bytes_per_sec);
        opts.sync_options.max_concurrency = max_conc;
        opts.sync_options.sync_id = format!("{}-auto-{}", opts.sync_options.sync_id, seq);

        let res = self.engine.sync_bidirectional(
            self.local_branch,
            self.remote.as_ref(),
            self.remote_branch,
            opts,
            now_ns,
        );

        drop(guard);

        let mut g = self.state.lock();
        g.stats.cycles_run += 1;
        g.pending_event = false;
        match res {
            Ok(outcome) => {
                g.consecutive_failures = 0;
                g.next_allowed_ns = 0;
                g.stats.last_error = None;
                if outcome.published_commit.is_some() {
                    g.stats.merges_published += 1;
                }
                if outcome.staged_session_id.is_some() {
                    g.stats.conflicts_staged += 1;
                }
                Ok(Some(outcome))
            }
            Err(e) => {
                g.consecutive_failures = g.consecutive_failures.saturating_add(1);
                g.stats.failures += 1;
                g.stats.backoff_events += 1;
                g.stats.last_error = Some(e.to_string());
                let exp = (g.consecutive_failures - 1).min(16);
                let backoff_ms = self
                    .policy
                    .initial_backoff_ms
                    .max(1)
                    .saturating_mul(1u64 << exp)
                    .min(self.policy.max_backoff_ms.max(self.policy.initial_backoff_ms));
                g.next_allowed_ns = now_ns.saturating_add(backoff_ms.saturating_mul(1_000_000));
                Err(e)
            }
        }
    }

    /// Starts the bounded background auto-sync loop (`Interval` or `ChangeFeed` wakeups).
    pub fn start_background(self: &Arc<Self>, feed_hub: Option<Arc<ChangeFeedHub>>) {
        let mut wg = self.worker.lock();
        if wg.is_some() {
            return;
        }
        self.stop_flag.store(false, Ordering::Release);
        self.state.lock().stats.running = true;
        let sched = Arc::clone(self);
        let sub_id = feed_hub.as_ref().map(|h| {
            h.subscribe(self.local_branch, Default::default(), 64)
        });
        let handle = thread::spawn(move || {
            let tick_ms = match sched.policy.trigger {
                AutoSyncTrigger::Interval { interval_ms } => interval_ms.max(10),
                AutoSyncTrigger::ChangeFeed { debounce_ms } => (debounce_ms / 2).max(10),
            };
            while !sched.stop_flag.load(Ordering::Acquire) {
                if let (Some(h), Some(sid)) = (feed_hub.as_ref(), sub_id) {
                    sched.poll_feed_hub(h.as_ref(), sid, now_unix_ns());
                }
                let _ = sched.run_once(now_unix_ns());
                let (lock, cv) = &*sched.wake_cv;
                let mut woken = lock.lock();
                if !*woken && !sched.stop_flag.load(Ordering::Acquire) {
                    let _ = cv.wait_for(&mut woken, Duration::from_millis(tick_ms));
                }
                *woken = false;
            }
            sched.state.lock().stats.running = false;
        });
        *wg = Some(handle);
    }

    pub fn stop(&self) {
        self.stop_flag.store(true, Ordering::Release);
        let (lock, cv) = &*self.wake_cv;
        *lock.lock() = true;
        cv.notify_all();
        if let Some(handle) = self.worker.lock().take() {
            let _ = handle.join();
        }
        self.state.lock().stats.running = false;
    }
}

impl Drop for AutoSyncScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

struct ActiveGuard<'a>(&'a AtomicUsize);

impl<'a> Drop for ActiveGuard<'a> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
