use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::error::{FsError, FsResult};
use crate::types::{ThrottleConfig, WorkspaceId};

/// Fixed-point scaling factor (1000 milli-tokens per 1 unit) for smooth fractional token refill
/// without floating point arithmetic in the lock-free atomic hot path.
const MILLI: u64 = 1_000;

#[derive(Debug)]
struct AtomicTokenBucket {
    rate_per_sec: u64,
    capacity_milli: i64,
    tokens_milli: AtomicI64,
    last_refill_ns: AtomicU64,
}

impl AtomicTokenBucket {
    fn new(rate_per_sec: u64, burst: u64, now_ns: u64) -> Self {
        let cap_units = burst.max(rate_per_sec).max(1);
        let cap_milli = cap_units.saturating_mul(MILLI).min(i64::MAX as u64) as i64;
        Self {
            rate_per_sec,
            capacity_milli: cap_milli,
            tokens_milli: AtomicI64::new(cap_milli),
            last_refill_ns: AtomicU64::new(now_ns),
        }
    }

    /// Lock-free single-instruction fast-path token deduction (`fetch_sub`); only touches
    /// monotonic clocks or refill CAS loops on cold shortfall.
    #[inline]
    fn try_consume(&self, units: u64, start: &Instant) -> Result<(), Duration> {
        let cost_milli = units.max(1).saturating_mul(MILLI).min(i64::MAX as u64) as i64;
        if self.tokens_milli.fetch_sub(cost_milli, Ordering::Relaxed) >= cost_milli {
            return Ok(());
        }
        self.try_consume_slow(cost_milli, start)
    }

    #[cold]
    #[inline(never)]
    fn try_consume_slow(&self, cost_milli: i64, start: &Instant) -> Result<(), Duration> {
        // Restore our speculative subtraction while clamping at capacity_milli.
        let mut cur = self.tokens_milli.load(Ordering::Relaxed);
        loop {
            let restored = cur.saturating_add(cost_milli).min(self.capacity_milli);
            match self.tokens_milli.compare_exchange_weak(
                cur,
                restored,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    cur = restored;
                    break;
                }
                Err(actual) => cur = actual,
            }
        }
        loop {
            if cur >= cost_milli {
                match self.tokens_milli.compare_exchange_weak(
                    cur,
                    cur - cost_milli,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return Ok(()),
                    Err(actual) => {
                        cur = actual;
                        continue;
                    }
                }
            }

            let now_ns = start.elapsed().as_nanos() as u64;
            let prev_ns = self.last_refill_ns.load(Ordering::Relaxed);
            let elapsed_ns = now_ns.saturating_sub(prev_ns);
            if elapsed_ns > 0
                && self
                    .last_refill_ns
                    .compare_exchange(prev_ns, now_ns, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            {
                let added_milli = ((elapsed_ns as u128)
                    .saturating_mul(self.rate_per_sec as u128)
                    .saturating_mul(MILLI as u128)
                    / 1_000_000_000u128)
                    .min(i64::MAX as u128) as i64;
                if added_milli > 0 {
                    let mut t = self.tokens_milli.load(Ordering::Relaxed);
                    loop {
                        let next = t.saturating_add(added_milli).min(self.capacity_milli);
                        match self.tokens_milli.compare_exchange_weak(
                            t,
                            next,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        ) {
                            Ok(_) => {
                                cur = next;
                                break;
                            }
                            Err(actual) => t = actual,
                        }
                    }
                    if cur >= cost_milli {
                        continue;
                    }
                }
            }

            let deficit_milli = (cost_milli as i128 - (cur.max(0) as i128)).max(0) as u128;
            let rate_milli_per_ns = (self.rate_per_sec as u128) * (MILLI as u128);
            let wait_ns = if rate_milli_per_ns == 0 {
                1_000_000_000u64
            } else {
                ((deficit_milli * 1_000_000_000u128) / rate_milli_per_ns).max(1_000) as u64
            };
            return Err(Duration::from_nanos(wait_ns));
        }
    }

    #[inline]
    fn refund(&self, units: u64) {
        let refund_milli = units.max(1).saturating_mul(MILLI).min(i64::MAX as u64) as i64;
        let mut t = self.tokens_milli.load(Ordering::Relaxed);
        loop {
            let next = t.saturating_add(refund_milli).min(self.capacity_milli);
            match self.tokens_milli.compare_exchange_weak(
                t,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => t = actual,
            }
        }
    }
    #[inline]
    fn capacity_units(&self) -> u64 {
        (self.capacity_milli as u64) / MILLI
    }
}
/// Per-handle bounded token sub-lease cached inside `HandleRegistry` (`Mutex`-protected)
/// so high-throughput fast-path IOs consume credits without per-IO `lock xadd` RMWs.
#[derive(Debug, Clone, Copy, Default)]
pub struct HandleThrottleLease {
    pub read_ops: u64,
    pub read_bytes: u64,
    pub write_ops: u64,
    pub write_bytes: u64,
}

#[derive(Debug)]
pub struct ThrottleBuckets {
    pub config: ThrottleConfig,
    read_iops: Option<AtomicTokenBucket>,
    write_iops: Option<AtomicTokenBucket>,
    total_iops: Option<AtomicTokenBucket>,
    read_bps: Option<AtomicTokenBucket>,
    write_bps: Option<AtomicTokenBucket>,
    total_bps: Option<AtomicTokenBucket>,
    has_read_bps: bool,
    has_write_bps: bool,
}

impl ThrottleBuckets {
    fn from_config(config: ThrottleConfig, now_ns: u64) -> Self {
        let burst_ops = config.burst_ops.unwrap_or(0);
        let burst_bytes = config.burst_bytes.unwrap_or(0);
        let has_read_bps = config.read_bps.is_some() || config.total_bps.is_some();
        let has_write_bps = config.write_bps.is_some() || config.total_bps.is_some();
        Self {
            config,
            read_iops: config
                .read_iops
                .map(|r| AtomicTokenBucket::new(r, burst_ops, now_ns)),
            write_iops: config
                .write_iops
                .map(|r| AtomicTokenBucket::new(r, burst_ops, now_ns)),
            total_iops: config
                .total_iops
                .map(|r| AtomicTokenBucket::new(r, burst_ops, now_ns)),
            read_bps: config
                .read_bps
                .map(|r| AtomicTokenBucket::new(r, burst_bytes, now_ns)),
            write_bps: config
                .write_bps
                .map(|r| AtomicTokenBucket::new(r, burst_bytes, now_ns)),
            total_bps: config
                .total_bps
                .map(|r| AtomicTokenBucket::new(r, burst_bytes, now_ns)),
            has_read_bps,
            has_write_bps,
        }
    }

    #[inline]
    fn try_consume(
        &self,
        is_write: bool,
        bytes: usize,
        start: &Instant,
    ) -> Result<(), Duration> {
        self.try_consume_units(is_write, 1, bytes as u64, start)
    }

    #[inline]
    fn try_consume_units(
        &self,
        is_write: bool,
        ops: u64,
        bytes: u64,
        start: &Instant,
    ) -> Result<(), Duration> {
        let (b_ops, b_bytes) = if is_write {
            (&self.write_iops, &self.write_bps)
        } else {
            (&self.read_iops, &self.read_bps)
        };
        let mut ok_mask: u8 = 0;
        if let Some(b) = b_ops {
            if let Err(d) = b.try_consume(ops, start) {
                return self.abort_consume(d, is_write, ops, bytes, ok_mask, start);
            }
            ok_mask |= 1;
        }
        if bytes > 0 {
            if let Some(b) = b_bytes {
                if let Err(d) = b.try_consume(bytes, start) {
                    return self.abort_consume(d, is_write, ops, bytes, ok_mask, start);
                }
                ok_mask |= 2;
            }
        }
        if let Some(b) = &self.total_iops {
            if let Err(d) = b.try_consume(ops, start) {
                return self.abort_consume(d, is_write, ops, bytes, ok_mask, start);
            }
            ok_mask |= 4;
        }
        if bytes > 0 {
            if let Some(b) = &self.total_bps {
                if let Err(d) = b.try_consume(bytes, start) {
                    return self.abort_consume(d, is_write, ops, bytes, ok_mask, start);
                }
            }
        }
        Ok(())
    }

    /// Consumes 1 op + `bytes` via per-handle bounded lease (0 atomics on hit), refilling in
    /// small chunks only when all configured buckets for the direction have high burst capacity.
    #[inline]
    fn try_consume_leased(
        &self,
        lease: &mut HandleThrottleLease,
        is_write: bool,
        bytes: usize,
        start: &Instant,
    ) -> Result<(), Duration> {
        let (l_ops, l_bytes, has_bps) = if is_write {
            (&mut lease.write_ops, &mut lease.write_bytes, self.has_write_bps)
        } else {
            (&mut lease.read_ops, &mut lease.read_bytes, self.has_read_bps)
        };
        let need_bytes = if has_bps { bytes as u64 } else { 0 };
        if *l_ops >= 1 && *l_bytes >= need_bytes {
            *l_ops -= 1;
            *l_bytes -= need_bytes;
            return Ok(());
        }
        self.try_consume_leased_refill(lease, is_write, bytes, start)
    }

    #[cold]
    #[inline(never)]
    fn try_consume_leased_refill(
        &self,
        lease: &mut HandleThrottleLease,
        is_write: bool,
        bytes: usize,
        start: &Instant,
    ) -> Result<(), Duration> {
        let (dir_ops, dir_bps, has_bps) = if is_write {
            (&self.write_iops, &self.write_bps, self.has_write_bps)
        } else {
            (&self.read_iops, &self.read_bps, self.has_read_bps)
        };

        let mut min_ops_cap = u64::MAX;
        if let Some(b) = dir_ops {
            min_ops_cap = min_ops_cap.min(b.capacity_units());
        }
        if let Some(b) = &self.total_iops {
            min_ops_cap = min_ops_cap.min(b.capacity_units());
        }

        let mut min_bytes_cap = u64::MAX;
        if let Some(b) = dir_bps {
            min_bytes_cap = min_bytes_cap.min(b.capacity_units());
        }
        if let Some(b) = &self.total_bps {
            min_bytes_cap = min_bytes_cap.min(b.capacity_units());
        }

        let ops_ok = min_ops_cap == u64::MAX || min_ops_cap >= 1_024;
        let bytes_ok = !has_bps || (min_bytes_cap >= 1_048_576 && (bytes as u64) <= 1_048_576);

        if ops_ok && bytes_ok {
            let mut ops_chunk = if min_ops_cap == u64::MAX {
                2_048
            } else {
                (min_ops_cap / 128).clamp(1, 2_048)
            };
            let need_bytes = bytes as u64;
            let bytes_chunk = if has_bps && need_bytes > 0 {
                let max_bytes_chunk = (min_bytes_cap / 128).min(1_048_576);
                let max_ops_by_bytes = max_bytes_chunk / need_bytes;
                ops_chunk = ops_chunk.min(max_ops_by_bytes);
                ops_chunk.saturating_mul(need_bytes)
            } else {
                0
            };

            if ops_chunk >= 2
                && self
                    .try_consume_units(is_write, ops_chunk, bytes_chunk, start)
                    .is_ok()
            {
                let (l_ops, l_bytes) = if is_write {
                    (&mut lease.write_ops, &mut lease.write_bytes)
                } else {
                    (&mut lease.read_ops, &mut lease.read_bytes)
                };
                *l_ops = l_ops.saturating_add(ops_chunk - 1);
                if bytes_chunk > 0 {
                    *l_bytes = l_bytes.saturating_add(bytes_chunk - need_bytes);
                }
                return Ok(());
            }
        }

        self.try_consume_units(is_write, 1, bytes as u64, start)
    }

    fn refund_lease(&self, lease: &mut HandleThrottleLease) {
        if lease.read_ops > 0 || lease.read_bytes > 0 {
            self.refund_all_units(false, lease.read_ops, lease.read_bytes);
            lease.read_ops = 0;
            lease.read_bytes = 0;
        }
        if lease.write_ops > 0 || lease.write_bytes > 0 {
            self.refund_all_units(true, lease.write_ops, lease.write_bytes);
            lease.write_ops = 0;
            lease.write_bytes = 0;
        }
    }

    #[cold]
    #[inline(never)]
    fn abort_consume(
        &self,
        mut max_wait: Duration,
        is_write: bool,
        ops: u64,
        bytes: u64,
        ok_mask: u8,
        start: &Instant,
    ) -> Result<(), Duration> {
        let (b_ops, b_bytes) = if is_write {
            (&self.write_iops, &self.write_bps)
        } else {
            (&self.read_iops, &self.read_bps)
        };
        if (ok_mask & 1) != 0 {
            if let Some(b) = b_ops {
                b.refund(ops);
            }
        }
        if (ok_mask & 2) != 0 && bytes > 0 {
            if let Some(b) = b_bytes {
                b.refund(bytes);
            }
        } else if (ok_mask & 2) == 0 && (ok_mask & 1) != 0 && bytes > 0 {
            if let Some(b) = b_bytes {
                if let Err(d) = b.try_consume(bytes, start) {
                    max_wait = max_wait.max(d);
                } else {
                    b.refund(bytes);
                }
            }
        }
        if (ok_mask & 4) != 0 {
            if let Some(b) = &self.total_iops {
                b.refund(ops);
            }
        } else if (ok_mask & 4) == 0 {
            if let Some(b) = &self.total_iops {
                if let Err(d) = b.try_consume(ops, start) {
                    max_wait = max_wait.max(d);
                } else {
                    b.refund(ops);
                }
            }
        }
        if bytes > 0 {
            if let Some(b) = &self.total_bps {
                if let Err(d) = b.try_consume(bytes, start) {
                    max_wait = max_wait.max(d);
                } else {
                    b.refund(bytes);
                }
            }
        }
        Err(max_wait)
    }

    #[inline]
    fn refund_all(&self, is_write: bool, bytes: usize) {
        self.refund_all_units(is_write, 1, bytes as u64);
    }

    #[inline]
    fn refund_all_units(&self, is_write: bool, ops: u64, bytes: u64) {
        if ops > 0 {
            if is_write {
                if let Some(ref b) = self.write_iops {
                    b.refund(ops);
                }
            } else if let Some(ref b) = self.read_iops {
                b.refund(ops);
            }
            if let Some(ref b) = self.total_iops {
                b.refund(ops);
            }
        }
        if bytes > 0 {
            if is_write {
                if let Some(ref b) = self.write_bps {
                    b.refund(bytes);
                }
            } else if let Some(ref b) = self.read_bps {
                b.refund(bytes);
            }
            if let Some(ref b) = self.total_bps {
                b.refund(bytes);
            }
        }
    }
}

#[cold]
#[inline(never)]
fn rate_limited_err(ws: WorkspaceId, is_write: bool, bytes: usize) -> FsError {
    FsError::RateLimited(format!(
        "io throttle exceeded for {:?} ({}, {} bytes)",
        ws,
        if is_write { "write" } else { "read" },
        bytes
    ))
}

/// Lock-free atomic token-bucket IOPS & bandwidth rate limiter (`SEC-008`, `ADR-0015`):
/// - Single relaxed atomic load (`state_epoch == 0`) zero-lock fast bypass when unconfigured (`<= 3%` gate)
/// - Lock-free `fetch_sub` token counters + cached handle buckets (`<= 5%` enabled-under-quota gate)
/// - Sync `Reject` default (`FsError::RateLimited`), optional async bounded `Throttle(deadline)`.
#[derive(Debug)]
pub struct IoThrottle {
    /// `0` => completely disabled (fast bypass).
    /// Non-zero => `(version << 1) | (has_pool_limit as u64)` with `version >= 1`.
    state_epoch: AtomicU64,
    version: AtomicU64,
    start: Instant,
    pool_bucket: RwLock<Option<Arc<ThrottleBuckets>>>,
    workspaces: RwLock<HashMap<WorkspaceId, Arc<ThrottleBuckets>>>,
}

impl Default for IoThrottle {
    fn default() -> Self {
        Self::new()
    }
}

impl IoThrottle {
    pub fn new() -> Self {
        Self {
            state_epoch: AtomicU64::new(0),
            version: AtomicU64::new(0),
            start: Instant::now(),
            pool_bucket: RwLock::new(None),
            workspaces: RwLock::new(HashMap::new()),
        }
    }

    #[inline]
    pub fn is_active(&self) -> bool {
        self.state_epoch.load(Ordering::Relaxed) != 0
    }

    #[inline]
    pub fn epoch(&self) -> u64 {
        self.state_epoch.load(Ordering::Relaxed)
    }

    fn refresh_active_flag(&self) {
        let has_pool = self.pool_bucket.read().is_some();
        let has_ws = !self.workspaces.read().is_empty();
        let next = if !has_pool && !has_ws {
            0
        } else {
            let ver = self.version.fetch_add(1, Ordering::Relaxed) + 1;
            (ver << 1) | (has_pool as u64)
        };
        self.state_epoch.store(next, Ordering::Release);
    }

    pub fn set_pool_limit(&self, cfg: Option<ThrottleConfig>) {
        let now_ns = self.start.elapsed().as_nanos() as u64;
        let mut g = self.pool_bucket.write();
        *g = cfg
            .filter(|c| !c.is_unbounded())
            .map(|c| Arc::new(ThrottleBuckets::from_config(c, now_ns)));
        drop(g);
        self.refresh_active_flag();
    }

    pub fn register_workspace(&self, ws: WorkspaceId, cfg: ThrottleConfig) {
        let now_ns = self.start.elapsed().as_nanos() as u64;
        let mut g = self.workspaces.write();
        if cfg.is_unbounded() {
            g.remove(&ws);
        } else {
            g.insert(ws, Arc::new(ThrottleBuckets::from_config(cfg, now_ns)));
        }
        drop(g);
        self.refresh_active_flag();
    }

    pub fn clear_workspace(&self, ws: WorkspaceId) {
        self.workspaces.write().remove(&ws);
        self.refresh_active_flag();
    }

    pub fn workspace_config(&self, ws: WorkspaceId) -> Option<ThrottleConfig> {
        self.workspaces
            .read()
            .get(&ws)
            .map(|b| b.config)
    }

    pub fn pool_config(&self) -> Option<ThrottleConfig> {
        self.pool_bucket.read().as_ref().map(|b| b.config)
    }

    #[inline]
    pub fn resolve_workspace_bucket(&self, ws: WorkspaceId) -> Option<Arc<ThrottleBuckets>> {
        if self.state_epoch.load(Ordering::Relaxed) == 0 {
            return None;
        }
        self.workspaces.read().get(&ws).cloned()
    }

    /// Resolves cached bucket and current `state_epoch` snapshot cleanly for `OpenHandle`.
    #[inline]
    pub fn resolve_handle_cache(&self, ws: WorkspaceId) -> (Option<Arc<ThrottleBuckets>>, u64) {
        let ep = self.state_epoch.load(Ordering::Acquire);
        if ep == 0 {
            return (None, 0);
        }
        let bucket = self.workspaces.read().get(&ws).cloned();
        let ep_after = self.state_epoch.load(Ordering::Acquire);
        (bucket, ep_after)
    }

    /// Synchronous non-blocking rate check (`Reject` mode). Never sleeps.
    #[inline]
    pub fn check_sync(&self, ws: WorkspaceId, is_write: bool, bytes: usize) -> FsResult<()> {
        if self.state_epoch.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        if let Err(_wait) = self.reserve_or_wait_duration(ws, is_write, bytes) {
            return Err(rate_limited_err(ws, is_write, bytes));
        }
        Ok(())
    }

    /// Borrow-friendly fast handle throttle check:
    /// returns `Some(Ok(()))` or `Some(Err(..))` without extra locks when disabled or when
    /// `cached_epoch` matches and no pool-level ceiling is active; returns `None` if caller
    /// must fall back to `check_sync`.
    #[inline]
    pub fn check_handle_sync_fast(
        &self,
        ws: WorkspaceId,
        cached_bucket: Option<&ThrottleBuckets>,
        cached_epoch: u64,
        is_write: bool,
        bytes: usize,
    ) -> Option<FsResult<()>> {
        let st = self.state_epoch.load(Ordering::Relaxed);
        if st == 0 {
            return Some(Ok(()));
        }
        if st == cached_epoch && (st & 1) == 0 {
            if let Some(bucket) = cached_bucket {
                return Some(
                    bucket
                        .try_consume(is_write, bytes, &self.start)
                        .map_err(|_| rate_limited_err(ws, is_write, bytes)),
                );
            }
            return Some(Ok(()));
        }
        None
    }

    /// Leased handle fast-path check: amortizes atomic token consumption across a bounded
    /// per-handle sub-lease when operating under high-capacity limits (zero atomics per hit).
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn check_handle_sync_leased(
        &self,
        ws: WorkspaceId,
        cached_bucket: Option<&ThrottleBuckets>,
        cached_epoch: u64,
        lease: &mut HandleThrottleLease,
        is_write: bool,
        bytes: usize,
    ) -> Option<FsResult<()>> {
        let st = self.state_epoch.load(Ordering::Relaxed);
        if st == 0 {
            return Some(Ok(()));
        }
        if st == cached_epoch && (st & 1) == 0 {
            if let Some(bucket) = cached_bucket {
                return Some(
                    bucket
                        .try_consume_leased(lease, is_write, bytes, &self.start)
                        .map_err(|_| rate_limited_err(ws, is_write, bytes)),
                );
            }
            return Some(Ok(()));
        }
        *lease = HandleThrottleLease::default();
        None
    }

    /// Refunds unspent tokens from a handle lease upon handle close if the throttle epoch matches.
    pub fn refund_handle_lease(
        &self,
        cached_bucket: Option<&ThrottleBuckets>,
        cached_epoch: u64,
        lease: &mut HandleThrottleLease,
    ) {
        if self.state_epoch.load(Ordering::Relaxed) == cached_epoch {
            if let Some(bucket) = cached_bucket {
                bucket.refund_lease(lease);
                return;
            }
        }
        *lease = HandleThrottleLease::default();
    }

    /// Lock-free handle fast-path check using a cached workspace bucket pointer when available.
    #[inline]
    pub fn check_handle_sync(
        &self,
        ws: WorkspaceId,
        cached_bucket: Option<&Arc<ThrottleBuckets>>,
        cached_epoch: u64,
        is_write: bool,
        bytes: usize,
    ) -> FsResult<()> {
        if let Some(res) = self.check_handle_sync_fast(
            ws,
            cached_bucket.map(|b| b.as_ref()),
            cached_epoch,
            is_write,
            bytes,
        ) {
            return res;
        }
        self.check_sync(ws, is_write, bytes)
    }

    /// Attempts to consume tokens or returns the suggested wait duration if throttled.
    #[inline]
    pub fn reserve_or_wait_duration(
        &self,
        ws: WorkspaceId,
        is_write: bool,
        bytes: usize,
    ) -> Result<(), Duration> {
        if self.state_epoch.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        let mut ws_consumed: Option<Arc<ThrottleBuckets>> = None;
        let mut wait: Option<Duration> = None;
        if let Some(ws_bucket) = self.workspaces.read().get(&ws).cloned() {
            match ws_bucket.try_consume(is_write, bytes, &self.start) {
                Ok(()) => ws_consumed = Some(ws_bucket),
                Err(d) => wait = Some(d),
            }
        }
        if let Some(ref pool_b) = *self.pool_bucket.read() {
            if let Err(d) = pool_b.try_consume(is_write, bytes, &self.start) {
                if let Some(ref ws_b) = ws_consumed {
                    ws_b.refund_all(is_write, bytes);
                }
                wait = Some(match wait {
                    Some(prev) => prev.max(d),
                    None => d,
                });
            } else if wait.is_some() {
                pool_b.refund_all(is_write, bytes);
            }
        }
        match wait {
            Some(d) => Err(d),
            None => Ok(()),
        }
    }
}
