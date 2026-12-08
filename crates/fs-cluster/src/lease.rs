use fs_core::{BranchId, FencingToken, FsError, FsResult, LeaseGrant, LeaseGuard, LeaseId, LeaseRecord, NodeId, now_unix_ns};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub trait LeaseClock: Send + Sync {
    fn now_ns(&self) -> u64;
}

#[derive(Debug, Default)]
pub struct SystemLeaseClock;

impl LeaseClock for SystemLeaseClock {
    fn now_ns(&self) -> u64 {
        now_unix_ns()
    }
}

/// Deterministic manual clock for testing lease expiration without wall-clock sleeps.
#[derive(Debug)]
pub struct ManualLeaseClock {
    now_ns: AtomicU64,
}

impl ManualLeaseClock {
    pub fn new(initial_ns: u64) -> Self {
        Self {
            now_ns: AtomicU64::new(initial_ns),
        }
    }

    pub fn advance_ms(&self, ms: u64) -> u64 {
        self.now_ns
            .fetch_add(ms.saturating_mul(1_000_000), Ordering::SeqCst)
            + ms.saturating_mul(1_000_000)
    }

    pub fn set_ns(&self, ns: u64) {
        self.now_ns.store(ns, Ordering::SeqCst);
    }
}

impl LeaseClock for ManualLeaseClock {
    fn now_ns(&self) -> u64 {
        self.now_ns.load(Ordering::SeqCst)
    }
}

#[derive(Debug)]
struct LeaseInner {
    grants: HashMap<BranchId, LeaseRecord>,
    next_lease_id: u64,
    next_token_seq: u64,
    current_term: u64,
}

/// Per-`Branch` write lease and monotonic `FencingToken` authority (`ADR-0018`, `INV-029`).
pub struct LeaseManager {
    inner: Mutex<LeaseInner>,
    clock: Arc<dyn LeaseClock>,
}

impl Default for LeaseManager {
    fn default() -> Self {
        Self::new(Arc::new(SystemLeaseClock))
    }
}

impl LeaseManager {
    pub fn new(clock: Arc<dyn LeaseClock>) -> Self {
        Self {
            inner: Mutex::new(LeaseInner {
                grants: HashMap::new(),
                next_lease_id: 1,
                next_token_seq: 0,
                current_term: 1,
            }),
            clock,
        }
    }

    pub fn with_initial_state(
        clock: Arc<dyn LeaseClock>,
        records: Vec<LeaseRecord>,
        max_token: FencingToken,
        term: u64,
    ) -> Self {
        let mut grants = HashMap::new();
        let mut max_lid = 0u64;
        for r in records {
            max_lid = max_lid.max(r.lease_id.0);
            grants.insert(r.branch_id, r);
        }
        Self {
            inner: Mutex::new(LeaseInner {
                grants,
                next_lease_id: max_lid + 1,
                next_token_seq: max_token.0 & 0xFFFF_FFFF,
                current_term: term.max((max_token.0 >> 32).max(1)),
            }),
            clock,
        }
    }

    pub fn now_ns(&self) -> u64 {
        self.clock.now_ns()
    }

    /// Advances the consensus term floor, monotonically fencing all lower-term tokens.
    pub fn advance_term(&self, new_term: u64) {
        let mut g = self.inner.lock();
        if new_term > g.current_term {
            g.current_term = new_term;
            g.next_token_seq = 0;
        }
    }

    pub fn current_max_token(&self) -> FencingToken {
        let g = self.inner.lock();
        FencingToken(((g.current_term) << 32) | (g.next_token_seq & 0xFFFF_FFFF))
    }

    /// Acquires or replaces an expired/same-holder lease on `branch_id`, returning a higher `FencingToken`.
    pub fn acquire_lease(
        &self,
        branch_id: BranchId,
        holder: NodeId,
        ttl_ms: u64,
        raft_index: u64,
    ) -> FsResult<LeaseRecord> {
        let now = self.clock.now_ns();
        let mut g = self.inner.lock();
        if let Some(existing) = g.grants.get(&branch_id) {
            if !existing.revoked && existing.expires_at_ns > now && existing.holder != holder {
                return Err(FsError::Conflict(format!(
                    "branch {:?} currently leased by {:?} (token {:?}) until {}ns",
                    branch_id, existing.holder, existing.fencing_token, existing.expires_at_ns
                )));
            }
        }
        g.next_token_seq += 1;
        let token = FencingToken((g.current_term << 32) | (g.next_token_seq & 0xFFFF_FFFF));
        let lease_id = LeaseId(g.next_lease_id);
        g.next_lease_id += 1;
        let rec = LeaseRecord {
            lease_id,
            branch_id,
            holder,
            fencing_token: token,
            term: g.current_term,
            raft_index,
            issued_at_ns: now,
            expires_at_ns: now.saturating_add(ttl_ms.max(1).saturating_mul(1_000_000)),
            revoked: false,
        };
        g.grants.insert(branch_id, rec.clone());
        Ok(rec)
    }

    /// Renews an active lease if `(lease_id, fencing_token)` matches and has not expired or been revoked.
    pub fn renew_lease(
        &self,
        branch_id: BranchId,
        lease_id: LeaseId,
        fencing_token: FencingToken,
        holder: NodeId,
        ttl_ms: u64,
    ) -> FsResult<LeaseRecord> {
        let now = self.clock.now_ns();
        let mut g = self.inner.lock();
        let rec = g.grants.get_mut(&branch_id).ok_or_else(|| FsError::StaleLease {
            lease_id: lease_id.0,
            fencing_token: fencing_token.0,
            reason: "no active lease for branch".into(),
        })?;
        if rec.revoked {
            return Err(FsError::StaleLease {
                lease_id: lease_id.0,
                fencing_token: fencing_token.0,
                reason: "lease was revoked".into(),
            });
        }
        if rec.lease_id != lease_id || rec.fencing_token != fencing_token || rec.holder != holder {
            return Err(FsError::StaleLease {
                lease_id: lease_id.0,
                fencing_token: fencing_token.0,
                reason: format!("superseded by {:?} (token {:?})", rec.lease_id, rec.fencing_token),
            });
        }
        if rec.expires_at_ns <= now {
            return Err(FsError::StaleLease {
                lease_id: lease_id.0,
                fencing_token: fencing_token.0,
                reason: "lease TTL expired".into(),
            });
        }
        rec.expires_at_ns = now.saturating_add(ttl_ms.max(1).saturating_mul(1_000_000));
        Ok(rec.clone())
    }

    pub fn revoke_lease(
        &self,
        branch_id: BranchId,
        lease_id: LeaseId,
        fencing_token: FencingToken,
    ) -> FsResult<()> {
        let mut g = self.inner.lock();
        if let Some(rec) = g.grants.get_mut(&branch_id) {
            if rec.lease_id == lease_id || rec.fencing_token <= fencing_token {
                rec.revoked = true;
            }
        }
        Ok(())
    }

    pub fn revoke_branch_all(&self, branch_id: BranchId) {
        let mut g = self.inner.lock();
        if let Some(rec) = g.grants.get_mut(&branch_id) {
            rec.revoked = true;
        }
    }

    /// Server-side fencing validation (`INV-029`). Rejects expired, revoked, missing, or superseded tokens.
    pub fn validate_lease(&self, branch_id: BranchId, guard: LeaseGuard) -> FsResult<LeaseRecord> {
        let now = self.clock.now_ns();
        let g = self.inner.lock();
        let rec = g.grants.get(&branch_id).ok_or_else(|| FsError::StaleLease {
            lease_id: guard.lease_id.0,
            fencing_token: guard.fencing_token.0,
            reason: "branch has no active lease".into(),
        })?;
        if rec.revoked {
            return Err(FsError::StaleLease {
                lease_id: guard.lease_id.0,
                fencing_token: guard.fencing_token.0,
                reason: "lease revoked".into(),
            });
        }
        if rec.lease_id != guard.lease_id || rec.fencing_token != guard.fencing_token {
            return Err(FsError::StaleLease {
                lease_id: guard.lease_id.0,
                fencing_token: guard.fencing_token.0,
                reason: format!(
                    "fenced by lease {:?} token {:?}",
                    rec.lease_id, rec.fencing_token
                ),
            });
        }
        if rec.expires_at_ns <= now {
            return Err(FsError::StaleLease {
                lease_id: guard.lease_id.0,
                fencing_token: guard.fencing_token.0,
                reason: "lease expired".into(),
            });
        }
        Ok(rec.clone())
    }

    /// Validates a raw monotonic `FencingToken` (used by distributed data plane / GC).
    pub fn validate_branch_token(&self, branch_id: BranchId, token: FencingToken) -> FsResult<()> {
        let now = self.clock.now_ns();
        let g = self.inner.lock();
        let rec = g.grants.get(&branch_id).ok_or_else(|| FsError::StaleLease {
            lease_id: 0,
            fencing_token: token.0,
            reason: "no lease for branch".into(),
        })?;
        if rec.revoked || rec.expires_at_ns <= now || token < rec.fencing_token {
            return Err(FsError::StaleLease {
                lease_id: rec.lease_id.0,
                fencing_token: token.0,
                reason: "stale or expired fencing token".into(),
            });
        }
        Ok(())
    }

    pub fn get_lease(&self, branch_id: BranchId) -> Option<LeaseGrant> {
        let now = self.clock.now_ns();
        self.inner.lock().grants.get(&branch_id).map(|r| LeaseGrant {
            lease_id: r.lease_id,
            branch_id: r.branch_id,
            holder: r.holder,
            fencing_token: r.fencing_token,
            issued_at_ns: r.issued_at_ns,
            expires_at_ns: r.expires_at_ns,
            revoked: r.revoked || r.expires_at_ns <= now,
        })
    }

    pub fn sync_from_replicated(&self, rec: LeaseRecord) {
        let mut g = self.inner.lock();
        let term = rec.term;
        let seq = rec.fencing_token.0 & 0xFFFF_FFFF;
        if term > g.current_term {
            g.current_term = term;
            g.next_token_seq = seq;
        } else if term == g.current_term && seq > g.next_token_seq {
            g.next_token_seq = seq;
        }
        g.next_lease_id = g.next_lease_id.max(rec.lease_id.0 + 1);
        g.grants.insert(rec.branch_id, rec);
    }
}

pub fn lease_record_to_grant(r: &LeaseRecord) -> LeaseGrant {
    LeaseGrant {
        lease_id: r.lease_id,
        branch_id: r.branch_id,
        holder: r.holder,
        fencing_token: r.fencing_token,
        issued_at_ns: r.issued_at_ns,
        expires_at_ns: r.expires_at_ns,
        revoked: r.revoked,
    }
}
