use parking_lot::Mutex;
use std::collections::HashMap;

use crate::error::{FsError, FsResult};
use crate::types::{AdvisoryLockKind, BranchId, HandleId, InodeId, PosixLockRange};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FlockEntry {
    handle_id: HandleId,
    kind: AdvisoryLockKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RangeLockEntry {
    handle_id: HandleId,
    owner_id: u64,
    pid: u32,
    kind: AdvisoryLockKind,
    start: u64,
    end: u64, // inclusive upper bound, u64::MAX for EOF
}

impl RangeLockEntry {
    fn overlaps(&self, start: u64, end: u64) -> bool {
        self.start <= end && start <= self.end
    }
}

#[derive(Debug, Default)]
struct InodeLocks {
    flock_locks: Vec<FlockEntry>,
    range_locks: Vec<RangeLockEntry>,
}

/// Manages POSIX advisory file locks (`FS-014`: whole-file `flock` and byte-range `fcntl`),
/// keyed by `(BranchId, InodeId)` with automatic cleanup on handle close and `BranchEpoch`
/// rollback (`INV-029`).
#[derive(Debug, Default)]
pub struct AdvisoryLockManager {
    table: Mutex<HashMap<(BranchId, InodeId), InodeLocks>>,
}

impl AdvisoryLockManager {
    pub fn new() -> Self {
        Self::default()
    }

    fn compute_end(start: u64, len: Option<u64>) -> u64 {
        match len {
            None | Some(0) => u64::MAX,
            Some(l) => start.saturating_add(l - 1),
        }
    }

    /// Whole-file `flock` advisory lock (non-blocking; conflicts return `FsError::WouldBlock`).
    pub fn flock(
        &self,
        branch_id: BranchId,
        inode_id: InodeId,
        handle_id: HandleId,
        kind: AdvisoryLockKind,
        nonblocking: bool,
    ) -> FsResult<()> {
        let mut g = self.table.lock();
        if kind == AdvisoryLockKind::Unlock {
            if let Some(entry) = g.get_mut(&(branch_id, inode_id)) {
                entry.flock_locks.retain(|l| l.handle_id != handle_id);
                if entry.flock_locks.is_empty() && entry.range_locks.is_empty() {
                    g.remove(&(branch_id, inode_id));
                }
            }
            return Ok(());
        }

        let entry = g.entry((branch_id, inode_id)).or_default();
        let conflict = entry.flock_locks.iter().any(|l| {
            l.handle_id != handle_id
                && (kind == AdvisoryLockKind::Exclusive || l.kind == AdvisoryLockKind::Exclusive)
        });
        if conflict {
            let _ = nonblocking;
            return Err(FsError::WouldBlock(format!(
                "flock conflict on ({:?}, {:?})",
                branch_id, inode_id
            )));
        }

        if let Some(existing) = entry
            .flock_locks
            .iter_mut()
            .find(|l| l.handle_id == handle_id)
        {
            existing.kind = kind;
        } else {
            entry.flock_locks.push(FlockEntry { handle_id, kind });
        }
        Ok(())
    }

    /// Probes for a conflicting byte-range lock (`F_GETLK`). Returns `None` if unlocked/compatible,
    /// or `Some(conflicting_range)` describing the first conflicting lock.
    pub fn getlk(
        &self,
        branch_id: BranchId,
        inode_id: InodeId,
        req: PosixLockRange,
    ) -> FsResult<Option<PosixLockRange>> {
        if req.kind == AdvisoryLockKind::Unlock {
            return Ok(None);
        }
        let end = Self::compute_end(req.start, req.len);
        let g = self.table.lock();
        let Some(entry) = g.get(&(branch_id, inode_id)) else {
            return Ok(None);
        };
        for l in &entry.range_locks {
            if l.owner_id != req.owner_id
                && l.overlaps(req.start, end)
                && (req.kind == AdvisoryLockKind::Exclusive
                    || l.kind == AdvisoryLockKind::Exclusive)
            {
                let len = if l.end == u64::MAX {
                    None
                } else {
                    Some(l.end - l.start + 1)
                };
                return Ok(Some(PosixLockRange {
                    kind: l.kind,
                    start: l.start,
                    len,
                    owner_id: l.owner_id,
                    pid: l.pid,
                }));
            }
        }
        Ok(None)
    }

    /// Sets, upgrades/downgrades, splits, or unlocks a byte-range lock (`F_SETLK`).
    pub fn setlk(
        &self,
        branch_id: BranchId,
        inode_id: InodeId,
        handle_id: HandleId,
        req: PosixLockRange,
    ) -> FsResult<()> {
        let end = Self::compute_end(req.start, req.len);
        if end < req.start {
            return Err(FsError::InvalidArgument("invalid lock range".into()));
        }

        let mut g = self.table.lock();
        if req.kind == AdvisoryLockKind::Unlock {
            if let Some(entry) = g.get_mut(&(branch_id, inode_id)) {
                Self::carve_owner_range(&mut entry.range_locks, req.owner_id, req.start, end);
                if entry.flock_locks.is_empty() && entry.range_locks.is_empty() {
                    g.remove(&(branch_id, inode_id));
                }
            }
            return Ok(());
        }

        let entry = g.entry((branch_id, inode_id)).or_default();
        let conflict = entry.range_locks.iter().any(|l| {
            l.owner_id != req.owner_id
                && l.overlaps(req.start, end)
                && (req.kind == AdvisoryLockKind::Exclusive
                    || l.kind == AdvisoryLockKind::Exclusive)
        });
        if conflict {
            return Err(FsError::WouldBlock(format!(
                "fcntl range lock conflict on ({:?}, {:?}) [{}..={}]",
                branch_id, inode_id, req.start, end
            )));
        }

        // Remove/split any overlapping ranges held by the same owner, then insert & coalesce.
        Self::carve_owner_range(&mut entry.range_locks, req.owner_id, req.start, end);
        entry.range_locks.push(RangeLockEntry {
            handle_id,
            owner_id: req.owner_id,
            pid: req.pid,
            kind: req.kind,
            start: req.start,
            end,
        });
        Self::coalesce_owner_ranges(&mut entry.range_locks, req.owner_id);
        Ok(())
    }

    fn carve_owner_range(
        locks: &mut Vec<RangeLockEntry>,
        owner_id: u64,
        cut_start: u64,
        cut_end: u64,
    ) {
        let mut next = Vec::with_capacity(locks.len());
        for l in locks.drain(..) {
            if l.owner_id != owner_id || !l.overlaps(cut_start, cut_end) {
                next.push(l);
                continue;
            }
            if l.start < cut_start {
                next.push(RangeLockEntry {
                    end: cut_start - 1,
                    ..l
                });
            }
            if l.end > cut_end {
                next.push(RangeLockEntry {
                    start: cut_end + 1,
                    ..l
                });
            }
        }
        *locks = next;
    }

    fn coalesce_owner_ranges(locks: &mut Vec<RangeLockEntry>, owner_id: u64) {
        let mut owner_locks: Vec<RangeLockEntry> = Vec::new();
        let mut other_locks: Vec<RangeLockEntry> = Vec::with_capacity(locks.len());
        for l in locks.drain(..) {
            if l.owner_id == owner_id {
                owner_locks.push(l);
            } else {
                other_locks.push(l);
            }
        }
        owner_locks.sort_by_key(|l| (l.start, l.end));
        let mut merged: Vec<RangeLockEntry> = Vec::with_capacity(owner_locks.len());
        for l in owner_locks {
            if let Some(last) = merged.last_mut() {
                if last.kind == l.kind
                    && last.handle_id == l.handle_id
                    && last.end.saturating_add(1) >= l.start
                {
                    last.end = last.end.max(l.end);
                    continue;
                }
            }
            merged.push(l);
        }
        other_locks.extend(merged);
        *locks = other_locks;
    }

    /// Releases all `flock` and `fcntl` locks associated with `handle_id`.
    pub fn release_handle(&self, branch_id: BranchId, inode_id: InodeId, handle_id: HandleId) {
        let mut g = self.table.lock();
        if let Some(entry) = g.get_mut(&(branch_id, inode_id)) {
            entry.flock_locks.retain(|l| l.handle_id != handle_id);
            entry.range_locks.retain(|l| l.handle_id != handle_id);
            if entry.flock_locks.is_empty() && entry.range_locks.is_empty() {
                g.remove(&(branch_id, inode_id));
            }
        }
    }

    /// Releases all advisory locks held on `branch_id` (e.g. on `BranchEpoch` rollback, `INV-029`).
    pub fn release_branch(&self, branch_id: BranchId) {
        self.table.lock().retain(|(b, _), _| *b != branch_id);
    }

    pub fn active_lock_count(&self, branch_id: BranchId, inode_id: InodeId) -> usize {
        self.table
            .lock()
            .get(&(branch_id, inode_id))
            .map(|e| e.flock_locks.len() + e.range_locks.len())
            .unwrap_or(0)
    }
}
