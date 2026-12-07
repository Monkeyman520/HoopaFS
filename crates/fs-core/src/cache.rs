use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

use crate::error::FsResult;
use crate::isolation::DualTrackQuota;
use crate::types::{BlobId, BranchEpoch, BranchId, InodeId, LocationGeneration, WorkspaceId};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    blob_id: BlobId,
    location_gen: LocationGeneration,
}

struct LruInner {
    max_bytes: usize,
    used_bytes: usize,
    entries: HashMap<CacheKey, Bytes>,
    order: VecDeque<CacheKey>,
}

/// Bounded `L1 ImmutableBlobCache` (ADR-0010, CACHE-001).
pub struct L1ImmutableBlobCache {
    inner: Mutex<LruInner>,
}

impl Default for L1ImmutableBlobCache {
    fn default() -> Self {
        Self::new(16 * 1024 * 1024)
    }
}

impl L1ImmutableBlobCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(LruInner {
                max_bytes,
                used_bytes: 0,
                entries: HashMap::new(),
                order: VecDeque::new(),
            }),
        }
    }

    pub fn get(&self, blob_id: BlobId, location_gen: LocationGeneration) -> Option<Bytes> {
        let key = CacheKey {
            blob_id,
            location_gen,
        };
        let mut g = self.inner.lock();
        let val = g.entries.get(&key).cloned()?;
        g.order.retain(|k| k != &key);
        g.order.push_back(key);
        Some(val)
    }

    pub fn insert(&self, blob_id: BlobId, location_gen: LocationGeneration, data: Bytes) {
        let mut g = self.inner.lock();
        if data.len() > g.max_bytes {
            return;
        }
        let key = CacheKey {
            blob_id,
            location_gen,
        };
        if let Some(old) = g.entries.remove(&key) {
            g.used_bytes = g.used_bytes.saturating_sub(old.len());
            g.order.retain(|k| k != &key);
        }
        while g.used_bytes + data.len() > g.max_bytes {
            if let Some(evict_key) = g.order.pop_front() {
                if let Some(evicted) = g.entries.remove(&evict_key) {
                    g.used_bytes = g.used_bytes.saturating_sub(evicted.len());
                }
            } else {
                break;
            }
        }
        g.used_bytes += data.len();
        g.order.push_back(key.clone());
        g.entries.insert(key, data);
    }

    pub fn used_bytes(&self) -> usize {
        self.inner.lock().used_bytes
    }

    pub fn clear(&self) {
        let mut g = self.inner.lock();
        g.entries.clear();
        g.order.clear();
        g.used_bytes = 0;
    }
}

#[derive(Debug, Clone)]
pub struct DirtyFileState {
    pub epoch: BranchEpoch,
    pub workspace_id: WorkspaceId,
    pub size_override: Option<u64>,
    pub truncate_floor: Option<u64>,
    pub writes: Vec<(u64, Vec<u8>)>,
    pub dirty_bytes: usize,
}

impl DirtyFileState {
    pub fn effective_size(&self, committed_size: u64) -> u64 {
        self.size_override.unwrap_or(committed_size)
    }

    pub fn apply_write(&mut self, offset: u64, data: &[u8]) -> usize {
        let delta = data.len();
        self.writes.push((offset, data.to_vec()));
        self.dirty_bytes += delta;
        let end = offset + data.len() as u64;
        if let Some(sz) = self.size_override {
            if end > sz {
                self.size_override = Some(end);
            }
        } else {
            self.size_override = Some(end);
        }
        delta
    }

    pub fn apply_truncate(&mut self, new_size: u64) -> usize {
        let mut retained_bytes = 0usize;
        let mut next_writes = Vec::with_capacity(self.writes.len());
        for (off, mut bytes) in std::mem::take(&mut self.writes) {
            if off >= new_size {
                continue;
            }
            let max_len = (new_size - off) as usize;
            if bytes.len() > max_len {
                bytes.truncate(max_len);
            }
            retained_bytes += bytes.len();
            next_writes.push((off, bytes));
        }
        let freed = self.dirty_bytes.saturating_sub(retained_bytes);
        self.writes = next_writes;
        self.dirty_bytes = retained_bytes;
        self.size_override = Some(new_size);
        self.truncate_floor = Some(match self.truncate_floor {
            Some(f) => f.min(new_size),
            None => new_size,
        });
        freed
    }
}

/// Shared per-Core Dirty Buffer Manager enforcing single-Core coherence (`INV-013`)
/// and atomic branch discard on `Rollback` (`INV-029`).
pub struct DirtyBufferManager {
    files: Mutex<BTreeMap<(BranchId, InodeId), DirtyFileState>>,
    quota: Arc<DualTrackQuota>,
}

impl DirtyBufferManager {
    pub fn new(quota: Arc<DualTrackQuota>) -> Self {
        Self {
            files: Mutex::new(BTreeMap::new()),
            quota,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn write_dirty(
        &self,
        branch_id: BranchId,
        epoch: BranchEpoch,
        workspace_id: WorkspaceId,
        inode_id: InodeId,
        committed_size: u64,
        offset: u64,
        data: &[u8],
    ) -> FsResult<u64> {
        self.quota
            .check_and_add_dirty(workspace_id, data.len() as isize)?;
        let mut g = self.files.lock();
        let entry = g
            .entry((branch_id, inode_id))
            .or_insert_with(|| DirtyFileState {
                epoch,
                workspace_id,
                size_override: Some(committed_size),
                truncate_floor: None,
                writes: Vec::new(),
                dirty_bytes: 0,
            });
        if entry.epoch != epoch {
            // Discard stale entry from previous epoch
            let old = entry.dirty_bytes;
            let _ = self
                .quota
                .check_and_add_dirty(entry.workspace_id, -(old as isize));
            *entry = DirtyFileState {
                epoch,
                workspace_id,
                size_override: Some(committed_size),
                truncate_floor: None,
                writes: Vec::new(),
                dirty_bytes: 0,
            };
        }
        entry.apply_write(offset, data);
        Ok(entry.effective_size(committed_size))
    }

    pub fn truncate_dirty(
        &self,
        branch_id: BranchId,
        epoch: BranchEpoch,
        workspace_id: WorkspaceId,
        inode_id: InodeId,
        new_size: u64,
    ) {
        let mut g = self.files.lock();
        let entry = g
            .entry((branch_id, inode_id))
            .or_insert_with(|| DirtyFileState {
                epoch,
                workspace_id,
                size_override: Some(new_size),
                truncate_floor: Some(new_size),
                writes: Vec::new(),
                dirty_bytes: 0,
            });
        let freed = entry.apply_truncate(new_size);
        if freed > 0 {
            let _ = self
                .quota
                .check_and_add_dirty(workspace_id, -(freed as isize));
        }
    }

    pub fn get_state(&self, branch_id: BranchId, inode_id: InodeId) -> Option<DirtyFileState> {
        self.files.lock().get(&(branch_id, inode_id)).cloned()
    }

    pub fn take_inode(&self, branch_id: BranchId, inode_id: InodeId) -> Option<DirtyFileState> {
        let removed = self.files.lock().remove(&(branch_id, inode_id));
        if let Some(ref st) = removed {
            if st.dirty_bytes > 0 {
                let _ = self
                    .quota
                    .check_and_add_dirty(st.workspace_id, -(st.dirty_bytes as isize));
            }
        }
        removed
    }

    pub fn dirty_inodes_for_branch(&self, branch_id: BranchId) -> Vec<InodeId> {
        self.files
            .lock()
            .keys()
            .filter(|(b, _)| *b == branch_id)
            .map(|(_, i)| *i)
            .collect()
    }

    pub fn discard_branch(&self, branch_id: BranchId) {
        let mut g = self.files.lock();
        let keys: Vec<(BranchId, InodeId)> = g
            .keys()
            .filter(|(b, _)| *b == branch_id)
            .cloned()
            .collect();
        for k in keys {
            if let Some(st) = g.remove(&k) {
                if st.dirty_bytes > 0 {
                    let _ = self
                        .quota
                        .check_and_add_dirty(st.workspace_id, -(st.dirty_bytes as isize));
                }
            }
        }
    }

    pub fn capture_branch(&self, branch_id: BranchId) -> Vec<(InodeId, DirtyFileState)> {
        self.files
            .lock()
            .iter()
            .filter(|((b, _), _)| *b == branch_id)
            .map(|((_, i), st)| (*i, st.clone()))
            .collect()
    }

    pub fn restore_branch(&self, branch_id: BranchId, snapshot: Vec<(InodeId, DirtyFileState)>) {
        self.discard_branch(branch_id);
        let mut g = self.files.lock();
        for (ino, st) in snapshot {
            let _ = self
                .quota
                .check_and_add_dirty(st.workspace_id, st.dirty_bytes as isize);
            g.insert((branch_id, ino), st);
        }
    }
}
