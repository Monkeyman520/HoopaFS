use parking_lot::Mutex;
use proto_common::{BranchEpoch, BranchId, FsError, FsResult, Handle, HandleId, InodeId};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidationEvent {
    pub branch: BranchId,
    pub old_epoch: BranchEpoch,
    pub new_epoch: BranchEpoch,
    pub invalidated_inodes: Vec<InodeId>,
}

#[derive(Debug, Clone)]
struct BranchFileState {
    epoch: BranchEpoch,
    head_snapshot_rev: u64,
    files: HashMap<InodeId, Vec<u8>>,
    /// Tracks dentries (name -> inode); open handles continue working after unlink within same Epoch (`INV-008`).
    dentries: HashMap<String, InodeId>,
    dirty_buffers: HashMap<InodeId, Vec<u8>>,
    snapshots: HashMap<u64, (HashMap<InodeId, Vec<u8>>, HashMap<String, InodeId>)>,
}

/// Enforces `BranchEpoch` revocation (`ESTALE` / `INV-029`), dirty buffer discard,
/// FUSE invalidation hooks, and same-epoch open-unlinked handle access (`INV-008`).
pub struct BranchHandleRegistry {
    branches: Mutex<HashMap<BranchId, BranchFileState>>,
    open_handles: Mutex<HashMap<HandleId, Handle>>,
    invalidation_hooks: Mutex<Vec<Box<dyn Fn(&InvalidationEvent) + Send + Sync>>>,
    next_handle_id: AtomicU64,
    next_inode_id: AtomicU64,
}

impl BranchHandleRegistry {
    pub fn new(initial_branch: BranchId) -> Self {
        let mut branches = HashMap::new();
        branches.insert(
            initial_branch,
            BranchFileState {
                epoch: BranchEpoch(1),
                head_snapshot_rev: 1,
                files: HashMap::new(),
                dentries: HashMap::new(),
                dirty_buffers: HashMap::new(),
                snapshots: HashMap::new(),
            },
        );
        Self {
            branches: Mutex::new(branches),
            open_handles: Mutex::new(HashMap::new()),
            invalidation_hooks: Mutex::new(Vec::new()),
            next_handle_id: AtomicU64::new(1),
            next_inode_id: AtomicU64::new(10),
        }
    }

    pub fn register_invalidation_hook<F>(&self, hook: F)
    where
        F: Fn(&InvalidationEvent) + Send + Sync + 'static,
    {
        self.invalidation_hooks.lock().push(Box::new(hook));
    }

    pub fn current_epoch(&self, branch: BranchId) -> FsResult<BranchEpoch> {
        self.branches
            .lock()
            .get(&branch)
            .map(|b| b.epoch)
            .ok_or(FsError::NotFound)
    }

    pub fn create_and_open(&self, branch: BranchId, name: &str, initial: &[u8]) -> FsResult<Handle> {
        let mut g = self.branches.lock();
        let st = g.get_mut(&branch).ok_or(FsError::NotFound)?;
        if st.dentries.contains_key(name) {
            return Err(FsError::AlreadyExists);
        }
        let iid = InodeId(self.next_inode_id.fetch_add(1, Ordering::Relaxed));
        st.files.insert(iid, initial.to_vec());
        st.dentries.insert(name.to_string(), iid);
        let hid = HandleId(self.next_handle_id.fetch_add(1, Ordering::Relaxed));
        let h = Handle {
            id: hid,
            branch_id: branch,
            epoch: st.epoch,
            inode_id: iid,
            can_read: true,
            can_write: true,
        };
        self.open_handles.lock().insert(hid, h);
        Ok(h)
    }

    pub fn unlink(&self, branch: BranchId, name: &str) -> FsResult<()> {
        let mut g = self.branches.lock();
        let st = g.get_mut(&branch).ok_or(FsError::NotFound)?;
        let iid = st.dentries.remove(name).ok_or(FsError::NotFound)?;
        // Keep `st.files[iid]` alive while open handles in same epoch reference it (INV-008).
        let handles = self.open_handles.lock();
        let still_open = handles
            .values()
            .any(|h| h.branch_id == branch && h.epoch == st.epoch && h.inode_id == iid);
        if !still_open {
            st.files.remove(&iid);
            st.dirty_buffers.remove(&iid);
        }
        Ok(())
    }

    pub fn snapshot(&self, branch: BranchId, snap_rev: u64) -> FsResult<()> {
        let mut g = self.branches.lock();
        let st = g.get_mut(&branch).ok_or(FsError::NotFound)?;
        // Flush dirty buffers into snapshot state
        for (iid, buf) in std::mem::take(&mut st.dirty_buffers) {
            st.files.insert(iid, buf);
        }
        let snap_data = (st.files.clone(), st.dentries.clone());
        st.snapshots.insert(snap_rev, snap_data);
        st.head_snapshot_rev = snap_rev;
        Ok(())
    }

    pub fn write_handle(&self, handle: &Handle, data: &[u8]) -> FsResult<()> {
        let mut g = self.branches.lock();
        let st = g.get_mut(&handle.branch_id).ok_or(FsError::NotFound)?;
        // INV-029: Any prior-epoch handle MUST return StaleEpoch (ESTALE).
        if st.epoch != handle.epoch {
            return Err(FsError::StaleEpoch);
        }
        if !handle.can_write {
            return Err(FsError::InvalidArgument("handle not writable".into()));
        }
        st.dirty_buffers.insert(handle.inode_id, data.to_vec());
        Ok(())
    }

    pub fn read_handle(&self, handle: &Handle) -> FsResult<Vec<u8>> {
        let g = self.branches.lock();
        let st = g.get(&handle.branch_id).ok_or(FsError::NotFound)?;
        if st.epoch != handle.epoch {
            return Err(FsError::StaleEpoch);
        }
        if !handle.can_read {
            return Err(FsError::InvalidArgument("handle not readable".into()));
        }
        if let Some(dirty) = st.dirty_buffers.get(&handle.inode_id) {
            return Ok(dirty.clone());
        }
        st.files
            .get(&handle.inode_id)
            .cloned()
            .ok_or(FsError::NotFound)
    }

    pub fn flush_handle(&self, handle: &Handle) -> FsResult<()> {
        let mut g = self.branches.lock();
        let st = g.get_mut(&handle.branch_id).ok_or(FsError::NotFound)?;
        if st.epoch != handle.epoch {
            return Err(FsError::StaleEpoch);
        }
        if let Some(dirty) = st.dirty_buffers.remove(&handle.inode_id) {
            st.files.insert(handle.inode_id, dirty);
        }
        Ok(())
    }

    pub fn close_handle(&self, handle: &Handle) -> FsResult<()> {
        let removed = self.open_handles.lock().remove(&handle.id);
        let Some(h) = removed else {
            return Ok(());
        };
        let mut g = self.branches.lock();
        if let Some(st) = g.get_mut(&h.branch_id) {
            let dentry_refs: HashSet<InodeId> = st.dentries.values().copied().collect();
            let other_open = self
                .open_handles
                .lock()
                .values()
                .any(|oh| oh.branch_id == h.branch_id && oh.epoch == st.epoch && oh.inode_id == h.inode_id);
            if !dentry_refs.contains(&h.inode_id) && !other_open {
                st.files.remove(&h.inode_id);
                st.dirty_buffers.remove(&h.inode_id);
            }
        }
        Ok(())
    }

    /// Atomic `Rollback`: switches `HEAD`, increments `BranchEpoch`, drops dirty buffers,
    /// and notifies protocol/FUSE invalidation hooks (`INV-029`).
    pub fn rollback_branch(&self, branch: BranchId, target_snap_rev: u64) -> FsResult<BranchEpoch> {
        let event = {
            let mut g = self.branches.lock();
            let st = g.get_mut(&branch).ok_or(FsError::NotFound)?;
            let (snap_files, snap_dentries) = st
                .snapshots
                .get(&target_snap_rev)
                .cloned()
                .ok_or(FsError::NotFound)?;

            let mut invalidated: HashSet<InodeId> = st.files.keys().copied().collect();
            invalidated.extend(st.dirty_buffers.keys().copied());
            invalidated.extend(snap_files.keys().copied());

            let old_epoch = st.epoch;
            let new_epoch = BranchEpoch(old_epoch.0 + 1);

            st.epoch = new_epoch;
            st.head_snapshot_rev = target_snap_rev;
            st.files = snap_files;
            st.dentries = snap_dentries;
            // Discard all uncommitted dirty buffers!
            st.dirty_buffers.clear();

            InvalidationEvent {
                branch,
                old_epoch,
                new_epoch,
                invalidated_inodes: invalidated.into_iter().collect(),
            }
        };

        for hook in self.invalidation_hooks.lock().iter() {
            hook(&event);
        }
        Ok(event.new_epoch)
    }

    pub fn dirty_buffer_count(&self, branch: BranchId) -> usize {
        self.branches
            .lock()
            .get(&branch)
            .map(|b| b.dirty_buffers.len())
            .unwrap_or(0)
    }
}
