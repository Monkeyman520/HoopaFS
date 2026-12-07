use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use proto_common::{
    BlobId, BlobStore, BranchEpoch, BranchId, DurabilityMode, FsError, FsResult, Handle,
    HandleFastPath, HandleId, InodeId, WorkspaceId,
};
use proto_layout::PackSegmentStore;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Debug, Clone, Copy)]
pub struct HandleCapabilities {
    pub can_read: bool,
    pub can_write: bool,
}

#[derive(Debug, Clone)]
pub struct StatEntry {
    pub path: String,
    pub inode_id: InodeId,
    pub size: u64,
    pub epoch: BranchEpoch,
}

#[derive(Debug, Clone, Default)]
pub struct IoTelemetry {
    pub path_resolutions: u64,
    pub handle_fast_ops: u64,
    pub buffer_copy_bytes: u64,
}

#[derive(Debug, Clone)]
struct FileState {
    inode_id: InodeId,
    logical_size: u64,
    blob_id: Option<BlobId>,
    dirty_buf: Option<Vec<u8>>,
}

struct BranchNamespace {
    epoch: BranchEpoch,
    paths: HashMap<String, InodeId>,
    files: HashMap<InodeId, FileState>,
}

struct QuotaTracker {
    logical_limit: u64,
    exclusive_limit: u64,
    logical_used: u64,
    exclusive_used: u64,
}

/// Prototype E: Handle-based Native Fast Data Path (`read_at`, `write_at`, `read_into`,
/// `batch_stat`, and Vectored IO `readv`/`writev` over `bytes::Bytes`).
/// Enforces `Namespace` root containment (`INV-012`), live capability revocation (`INV-011`/`INV-021`),
/// `BranchEpoch` (`ESTALE` / `INV-029`), `DualTrackQuota`, and unified dirty buffers (`INV-013`).
pub struct HandleIoEngine {
    pack: Arc<PackSegmentStore>,
    l1_cache: RwLock<HashMap<BlobId, Bytes>>,
    l1_cache_cap_blobs: usize,
    branches: RwLock<HashMap<BranchId, BranchNamespace>>,
    handle_ws: RwLock<HashMap<HandleId, WorkspaceId>>,
    revoked_workspaces: RwLock<HashSet<WorkspaceId>>,
    revoked_handles: RwLock<HashSet<HandleId>>,
    quotas: Mutex<HashMap<WorkspaceId, QuotaTracker>>,
    next_inode_id: AtomicU64,
    next_handle_id: AtomicU64,
    next_blob_id: AtomicU64,
    pub path_resolutions: AtomicU64,
    pub handle_fast_ops: AtomicU64,
    pub buffer_copy_bytes: AtomicU64,
}

impl HandleIoEngine {
    pub fn new(pack: Arc<PackSegmentStore>) -> Self {
        let mut branches = HashMap::new();
        branches.insert(
            BranchId(0),
            BranchNamespace {
                epoch: BranchEpoch(1),
                paths: HashMap::new(),
                files: HashMap::new(),
            },
        );
        Self {
            pack,
            l1_cache: RwLock::new(HashMap::new()),
            l1_cache_cap_blobs: 64,
            branches: RwLock::new(branches),
            handle_ws: RwLock::new(HashMap::new()),
            revoked_workspaces: RwLock::new(HashSet::new()),
            revoked_handles: RwLock::new(HashSet::new()),
            quotas: Mutex::new(HashMap::new()),
            next_inode_id: AtomicU64::new(100),
            next_handle_id: AtomicU64::new(1),
            next_blob_id: AtomicU64::new(1),
            path_resolutions: AtomicU64::new(0),
            handle_fast_ops: AtomicU64::new(0),
            buffer_copy_bytes: AtomicU64::new(0),
        }
    }

    pub fn set_workspace_quota(
        &self,
        ws: WorkspaceId,
        logical_limit: u64,
        exclusive_limit: u64,
    ) {
        self.quotas.lock().insert(
            ws,
            QuotaTracker {
                logical_limit,
                exclusive_limit,
                logical_used: 0,
                exclusive_used: 0,
            },
        );
    }

    pub fn revoke_workspace(&self, ws: WorkspaceId) {
        self.revoked_workspaces.write().insert(ws);
    }

    pub fn revoke_handle(&self, id: HandleId) {
        self.revoked_handles.write().insert(id);
    }

    pub fn rollback_increment_epoch(&self, branch: BranchId) -> FsResult<BranchEpoch> {
        let mut bg = self.branches.write();
        let ns = bg.get_mut(&branch).ok_or(FsError::NotFound)?;
        ns.epoch = BranchEpoch(ns.epoch.0 + 1);
        for f in ns.files.values_mut() {
            f.dirty_buf = None;
        }
        Ok(ns.epoch)
    }

    pub fn list_entries(&self, branch: BranchId) -> FsResult<Vec<(String, InodeId, u64)>> {
        let bg = self.branches.read();
        let ns = bg.get(&branch).ok_or(FsError::NotFound)?;
        let mut entries: Vec<(String, InodeId, u64)> = ns
            .paths
            .iter()
            .filter_map(|(name, &iid)| {
                ns.files
                    .get(&iid)
                    .map(|f| (name.clone(), iid, f.logical_size))
            })
            .collect();
        entries.sort_by(|a, b| a.1 .0.cmp(&b.1 .0));
        Ok(entries)
    }

    pub fn lookup_entry(&self, branch: BranchId, name: &str) -> FsResult<(InodeId, u64)> {
        let clean = Self::sanitize_namespace_path(name)?;
        self.path_resolutions.fetch_add(1, Ordering::Relaxed);
        let bg = self.branches.read();
        let ns = bg.get(&branch).ok_or(FsError::NotFound)?;
        let iid = ns.paths.get(&clean).copied().ok_or(FsError::NotFound)?;
        let f = ns.files.get(&iid).ok_or(FsError::NotFound)?;
        Ok((iid, f.logical_size))
    }

    pub fn stat_inode(&self, branch: BranchId, inode_id: InodeId) -> FsResult<u64> {
        let bg = self.branches.read();
        let ns = bg.get(&branch).ok_or(FsError::NotFound)?;
        let f = ns.files.get(&inode_id).ok_or(FsError::NotFound)?;
        Ok(f.logical_size)
    }

    pub fn current_epoch(&self, branch: BranchId) -> FsResult<BranchEpoch> {
        let bg = self.branches.read();
        let ns = bg.get(&branch).ok_or(FsError::NotFound)?;
        Ok(ns.epoch)
    }

    pub fn open_by_inode(
        &self,
        ws: WorkspaceId,
        branch: BranchId,
        inode_id: InodeId,
        caps: HandleCapabilities,
    ) -> FsResult<Handle> {
        if self.revoked_workspaces.read().contains(&ws) {
            return Err(FsError::CapabilityUnsupported(
                "workspace capability revoked".into(),
            ));
        }
        let bg = self.branches.read();
        let ns = bg.get(&branch).ok_or(FsError::NotFound)?;
        if !ns.files.contains_key(&inode_id) {
            return Err(FsError::NotFound);
        }
        let hid = HandleId(self.next_handle_id.fetch_add(1, Ordering::Relaxed));
        self.handle_ws.write().insert(hid, ws);
        Ok(Handle {
            id: hid,
            branch_id: branch,
            epoch: ns.epoch,
            inode_id,
            can_read: caps.can_read,
            can_write: caps.can_write,
        })
    }

    pub fn telemetry(&self) -> IoTelemetry {
        IoTelemetry {
            path_resolutions: self.path_resolutions.load(Ordering::Relaxed),
            handle_fast_ops: self.handle_fast_ops.load(Ordering::Relaxed),
            buffer_copy_bytes: self.buffer_copy_bytes.load(Ordering::Relaxed),
        }
    }

    /// Strict Namespace root containment check (`INV-012`): normalizes relative components
    /// and rejects any `..` escape above root, NUL bytes, or Windows drive/UNC prefixes.
    fn sanitize_namespace_path(raw: &str) -> FsResult<String> {
        if raw.is_empty() || raw.contains('\0') || raw.contains(':') || raw.starts_with("\\\\") {
            return Err(FsError::InvalidArgument(format!("unsafe path: {raw}")));
        }
        let mut parts: Vec<&str> = Vec::new();
        for seg in raw.split(['/', '\\']) {
            if seg.is_empty() || seg == "." {
                continue;
            }
            if seg == ".." {
                if parts.pop().is_none() {
                    return Err(FsError::InvalidArgument(format!(
                        "namespace root escape rejected: {raw}"
                    )));
                }
            } else {
                parts.push(seg);
            }
        }
        if parts.is_empty() {
            return Err(FsError::InvalidArgument("empty resolved file path".into()));
        }
        Ok(parts.join("/"))
    }

    pub fn open(
        &self,
        ws: WorkspaceId,
        branch: BranchId,
        raw_path: &str,
        create: bool,
        caps: HandleCapabilities,
    ) -> FsResult<Handle> {
        if self.revoked_workspaces.read().contains(&ws) {
            return Err(FsError::CapabilityUnsupported("workspace capability revoked".into()));
        }
        let clean = Self::sanitize_namespace_path(raw_path)?;
        self.path_resolutions.fetch_add(1, Ordering::Relaxed);

        let mut bg = self.branches.write();
        let ns = bg.get_mut(&branch).ok_or(FsError::NotFound)?;
        let inode_id = match ns.paths.get(&clean).copied() {
            Some(id) => id,
            None if create => {
                let id = InodeId(self.next_inode_id.fetch_add(1, Ordering::Relaxed));
                ns.paths.insert(clean, id);
                ns.files.insert(
                    id,
                    FileState {
                        inode_id: id,
                        logical_size: 0,
                        blob_id: None,
                        dirty_buf: Some(Vec::new()),
                    },
                );
                id
            }
            None => return Err(FsError::NotFound),
        };
        let hid = HandleId(self.next_handle_id.fetch_add(1, Ordering::Relaxed));
        self.handle_ws.write().insert(hid, ws);
        Ok(Handle {
            id: hid,
            branch_id: branch,
            epoch: ns.epoch,
            inode_id,
            can_read: caps.can_read,
            can_write: caps.can_write,
        })
    }

    /// Path-based VFS read baseline (re-resolves path on every read for Prototype E comparison).
    pub fn path_vfs_read_at(
        &self,
        ws: WorkspaceId,
        branch: BranchId,
        raw_path: &str,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        let h = self.open(
            ws,
            branch,
            raw_path,
            false,
            HandleCapabilities {
                can_read: true,
                can_write: false,
            },
        )?;
        let mut buf = vec![0u8; len];
        let n = self.read_into_with_cache(&h, offset, &mut buf, false)?;
        buf.truncate(n);
        Ok(Bytes::from(buf))
    }

    pub fn batch_stat(&self, ws: WorkspaceId, branch: BranchId, paths: &[&str]) -> FsResult<Vec<StatEntry>> {
        if self.revoked_workspaces.read().contains(&ws) {
            return Err(FsError::CapabilityUnsupported("workspace revoked".into()));
        }
        let bg = self.branches.read();
        let ns = bg.get(&branch).ok_or(FsError::NotFound)?;
        let mut out = Vec::with_capacity(paths.len());
        for p in paths {
            let clean = Self::sanitize_namespace_path(p)?;
            self.path_resolutions.fetch_add(1, Ordering::Relaxed);
            let iid = ns.paths.get(&clean).copied().ok_or(FsError::NotFound)?;
            let f = ns.files.get(&iid).ok_or(FsError::NotFound)?;
            out.push(StatEntry {
                path: clean,
                inode_id: iid,
                size: f.logical_size,
                epoch: ns.epoch,
            });
        }
        Ok(out)
    }

    pub fn clear_l1_cache(&self) {
        self.l1_cache.write().clear();
    }

    /// Zero-intermediate-allocation `read_into` into caller-provided buffer (L1 Cache enabled).
    pub fn read_into(&self, handle: &Handle, offset: u64, dst: &mut [u8]) -> FsResult<usize> {
        self.read_into_with_cache(handle, offset, dst, true)
    }

    /// Direct `read_into` supporting explicit L1 cache toggle (`use_l1_cache`).
    pub fn read_into_with_cache(
        &self,
        handle: &Handle,
        offset: u64,
        dst: &mut [u8],
        use_l1_cache: bool,
    ) -> FsResult<usize> {
        self.check_handle_access(handle, false)?;
        self.handle_fast_ops.fetch_add(1, Ordering::Relaxed);

        let (dirty, blob_id, logical_size) = {
            let bg = self.branches.read();
            let ns = bg.get(&handle.branch_id).ok_or(FsError::NotFound)?;
            if ns.epoch != handle.epoch {
                return Err(FsError::StaleEpoch);
            }
            let f = ns.files.get(&handle.inode_id).ok_or(FsError::NotFound)?;
            (f.dirty_buf.clone(), f.blob_id, f.logical_size)
        };
        if offset >= logical_size || dst.is_empty() {
            return Ok(0);
        }
        let avail = (logical_size - offset) as usize;
        let to_read = dst.len().min(avail);
        if let Some(buf) = dirty {
            let s = offset as usize;
            let e = (s + to_read).min(buf.len());
            if s < e {
                let n = e - s;
                dst[..n].copy_from_slice(&buf[s..e]);
                self.buffer_copy_bytes.fetch_add(n as u64, Ordering::Relaxed);
                return Ok(n);
            }
            return Ok(0);
        }
        if let Some(bid) = blob_id {
            if use_l1_cache {
                if let Some(cached) = self.l1_cache.read().get(&bid).cloned() {
                    let s = offset as usize;
                    let e = (s + to_read).min(cached.len());
                    let n = e.saturating_sub(s);
                    dst[..n].copy_from_slice(&cached[s..e]);
                    self.buffer_copy_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    return Ok(n);
                }
                let full = Bytes::from(self.pack.get_blob(bid)?);
                let s = offset as usize;
                let e = (s + to_read).min(full.len());
                let n = e.saturating_sub(s);
                dst[..n].copy_from_slice(&full[s..e]);
                self.buffer_copy_bytes.fetch_add(n as u64, Ordering::Relaxed);
                let mut cg = self.l1_cache.write();
                if cg.len() >= self.l1_cache_cap_blobs {
                    cg.clear();
                }
                cg.insert(bid, full);
                return Ok(n);
            }
            let slice = self.pack.read_blob_range(bid, offset, to_read)?;
            let n = slice.len();
            dst[..n].copy_from_slice(&slice);
            self.buffer_copy_bytes.fetch_add(n as u64, Ordering::Relaxed);
            return Ok(n);
        }
        Ok(0)
    }

    pub fn flush_inode(&self, handle: &Handle, durability: DurabilityMode) -> FsResult<()> {
        self.check_handle_access(handle, false)?;
        let (dirty_opt, inode_id) = {
            let bg = self.branches.read();
            let ns = bg.get(&handle.branch_id).ok_or(FsError::NotFound)?;
            if ns.epoch != handle.epoch {
                return Err(FsError::StaleEpoch);
            }
            let f = ns.files.get(&handle.inode_id).ok_or(FsError::NotFound)?;
            (f.dirty_buf.clone(), f.inode_id)
        };
        if let Some(buf) = dirty_opt {
            let bid = BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed));
            self.pack.put_blob(bid, &buf, durability)?;
            let mut bg = self.branches.write();
            if let Some(ns) = bg.get_mut(&handle.branch_id) {
                if ns.epoch != handle.epoch {
                    return Err(FsError::StaleEpoch);
                }
                if let Some(f) = ns.files.get_mut(&inode_id) {
                    f.blob_id = Some(bid);
                    f.dirty_buf = None;
                }
            }
        }
        Ok(())
    }

    pub fn truncate_handle(&self, handle: &Handle, new_size: u64) -> FsResult<()> {
        let ws = self.check_handle_access(handle, true)?;
        let mut bg = self.branches.write();
        let ns = bg.get_mut(&handle.branch_id).ok_or(FsError::NotFound)?;
        if ns.epoch != handle.epoch {
            return Err(FsError::StaleEpoch);
        }
        let f = ns.files.get_mut(&handle.inode_id).ok_or(FsError::NotFound)?;
        let old_len = f.logical_size;

        {
            let mut qg = self.quotas.lock();
            if let Some(q) = qg.get_mut(&ws) {
                let next_logical = q.logical_used.saturating_sub(old_len).saturating_add(new_size);
                if next_logical > q.logical_limit {
                    return Err(FsError::NoSpace);
                }
                q.logical_used = next_logical;
            }
        }

        if f.dirty_buf.is_none() {
            let base = if let Some(bid) = f.blob_id {
                self.pack.get_blob(bid)?
            } else {
                Vec::new()
            };
            f.dirty_buf = Some(base);
        }
        let buf = f.dirty_buf.as_mut().unwrap();
        buf.resize(new_size as usize, 0);
        f.logical_size = new_size;
        Ok(())
    }

    fn check_handle_access(&self, handle: &Handle, write: bool) -> FsResult<WorkspaceId> {
        if self.revoked_handles.read().contains(&handle.id) {
            return Err(FsError::CapabilityUnsupported("handle revoked".into()));
        }
        let ws = self
            .handle_ws
            .read()
            .get(&handle.id)
            .copied()
            .ok_or(FsError::NotFound)?;
        if self.revoked_workspaces.read().contains(&ws) {
            return Err(FsError::CapabilityUnsupported("workspace capability revoked".into()));
        }
        if write && !handle.can_write {
            return Err(FsError::CapabilityUnsupported("write capability denied".into()));
        }
        if !write && !handle.can_read {
            return Err(FsError::CapabilityUnsupported("read capability denied".into()));
        }
        Ok(ws)
    }
}

impl HandleFastPath for HandleIoEngine {
    fn read_at(&self, handle: &Handle, offset: u64, len: usize) -> FsResult<Bytes> {
        let mut buf = vec![0u8; len];
        let n = self.read_into(handle, offset, &mut buf)?;
        buf.truncate(n);
        Ok(Bytes::from(buf))
    }

    fn write_at(&self, handle: &Handle, offset: u64, data: &[u8]) -> FsResult<usize> {
        self.writev(handle, offset, &[data])
    }

    fn readv(&self, handle: &Handle, offset: u64, lens: &[usize]) -> FsResult<Vec<Bytes>> {
        self.check_handle_access(handle, false)?;
        self.handle_fast_ops.fetch_add(1, Ordering::Relaxed);

        let (dirty, blob_id, logical_size) = {
            let bg = self.branches.read();
            let ns = bg.get(&handle.branch_id).ok_or(FsError::NotFound)?;
            if ns.epoch != handle.epoch {
                return Err(FsError::StaleEpoch);
            }
            let f = ns.files.get(&handle.inode_id).ok_or(FsError::NotFound)?;
            (f.dirty_buf.clone(), f.blob_id, f.logical_size)
        };

        let total_req: usize = lens.iter().sum();
        let src_bytes: Bytes = if let Some(d) = dirty {
            Bytes::from(d)
        } else if let Some(bid) = blob_id {
            if let Some(cached) = self.l1_cache.read().get(&bid).cloned() {
                cached
            } else {
                // Direct Pack range read for uncached vectored slice
                let range_bytes = self.pack.read_blob_range(bid, offset, total_req)?;
                let mut cur = 0usize;
                let mut out = Vec::with_capacity(lens.len());
                for &l in lens {
                    if cur >= range_bytes.len() || l == 0 {
                        out.push(Bytes::new());
                    } else {
                        let end = (cur + l).min(range_bytes.len());
                        let slice = Bytes::copy_from_slice(&range_bytes[cur..end]);
                        self.buffer_copy_bytes
                            .fetch_add(slice.len() as u64, Ordering::Relaxed);
                        out.push(slice);
                        cur = end;
                    }
                }
                return Ok(out);
            }
        } else {
            Bytes::new()
        };

        let mut cur = offset as usize;
        let max_end = (logical_size as usize).min(src_bytes.len());
        let mut out = Vec::with_capacity(lens.len());
        for &l in lens {
            if cur >= max_end || l == 0 {
                out.push(Bytes::new());
            } else {
                let end = (cur + l).min(max_end);
                let slice = Bytes::copy_from_slice(&src_bytes[cur..end]);
                self.buffer_copy_bytes
                    .fetch_add(slice.len() as u64, Ordering::Relaxed);
                out.push(slice);
                cur = end;
            }
        }
        Ok(out)
    }

    fn writev(&self, handle: &Handle, offset: u64, slices: &[&[u8]]) -> FsResult<usize> {
        let ws = self.check_handle_access(handle, true)?;
        self.handle_fast_ops.fetch_add(1, Ordering::Relaxed);

        let total_len: usize = slices.iter().map(|s| s.len()).sum();
        let mut bg = self.branches.write();
        let ns = bg.get_mut(&handle.branch_id).ok_or(FsError::NotFound)?;
        if ns.epoch != handle.epoch {
            return Err(FsError::StaleEpoch);
        }
        let f = ns.files.get_mut(&handle.inode_id).ok_or(FsError::NotFound)?;

        let old_len = f.logical_size;
        let new_end = offset + total_len as u64;
        let new_logical = old_len.max(new_end);

        // Enforce DualTrackQuota before mutating dirty buffer (INV-021)
        {
            let mut qg = self.quotas.lock();
            if let Some(q) = qg.get_mut(&ws) {
                let next_logical = q.logical_used.saturating_sub(old_len).saturating_add(new_logical);
                let next_excl = q.exclusive_used.saturating_add(total_len as u64);
                if next_logical > q.logical_limit || next_excl > q.exclusive_limit {
                    return Err(FsError::NoSpace);
                }
                q.logical_used = next_logical;
                q.exclusive_used = next_excl;
            }
        }

        // Load existing blob into dirty buffer if modifying flushed data
        if f.dirty_buf.is_none() {
            let base = if let Some(bid) = f.blob_id {
                self.pack.get_blob(bid)?
            } else {
                Vec::new()
            };
            f.dirty_buf = Some(base);
        }
        let buf = f.dirty_buf.as_mut().unwrap();
        if buf.len() < new_end as usize {
            buf.resize(new_end as usize, 0);
        }
        let mut cur = offset as usize;
        for s in slices {
            buf[cur..cur + s.len()].copy_from_slice(s);
            cur += s.len();
        }
        self.buffer_copy_bytes
            .fetch_add(total_len as u64, Ordering::Relaxed);
        f.logical_size = new_logical;
        Ok(total_len)
    }
}
