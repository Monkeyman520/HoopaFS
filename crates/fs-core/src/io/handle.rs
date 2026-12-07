use bytes::{Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::cache::DirtyBufferManager;
use crate::error::{FsError, FsResult};
use crate::isolation::{
    CapabilityRegistry, CapabilitySet, DualTrackQuota, HandleThrottleLease, IoThrottle,
    RequiredCap, ThrottleBuckets,
};
use crate::provider::advisory_lock::AdvisoryLockManager;
use crate::layout::{FileLayoutEngine, OverlayCopyUpMode};
use crate::provider::lower::FrozenLower;
use crate::traits::{CommitOutcome, MetaOp, MutationPlan, ReadCheck, SharedMetadataStore};
use crate::transaction::TxgCoordinator;
use crate::types::{
    BranchEpoch, BranchId, ContentRevision, DurabilityMode, FileStat, Generation, HandleId,
    InodeId, InodeMeta, LowerExtentRef, NodeKind, OVERLAY_LOWER_INO_BASE, OpenFlags,
    ROOT_INODE_ID, SessionId, WorkspaceId,
};

#[derive(Debug, Clone)]
pub struct OpenHandle {
    pub id: HandleId,
    pub workspace_id: WorkspaceId,
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub branch_epoch: BranchEpoch,
    pub inode_id: InodeId,
    pub generation: Generation,
    pub flags: OpenFlags,
    pub caps: CapabilitySet,
    pub throttle_bucket: Option<Arc<ThrottleBuckets>>,
    pub throttle_epoch: u64,
}

/// Stack-allocated copyable handle metadata for lock-free/zero-`Arc`-clone IO fast paths.
#[derive(Debug, Clone, Copy)]
struct HandleView {
    workspace_id: WorkspaceId,
    branch_id: BranchId,
    branch_epoch: BranchEpoch,
    inode_id: InodeId,
    flags: OpenFlags,
}

impl From<&OpenHandle> for HandleView {
    #[inline]
    fn from(h: &OpenHandle) -> Self {
        Self {
            workspace_id: h.workspace_id,
            branch_id: h.branch_id,
            branch_epoch: h.branch_epoch,
            inode_id: h.inode_id,
            flags: h.flags,
        }
    }
}

struct HandleSlot {
    handle: OpenHandle,
    lease: HandleThrottleLease,
}

#[derive(Default)]
struct HandleRegistryInner {
    handles: HashMap<HandleId, HandleSlot>,
    inode_refcounts: HashMap<(BranchId, InodeId), usize>,
    open_unlinked: HashSet<(BranchId, InodeId)>,
}

/// Manages open file handles, same-epoch open-unlinked inodes (`INV-008`),
/// and epoch-mismatch revocation (`INV-029`).
#[derive(Default)]
pub struct HandleRegistry {
    inner: Mutex<HandleRegistryInner>,
    next_id: AtomicU64,
    locks: Arc<AdvisoryLockManager>,
    throttle: RwLock<Option<Arc<IoThrottle>>>,
}

impl HandleRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn locks(&self) -> &Arc<AdvisoryLockManager> {
        &self.locks
    }

    pub fn attach_throttle(&self, throttle: Arc<IoThrottle>) {
        *self.throttle.write() = Some(throttle);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open(
        &self,
        workspace_id: WorkspaceId,
        session_id: SessionId,
        branch_id: BranchId,
        branch_epoch: BranchEpoch,
        inode_id: InodeId,
        generation: Generation,
        flags: OpenFlags,
        caps: CapabilitySet,
    ) -> OpenHandle {
        let id = HandleId(self.next_id.fetch_add(1, Ordering::Relaxed) + 1);
        let throttle_cache = self
            .throttle
            .read()
            .as_ref()
            .map(|t| t.resolve_handle_cache(workspace_id))
            .unwrap_or((None, 0));
        let h = OpenHandle {
            id,
            workspace_id,
            session_id,
            branch_id,
            branch_epoch,
            inode_id,
            generation,
            flags,
            caps,
            throttle_bucket: throttle_cache.0,
            throttle_epoch: throttle_cache.1,
        };
        let mut g = self.inner.lock();
        g.handles.insert(
            id,
            HandleSlot {
                handle: h.clone(),
                lease: HandleThrottleLease::default(),
            },
        );
        *g.inode_refcounts.entry((branch_id, inode_id)).or_insert(0) += 1;
        h
    }

    pub fn get(&self, id: HandleId) -> FsResult<OpenHandle> {
        self.inner
            .lock()
            .handles
            .get(&id)
            .map(|s| s.handle.clone())
            .ok_or(FsError::NotFound)
    }

    /// Retrieves an open handle while verifying strict `(WorkspaceId, SessionId)` ownership (`INV-011`, `INV-021`).
    pub fn get_for_session(
        &self,
        id: HandleId,
        ws_id: WorkspaceId,
        sess_id: SessionId,
    ) -> FsResult<OpenHandle> {
        let h = self.get(id)?;
        if h.workspace_id != ws_id || h.session_id != sess_id {
            return Err(FsError::PermissionDenied(format!(
                "handle {:?} belongs to ({:?}, {:?}), not ({:?}, {:?})",
                id, h.workspace_id, h.session_id, ws_id, sess_id
            )));
        }
        Ok(h)
    }

    #[inline]
    fn resolve_validated_handle<'a>(
        handles: &'a mut HashMap<HandleId, HandleSlot>,
        id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        caps: &CapabilityRegistry,
        req: RequiredCap,
    ) -> FsResult<&'a mut HandleSlot> {
        let slot = handles.get_mut(&id).ok_or(FsError::NotFound)?;
        let h = &slot.handle;
        if let Some((ws_id, sess_id)) = scope {
            if h.workspace_id != ws_id || h.session_id != sess_id {
                return Err(FsError::PermissionDenied(format!(
                    "handle {:?} belongs to ({:?}, {:?}), not ({:?}, {:?})",
                    id, h.workspace_id, h.session_id, ws_id, sess_id
                )));
            }
        }
        caps.check(h.workspace_id, h.session_id, &h.caps, req)?;
        if req == RequiredCap::Read && !h.flags.read {
            return Err(FsError::PermissionDenied("handle not opened for read".into()));
        }
        if req == RequiredCap::Write && !h.flags.write {
            return Err(FsError::PermissionDenied("handle not opened for write".into()));
        }
        Ok(slot)
    }

    /// Copies `HandleView` without cloning `Arc<ThrottleBuckets>` and checks bounded
    /// per-handle throttle lease (0 atomics per hit under high-throughput quotas).
    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn get_view_and_check_throttle(
        &self,
        id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        caps: &CapabilityRegistry,
        req: RequiredCap,
        throttle: &IoThrottle,
        is_write: bool,
        bytes: usize,
    ) -> FsResult<(HandleView, Result<bool, FsError>)> {
        let mut g = self.inner.lock();
        let slot = Self::resolve_validated_handle(&mut g.handles, id, scope, caps, req)?;
        let view = HandleView::from(&slot.handle);
        let fast_res = match throttle.check_handle_sync_leased(
            view.workspace_id,
            slot.handle.throttle_bucket.as_deref(),
            slot.handle.throttle_epoch,
            &mut slot.lease,
            is_write,
            bytes,
        ) {
            Some(Ok(())) => Ok(true),
            Some(Err(e)) => Err(e),
            None => Ok(false),
        };
        Ok((view, fast_res))
    }

    #[inline]
    fn get_view(
        &self,
        id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        caps: &CapabilityRegistry,
        req: RequiredCap,
    ) -> FsResult<HandleView> {
        let mut g = self.inner.lock();
        let slot = Self::resolve_validated_handle(&mut g.handles, id, scope, caps, req)?;
        Ok(HandleView::from(&slot.handle))
    }

    pub fn has_open_handles(&self, branch_id: BranchId, inode_id: InodeId) -> bool {
        self.inner
            .lock()
            .inode_refcounts
            .get(&(branch_id, inode_id))
            .copied()
            .unwrap_or(0)
            > 0
    }

    pub fn mark_open_unlinked(&self, branch_id: BranchId, inode_id: InodeId) {
        self.inner.lock().open_unlinked.insert((branch_id, inode_id));
    }

    pub fn close(&self, id: HandleId) -> FsResult<(OpenHandle, bool)> {
        self.close_internal(id, None)
    }

    pub fn close_for_session(
        &self,
        id: HandleId,
        ws_id: WorkspaceId,
        sess_id: SessionId,
    ) -> FsResult<(OpenHandle, bool)> {
        self.close_internal(id, Some((ws_id, sess_id)))
    }

    fn close_internal(
        &self,
        id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
    ) -> FsResult<(OpenHandle, bool)> {
        let mut g = self.inner.lock();
        if let Some((ws_id, sess_id)) = scope {
            let existing = &g.handles.get(&id).ok_or(FsError::NotFound)?.handle;
            if existing.workspace_id != ws_id || existing.session_id != sess_id {
                return Err(FsError::PermissionDenied(format!(
                    "handle {:?} does not belong to ({:?}, {:?})",
                    id, ws_id, sess_id
                )));
            }
        }
        let mut slot = g.handles.remove(&id).ok_or(FsError::NotFound)?;
        let h = slot.handle;
        let key = (h.branch_id, h.inode_id);
        let mut should_cleanup_unlinked = false;
        if let Some(cnt) = g.inode_refcounts.get_mut(&key) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                g.inode_refcounts.remove(&key);
                if g.open_unlinked.remove(&key) {
                    should_cleanup_unlinked = true;
                }
            }
        }
        drop(g);
        self.locks.release_handle(h.branch_id, h.inode_id, h.id);
        if let Some(t) = self.throttle.read().as_ref() {
            t.refund_handle_lease(
                h.throttle_bucket.as_deref(),
                h.throttle_epoch,
                &mut slot.lease,
            );
        }
        Ok((h, should_cleanup_unlinked))
    }

    pub fn on_branch_rollback(&self, branch_id: BranchId) {
        let mut g = self.inner.lock();
        g.open_unlinked.retain(|(b, _)| *b != branch_id);
        drop(g);
        self.locks.release_branch(branch_id);
    }

    pub fn active_pinned_inodes(&self) -> Vec<InodeId> {
        self.inner
            .lock()
            .handles
            .values()
            .map(|s| s.handle.inode_id)
            .collect()
    }
}

/// Handle-based Native Fast Data Path (`IO-001`, `IO-002`, `ADR-0005`, `ADR-0010`):
/// zero per-op path resolution, vectored `bytes::Bytes` I/O, enforcing `BranchEpoch` (`ESTALE`),
/// capability revocation (`INV-021`), `DualTrackQuota`, and shared `DirtyBuffer` coherence (`INV-013`).
pub struct HandleFastPath {
    meta: SharedMetadataStore,
    txg: Arc<TxgCoordinator>,
    layout: Arc<FileLayoutEngine>,
    dirty: Arc<DirtyBufferManager>,
    caps: Arc<CapabilityRegistry>,
    quota: Arc<DualTrackQuota>,
    handles: Arc<HandleRegistry>,
    branch_lowers: RwLock<HashMap<BranchId, (Arc<dyn FrozenLower>, OverlayCopyUpMode)>>,
    throttle: Arc<IoThrottle>,
}

impl HandleFastPath {
    pub fn new(
        meta: SharedMetadataStore,
        txg: Arc<TxgCoordinator>,
        layout: Arc<FileLayoutEngine>,
        dirty: Arc<DirtyBufferManager>,
        caps: Arc<CapabilityRegistry>,
        quota: Arc<DualTrackQuota>,
        handles: Arc<HandleRegistry>,
    ) -> Self {
        Self {
            meta,
            txg,
            layout,
            dirty,
            caps,
            quota,
            handles,
            branch_lowers: RwLock::new(HashMap::new()),
            throttle: Arc::new(IoThrottle::new()),
        }
    }

    pub fn with_throttle(mut self, throttle: Arc<IoThrottle>) -> Self {
        self.handles.attach_throttle(throttle.clone());
        self.throttle = throttle;
        self
    }

    pub fn throttle(&self) -> &Arc<IoThrottle> {
        &self.throttle
    }

    pub fn register_branch_lower(
        &self,
        branch_id: BranchId,
        lower: Arc<dyn FrozenLower>,
        copy_up_mode: OverlayCopyUpMode,
    ) {
        self.branch_lowers
            .write()
            .insert(branch_id, (lower, copy_up_mode));
    }

    pub fn unregister_branch_lower(&self, branch_id: BranchId) {
        self.branch_lowers.write().remove(&branch_id);
    }

    fn get_branch_lower(
        &self,
        branch_id: BranchId,
    ) -> Option<(Arc<dyn FrozenLower>, OverlayCopyUpMode)> {
        self.branch_lowers.read().get(&branch_id).cloned()
    }

    fn resolve_meta_with_lower(
        &self,
        branch_id: BranchId,
        inode_id: InodeId,
    ) -> FsResult<(InodeMeta, Option<(Arc<dyn FrozenLower>, OverlayCopyUpMode)>)> {
        let lower_entry = self.get_branch_lower(branch_id);
        if let Some(m) = self.meta.get_inode(branch_id, inode_id)? {
            if m.overlay_whiteout {
                return Err(FsError::NotFound);
            }
            return Ok((m, lower_entry));
        }
        if let Some((ref lower, _)) = lower_entry {
            let lower_ino = if inode_id == ROOT_INODE_ID {
                Some(lower.root_inode())
            } else if (inode_id.0 & OVERLAY_LOWER_INO_BASE) != 0 {
                Some(InodeId(inode_id.0 & !OVERLAY_LOWER_INO_BASE))
            } else {
                None
            };
            if let Some(l_ino) = lower_ino {
                let lmeta = lower.stat(l_ino)?;
                let mut m = InodeMeta {
                    id: inode_id,
                    gen: Generation(1),
                    kind: lmeta.kind,
                    mode: lmeta.mode,
                    uid: lmeta.uid,
                    gid: lmeta.gid,
                    size: lmeta.size,
                    nlink: 1,
                    xattrs: std::collections::BTreeMap::new(),
                    content_rev: ContentRevision(1),
                    attr_rev: 1,
                    atime_ns: lmeta.atime_ns,
                    mtime_ns: lmeta.mtime_ns,
                    ctime_ns: lmeta.ctime_ns,
                    inline_data: None,
                    extents: Vec::new(),
                    symlink_target: lmeta.symlink_target,
                    lower_extents: Vec::new(),
                    overlay_whiteout: false,
                    overlay_opaque: false,
                    overlay_lower_ino: Some(l_ino),
                };
                if lmeta.kind == NodeKind::File && lmeta.size > 0 {
                    m.lower_extents.push(LowerExtentRef {
                        logical_offset: 0,
                        lower_inode: l_ino,
                        lower_offset: 0,
                        len: lmeta.size,
                    });
                }
                return Ok((m, lower_entry));
            }
        }
        Err(FsError::NotFound)
    }

    fn validate_handle(&self, handle_id: HandleId, req: RequiredCap) -> FsResult<HandleView> {
        self.validate_handle_inner(handle_id, None, req)
    }

    fn validate_handle_inner(
        &self,
        handle_id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        req: RequiredCap,
    ) -> FsResult<HandleView> {
        let h = self.handles.get_view(handle_id, scope, &self.caps, req)?;
        let branch = self.meta.get_branch(h.branch_id)?.ok_or(FsError::NotFound)?;
        if branch.epoch != h.branch_epoch {
            return Err(FsError::StaleEpoch);
        }
        Ok(h)
    }

    #[inline]
    fn validate_handle_and_throttle(
        &self,
        handle_id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        req: RequiredCap,
        is_write: bool,
        bytes: usize,
    ) -> FsResult<HandleView> {
        let (h, throttle_res) = self.handles.get_view_and_check_throttle(
            handle_id,
            scope,
            &self.caps,
            req,
            &self.throttle,
            is_write,
            bytes,
        )?;
        let branch = self.meta.get_branch(h.branch_id)?.ok_or(FsError::NotFound)?;
        if branch.epoch != h.branch_epoch {
            return Err(FsError::StaleEpoch);
        }
        let checked = throttle_res?;
        if !checked {
            self.throttle.check_sync(h.workspace_id, is_write, bytes)?;
        }
        Ok(h)
    }

    fn stat_inner(&self, handle_id: HandleId, scope: Option<(WorkspaceId, SessionId)>) -> FsResult<FileStat> {
        let h = self.validate_handle_inner(handle_id, scope, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(h.workspace_id)?;
        let (meta, _) = self.resolve_meta_with_lower(h.branch_id, h.inode_id)?;
        let mut st = FileStat::from(&meta);
        if let Some(d) = self.dirty.get_state(h.branch_id, h.inode_id) {
            st.size = d.effective_size(meta.size);
        }
        Ok(st)
    }

    pub fn stat(&self, handle_id: HandleId) -> FsResult<FileStat> {
        self.stat_inner(handle_id, None)
    }

    pub fn stat_scoped(
        &self,
        ws_id: WorkspaceId,
        sess_id: SessionId,
        handle_id: HandleId,
    ) -> FsResult<FileStat> {
        self.stat_inner(handle_id, Some((ws_id, sess_id)))
    }

    pub fn batch_stat(&self, handle_ids: &[HandleId]) -> Vec<FsResult<FileStat>> {
        handle_ids.iter().map(|&id| self.stat(id)).collect()
    }

    fn read_at_inner(
        &self,
        handle_id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        let h = self.validate_handle_and_throttle(
            handle_id,
            scope,
            RequiredCap::Read,
            false,
            len,
        )?;
        let _permit = self.quota.acquire_workspace_op_permit(h.workspace_id)?;
        let (meta, lower_entry) = self.resolve_meta_with_lower(h.branch_id, h.inode_id)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        let d = self.dirty.get_state(h.branch_id, h.inode_id);
        let lower_ref = lower_entry.as_ref().map(|(l, _)| l.as_ref());
        self.layout
            .read_with_dirty_and_lower(&meta, lower_ref, d.as_ref(), offset, len)
    }

    pub fn read_at(&self, handle_id: HandleId, offset: u64, len: usize) -> FsResult<Bytes> {
        self.read_at_inner(handle_id, None, offset, len)
    }

    pub fn read_at_scoped(
        &self,
        ws_id: WorkspaceId,
        sess_id: SessionId,
        handle_id: HandleId,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        self.read_at_inner(handle_id, Some((ws_id, sess_id)), offset, len)
    }

    pub fn read_into(
        &self,
        handle_id: HandleId,
        offset: u64,
        dst: &mut [u8],
    ) -> FsResult<usize> {
        let bytes = self.read_at(handle_id, offset, dst.len())?;
        let n = bytes.len().min(dst.len());
        dst[..n].copy_from_slice(&bytes[..n]);
        Ok(n)
    }

    pub fn read_into_scoped(
        &self,
        ws_id: WorkspaceId,
        sess_id: SessionId,
        handle_id: HandleId,
        offset: u64,
        dst: &mut [u8],
    ) -> FsResult<usize> {
        let bytes = self.read_at_scoped(ws_id, sess_id, handle_id, offset, dst.len())?;
        let n = bytes.len().min(dst.len());
        dst[..n].copy_from_slice(&bytes[..n]);
        Ok(n)
    }

    fn readv_inner(
        &self,
        handle_id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        ranges: &[(u64, usize)],
    ) -> FsResult<Vec<Bytes>> {
        let total_bytes: usize = ranges.iter().map(|&(_, l)| l).sum();
        let h = self.validate_handle_and_throttle(
            handle_id,
            scope,
            RequiredCap::Read,
            false,
            total_bytes,
        )?;
        let _permit = self.quota.acquire_workspace_op_permit(h.workspace_id)?;
        let (meta, lower_entry) = self.resolve_meta_with_lower(h.branch_id, h.inode_id)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        let d = self.dirty.get_state(h.branch_id, h.inode_id);
        let lower_ref = lower_entry.as_ref().map(|(l, _)| l.as_ref());
        let mut out = Vec::with_capacity(ranges.len());
        for &(off, len) in ranges {
            out.push(
                self.layout
                    .read_with_dirty_and_lower(&meta, lower_ref, d.as_ref(), off, len)?,
            );
        }
        Ok(out)
    }

    pub fn readv(
        &self,
        handle_id: HandleId,
        ranges: &[(u64, usize)],
    ) -> FsResult<Vec<Bytes>> {
        self.readv_inner(handle_id, None, ranges)
    }

    pub fn readv_scoped(
        &self,
        ws_id: WorkspaceId,
        sess_id: SessionId,
        handle_id: HandleId,
        ranges: &[(u64, usize)],
    ) -> FsResult<Vec<Bytes>> {
        self.readv_inner(handle_id, Some((ws_id, sess_id)), ranges)
    }

    fn write_at_inner(
        &self,
        handle_id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        offset: u64,
        data: &[u8],
    ) -> FsResult<usize> {
        let h = self.validate_handle_and_throttle(
            handle_id,
            scope,
            RequiredCap::Write,
            true,
            data.len(),
        )?;
        let _permit = self.quota.acquire_workspace_op_permit(h.workspace_id)?;
        let meta = self
            .meta
            .get_inode(h.branch_id, h.inode_id)?
            .ok_or(FsError::NotFound)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }

        let prev_size = self
            .dirty
            .get_state(h.branch_id, h.inode_id)
            .map(|d| d.effective_size(meta.size))
            .unwrap_or(meta.size);

        let write_off = if h.flags.append { prev_size } else { offset };
        let new_end = prev_size.max(write_off + data.len() as u64);
        let logical_delta = new_end.saturating_sub(prev_size) as i64;
        if logical_delta > 0 {
            self.quota
                .check_and_adjust_logical(h.workspace_id, logical_delta, 0)?;
        }

        if let Err(e) = self.dirty.write_dirty(
            h.branch_id,
            h.branch_epoch,
            h.workspace_id,
            h.inode_id,
            meta.size,
            write_off,
            data,
        ) {
            if logical_delta > 0 {
                let _ = self
                    .quota
                    .check_and_adjust_logical(h.workspace_id, -logical_delta, 0);
            }
            return Err(e);
        }
        Ok(data.len())
    }

    pub fn write_at(&self, handle_id: HandleId, offset: u64, data: &[u8]) -> FsResult<usize> {
        self.write_at_inner(handle_id, None, offset, data)
    }

    pub fn write_at_scoped(
        &self,
        ws_id: WorkspaceId,
        sess_id: SessionId,
        handle_id: HandleId,
        offset: u64,
        data: &[u8],
    ) -> FsResult<usize> {
        self.write_at_inner(handle_id, Some((ws_id, sess_id)), offset, data)
    }

    pub fn writev(
        &self,
        handle_id: HandleId,
        offset: u64,
        iovecs: &[Bytes],
    ) -> FsResult<usize> {
        let total_len: usize = iovecs.iter().map(|b| b.len()).sum();
        let mut combined = BytesMut::with_capacity(total_len);
        for slice in iovecs {
            combined.extend_from_slice(slice);
        }
        self.write_at(handle_id, offset, &combined)
    }

    pub fn writev_scoped(
        &self,
        ws_id: WorkspaceId,
        sess_id: SessionId,
        handle_id: HandleId,
        offset: u64,
        iovecs: &[Bytes],
    ) -> FsResult<usize> {
        let total_len: usize = iovecs.iter().map(|b| b.len()).sum();
        let mut combined = BytesMut::with_capacity(total_len);
        for slice in iovecs {
            combined.extend_from_slice(slice);
        }
        self.write_at_scoped(ws_id, sess_id, handle_id, offset, &combined)
    }

    pub fn flush(&self, handle_id: HandleId, now_ns: u64) -> FsResult<()> {
        let h = self.validate_handle(handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(h.workspace_id)?;
        self.flush_inode(h.branch_id, h.branch_epoch, h.workspace_id, h.inode_id, false, now_ns)
    }

    pub fn flush_scoped(
        &self,
        ws_id: WorkspaceId,
        sess_id: SessionId,
        handle_id: HandleId,
        now_ns: u64,
    ) -> FsResult<()> {
        let h = self.validate_handle_inner(handle_id, Some((ws_id, sess_id)), RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(h.workspace_id)?;
        self.flush_inode(h.branch_id, h.branch_epoch, h.workspace_id, h.inode_id, false, now_ns)
    }

    pub fn fsync(&self, handle_id: HandleId, now_ns: u64) -> FsResult<()> {
        let h = self.validate_handle(handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(h.workspace_id)?;
        self.flush_inode(h.branch_id, h.branch_epoch, h.workspace_id, h.inode_id, true, now_ns)?;
        self.txg.fsync_barrier(h.branch_id)?;
        Ok(())
    }

    pub fn fsync_scoped(
        &self,
        ws_id: WorkspaceId,
        sess_id: SessionId,
        handle_id: HandleId,
        now_ns: u64,
    ) -> FsResult<()> {
        let h = self.validate_handle_inner(handle_id, Some((ws_id, sess_id)), RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(h.workspace_id)?;
        self.flush_inode(h.branch_id, h.branch_epoch, h.workspace_id, h.inode_id, true, now_ns)?;
        self.txg.fsync_barrier(h.branch_id)?;
        Ok(())
    }

    pub fn flush_inode(
        &self,
        branch_id: BranchId,
        expected_epoch: BranchEpoch,
        workspace_id: WorkspaceId,
        inode_id: InodeId,
        durable: bool,
        now_ns: u64,
    ) -> FsResult<()> {
        let Some(dirty_state) = self.dirty.get_state(branch_id, inode_id) else {
            return Ok(());
        };
        if dirty_state.epoch != expected_epoch {
            return Err(FsError::StaleEpoch);
        }
        let current = self
            .meta
            .get_inode(branch_id, inode_id)?
            .ok_or(FsError::NotFound)?;
        let active_rev = self.meta.active_revision(branch_id)?;
        let lower_entry = self.get_branch_lower(branch_id);
        let (next_meta, staged, retired) = match lower_entry {
            Some((ref lower, mode)) => self.layout.prepare_flush_overlay(
                &self.txg,
                &self.quota,
                workspace_id,
                &current,
                Some(lower.as_ref()),
                mode,
                &dirty_state,
                active_rev,
                now_ns,
            )?,
            None => self.layout.prepare_flush(
                &self.txg,
                &self.quota,
                workspace_id,
                &current,
                &dirty_state,
                active_rev,
                now_ns,
            )?,
        };
        let staged_bytes: u64 = staged.iter().map(|s| s.size).sum();

        let checks = vec![
            ReadCheck::BranchEpochMatches(branch_id, expected_epoch),
            ReadCheck::InodeExists(inode_id, Some(current.gen)),
        ];
        let mut ops = vec![crate::traits::MetaOp::PutInode(next_meta)];
        for old_blob in retired {
            ops.push(MetaOp::MarkBlobRetired(old_blob));
        }
        let digest = MutationPlan::compute_digest(branch_id, expected_epoch, &checks, &ops);
        let mode = if durable {
            DurabilityMode::Durable
        } else {
            self.txg.default_durability()
        };
        let plan = MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id,
            expected_epoch,
            durability: mode,
            checks,
            ops,
        };
        match self.txg.commit_txg(plan, staged)? {
            CommitOutcome::Committed { .. } => {
                let _ = self.dirty.take_inode(branch_id, inode_id);
                Ok(())
            }
            CommitOutcome::Conflict { reason } => {
                self.quota
                    .release_exclusive_physical(workspace_id, staged_bytes);
                Err(FsError::Conflict(reason))
            }
            CommitOutcome::Aborted { reason } => {
                self.quota
                    .release_exclusive_physical(workspace_id, staged_bytes);
                Err(FsError::Conflict(reason))
            }
            CommitOutcome::Unknown { op_id } => Err(FsError::UnknownOutcome(op_id)),
        }
    }

    pub fn flush_branch(&self, branch_id: BranchId, durable: bool, now_ns: u64) -> FsResult<()> {
        let branch = self.meta.get_branch(branch_id)?.ok_or(FsError::NotFound)?;
        let inodes = self.dirty.dirty_inodes_for_branch(branch_id);
        for ino in inodes {
            if let Some(d) = self.dirty.get_state(branch_id, ino) {
                if d.epoch == branch.epoch {
                    self.flush_inode(branch_id, branch.epoch, d.workspace_id, ino, durable, now_ns)?;
                }
            }
        }
        Ok(())
    }

    pub fn cleanup_open_unlinked(&self, h: &OpenHandle) -> FsResult<()> {
        let branch = self.meta.get_branch(h.branch_id)?.ok_or(FsError::NotFound)?;
        if branch.epoch != h.branch_epoch {
            return Ok(());
        }
        let dirty_state = self.dirty.take_inode(h.branch_id, h.inode_id);
        let Some(meta) = self.meta.get_inode(h.branch_id, h.inode_id)? else {
            return Ok(());
        };
        if meta.nlink > 0 {
            return Ok(());
        }
        let eff = dirty_state
            .map(|d| d.effective_size(meta.size))
            .unwrap_or(meta.size);
        let mut ops = vec![MetaOp::DeleteInode(h.inode_id)];
        for ext in &meta.extents {
            ops.push(MetaOp::MarkBlobRetired(ext.blob_id));
        }
        let checks = vec![
            ReadCheck::BranchEpochMatches(h.branch_id, branch.epoch),
            ReadCheck::InodeExists(h.inode_id, Some(meta.gen)),
        ];
        let digest = MutationPlan::compute_digest(h.branch_id, branch.epoch, &checks, &ops);
        let outcome = self.txg.commit_txg(
            MutationPlan {
                op_id: self.txg.next_op_id(),
                payload_digest: digest,
                branch_id: h.branch_id,
                expected_epoch: branch.epoch,
                durability: self.txg.default_durability(),
                checks,
                ops,
            },
            vec![],
        )?;
        if matches!(outcome, CommitOutcome::Committed { .. }) {
            let _ = self
                .quota
                .check_and_adjust_logical(h.workspace_id, -(eff as i64), -1);
        }
        Ok(())
    }
}
