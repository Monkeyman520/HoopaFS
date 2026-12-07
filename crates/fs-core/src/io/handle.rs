use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::cache::DirtyBufferManager;
use crate::error::{FsError, FsResult};
use crate::isolation::{CapabilityRegistry, CapabilitySet, DualTrackQuota, RequiredCap};
use crate::layout::FileLayoutEngine;
use crate::traits::{CommitOutcome, MetaOp, MutationPlan, ReadCheck, SharedMetadataStore};
use crate::transaction::TxgCoordinator;
use crate::types::{
    BranchEpoch, BranchId, DurabilityMode, FileStat, Generation, HandleId, InodeId, NodeKind,
    OpenFlags, SessionId, WorkspaceId,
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
}

#[derive(Default)]
struct HandleRegistryInner {
    handles: HashMap<HandleId, OpenHandle>,
    inode_refcounts: HashMap<(BranchId, InodeId), usize>,
    open_unlinked: HashSet<(BranchId, InodeId)>,
}

/// Manages open file handles, same-epoch open-unlinked inodes (`INV-008`),
/// and epoch-mismatch revocation (`INV-029`).
#[derive(Default)]
pub struct HandleRegistry {
    inner: Mutex<HandleRegistryInner>,
    next_id: AtomicU64,
}

impl HandleRegistry {
    pub fn new() -> Self {
        Self::default()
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
        };
        let mut g = self.inner.lock();
        g.handles.insert(id, h.clone());
        *g.inode_refcounts.entry((branch_id, inode_id)).or_insert(0) += 1;
        h
    }

    pub fn get(&self, id: HandleId) -> FsResult<OpenHandle> {
        self.inner
            .lock()
            .handles
            .get(&id)
            .cloned()
            .ok_or(FsError::NotFound)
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
        let mut g = self.inner.lock();
        let h = g.handles.remove(&id).ok_or(FsError::NotFound)?;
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
        Ok((h, should_cleanup_unlinked))
    }

    pub fn on_branch_rollback(&self, branch_id: BranchId) {
        let mut g = self.inner.lock();
        g.open_unlinked.retain(|(b, _)| *b != branch_id);
    }

    pub fn active_pinned_inodes(&self) -> Vec<InodeId> {
        self.inner
            .lock()
            .handles
            .values()
            .map(|h| h.inode_id)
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
        }
    }

    fn validate_handle(&self, handle_id: HandleId, req: RequiredCap) -> FsResult<OpenHandle> {
        let h = self.handles.get(handle_id)?;
        let branch = self.meta.get_branch(h.branch_id)?.ok_or(FsError::NotFound)?;
        if branch.epoch != h.branch_epoch {
            return Err(FsError::StaleEpoch);
        }
        self.caps.check(h.workspace_id, h.session_id, &h.caps, req)?;
        if req == RequiredCap::Read && !h.flags.read {
            return Err(FsError::PermissionDenied("handle not opened for read".into()));
        }
        if req == RequiredCap::Write && !h.flags.write {
            return Err(FsError::PermissionDenied("handle not opened for write".into()));
        }
        Ok(h)
    }

    pub fn stat(&self, handle_id: HandleId) -> FsResult<FileStat> {
        let h = self.validate_handle(handle_id, RequiredCap::Read)?;
        let meta = self
            .meta
            .get_inode(h.branch_id, h.inode_id)?
            .ok_or(FsError::NotFound)?;
        let mut st = FileStat::from(&meta);
        if let Some(d) = self.dirty.get_state(h.branch_id, h.inode_id) {
            st.size = d.effective_size(meta.size);
        }
        Ok(st)
    }

    pub fn batch_stat(&self, handle_ids: &[HandleId]) -> Vec<FsResult<FileStat>> {
        handle_ids.iter().map(|&id| self.stat(id)).collect()
    }

    pub fn read_at(&self, handle_id: HandleId, offset: u64, len: usize) -> FsResult<Bytes> {
        let _permit = self.quota.acquire_op_permit()?;
        let h = self.validate_handle(handle_id, RequiredCap::Read)?;
        let meta = self
            .meta
            .get_inode(h.branch_id, h.inode_id)?
            .ok_or(FsError::NotFound)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        let d = self.dirty.get_state(h.branch_id, h.inode_id);
        self.layout.read_with_dirty(&meta, d.as_ref(), offset, len)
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

    pub fn readv(
        &self,
        handle_id: HandleId,
        ranges: &[(u64, usize)],
    ) -> FsResult<Vec<Bytes>> {
        let _permit = self.quota.acquire_op_permit()?;
        let h = self.validate_handle(handle_id, RequiredCap::Read)?;
        let meta = self
            .meta
            .get_inode(h.branch_id, h.inode_id)?
            .ok_or(FsError::NotFound)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        let d = self.dirty.get_state(h.branch_id, h.inode_id);
        let mut out = Vec::with_capacity(ranges.len());
        for &(off, len) in ranges {
            out.push(self.layout.read_with_dirty(&meta, d.as_ref(), off, len)?);
        }
        Ok(out)
    }

    pub fn write_at(&self, handle_id: HandleId, offset: u64, data: &[u8]) -> FsResult<usize> {
        let _permit = self.quota.acquire_op_permit()?;
        let h = self.validate_handle(handle_id, RequiredCap::Write)?;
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

    pub fn flush(&self, handle_id: HandleId, now_ns: u64) -> FsResult<()> {
        let h = self.validate_handle(handle_id, RequiredCap::Read)?;
        self.flush_inode(h.branch_id, h.branch_epoch, h.workspace_id, h.inode_id, false, now_ns)
    }

    pub fn fsync(&self, handle_id: HandleId, now_ns: u64) -> FsResult<()> {
        let h = self.validate_handle(handle_id, RequiredCap::Read)?;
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
        let (next_meta, staged, retired) = self.layout.prepare_flush(
            &self.txg,
            &self.quota,
            workspace_id,
            &current,
            &dirty_state,
            active_rev,
            now_ns,
        )?;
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
        let _ = self.dirty.take_inode(h.branch_id, h.inode_id);
        let Some(meta) = self.meta.get_inode(h.branch_id, h.inode_id)? else {
            return Ok(());
        };
        let mut ops = vec![MetaOp::DeleteInode(h.inode_id)];
        for ext in &meta.extents {
            ops.push(MetaOp::MarkBlobRetired(ext.blob_id));
        }
        let checks = vec![ReadCheck::BranchEpochMatches(h.branch_id, branch.epoch)];
        let digest = MutationPlan::compute_digest(h.branch_id, branch.epoch, &checks, &ops);
        let _ = self.txg.commit_txg(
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
        Ok(())
    }
}
