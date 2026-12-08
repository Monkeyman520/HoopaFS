use bytes::Bytes;
use fs_core::{
    BlobId, BlobState, BranchEpoch, BranchId, CapabilitySet, CommitOutcome, DualTrackQuota,
    DurabilityMode, ExtentEntry, FsError, FsResult, Generation, HandleId, InodeId, InodeMeta,
    MetaOp, MutationPlan, ObjectRecord, OperationId, ROOT_INODE_ID, ReadCheck,
    ReserveClass, SharedBlobStore, SharedMetadataStore, WorkspaceId, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone)]
struct ClusterOpenHandle {
    branch_id: BranchId,
    opened_epoch: BranchEpoch,
    inode_id: InodeId,
    workspace_id: WorkspaceId,
    caps: CapabilitySet,
}

/// Multi-client coherent handle & metadata cache client enforcing:
/// - Linearizable visibility across concurrent clients (`INV-013`)
/// - `DualTrackQuota` & `CapabilitySet` enforcement on every handle op (`INV-021`)
/// - Cluster-wide `BranchEpoch` rollback cache invalidation returning `ESTALE` (`INV-029`).
pub struct ClusterCoherenceClient {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
    quota: Arc<DualTrackQuota>,
    handles: Mutex<HashMap<HandleId, ClusterOpenHandle>>,
    cached_epochs: Mutex<HashMap<BranchId, BranchEpoch>>,
    dirty_buffers: Mutex<HashMap<(BranchId, InodeId), Vec<u8>>>,
    next_handle_id: AtomicU64,
    next_op_id: AtomicU64,
}

impl ClusterCoherenceClient {
    pub fn new(
        meta: SharedMetadataStore,
        blob: SharedBlobStore,
        quota: Arc<DualTrackQuota>,
    ) -> Self {
        Self {
            meta,
            blob,
            quota,
            handles: Mutex::new(HashMap::new()),
            cached_epochs: Mutex::new(HashMap::new()),
            dirty_buffers: Mutex::new(HashMap::new()),
            next_handle_id: AtomicU64::new(1),
            next_op_id: AtomicU64::new(10_000),
        }
    }

    pub fn cached_dirty_count(&self, branch_id: BranchId) -> usize {
        self.dirty_buffers
            .lock()
            .keys()
            .filter(|(b, _)| *b == branch_id)
            .count()
    }

    fn verify_branch_epoch_and_purge(&self, branch_id: BranchId, handle_epoch: BranchEpoch) -> FsResult<()> {
        let current = self
            .meta
            .get_branch(branch_id)?
            .ok_or(FsError::NotFound)?;
        self.cached_epochs.lock().insert(branch_id, current.epoch);
        if current.epoch != handle_epoch {
            self.dirty_buffers
                .lock()
                .retain(|(b, _), _| *b != branch_id);
            return Err(FsError::StaleEpoch);
        }
        Ok(())
    }

    pub fn create_and_open(
        &self,
        branch_id: BranchId,
        workspace_id: WorkspaceId,
        caps: CapabilitySet,
        name: &str,
    ) -> FsResult<HandleId> {
        if !caps.create || !caps.write {
            return Err(FsError::PermissionDenied("create/write capability required".into()));
        }
        let b = self.meta.get_branch(branch_id)?.ok_or(FsError::NotFound)?;
        let ino = InodeId(self.meta.allocate_ids(1)?);
        let meta = InodeMeta::new_file(ino, Generation(1), 0o644, now_unix_ns());
        let checks = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, name.to_string())];
        let ops = vec![
            MetaOp::PutInode(meta),
            MetaOp::PutDentry {
                parent: ROOT_INODE_ID,
                name: name.to_string(),
                target: ino,
            },
        ];
        let digest = MutationPlan::compute_digest(branch_id, b.epoch, &checks, &ops);
        let op_id = OperationId(self.next_op_id.fetch_add(1, Ordering::Relaxed));
        let plan = MutationPlan {
            op_id,
            payload_digest: digest,
            branch_id,
            expected_epoch: b.epoch,
            durability: DurabilityMode::Durable,
            checks,
            ops,
        };
        match self.meta.apply_plan(plan)? {
            CommitOutcome::Committed { .. } => {}
            other => return Err(FsError::Conflict(format!("create failed: {:?}", other))),
        }
        self.open_existing(branch_id, workspace_id, caps, name)
    }

    pub fn open_existing(
        &self,
        branch_id: BranchId,
        workspace_id: WorkspaceId,
        caps: CapabilitySet,
        name: &str,
    ) -> FsResult<HandleId> {
        if !caps.read {
            return Err(FsError::PermissionDenied("read capability required".into()));
        }
        let b = self.meta.get_branch(branch_id)?.ok_or(FsError::NotFound)?;
        let ino = self
            .meta
            .lookup_dentry(branch_id, ROOT_INODE_ID, name)?
            .ok_or(FsError::NotFound)?;
        self.cached_epochs.lock().insert(branch_id, b.epoch);
        let hid = HandleId(self.next_handle_id.fetch_add(1, Ordering::Relaxed));
        self.handles.lock().insert(
            hid,
            ClusterOpenHandle {
                branch_id,
                opened_epoch: b.epoch,
                inode_id: ino,
                workspace_id,
                caps,
            },
        );
        Ok(hid)
    }

    pub fn stage_dirty_write(&self, handle_id: HandleId, data: &[u8]) -> FsResult<()> {
        let h = self
            .handles
            .lock()
            .get(&handle_id)
            .cloned()
            .ok_or(FsError::NotFound)?;
        if !h.caps.write {
            return Err(FsError::PermissionDenied("write capability required".into()));
        }
        self.verify_branch_epoch_and_purge(h.branch_id, h.opened_epoch)?;
        self.dirty_buffers
            .lock()
            .insert((h.branch_id, h.inode_id), data.to_vec());
        Ok(())
    }

    pub fn write_and_commit(&self, handle_id: HandleId, data: &[u8]) -> FsResult<()> {
        let h = self
            .handles
            .lock()
            .get(&handle_id)
            .cloned()
            .ok_or(FsError::NotFound)?;
        if !h.caps.write {
            return Err(FsError::PermissionDenied("write capability required".into()));
        }
        self.verify_branch_epoch_and_purge(h.branch_id, h.opened_epoch)?;
        self.quota
            .reserve_exclusive_physical(h.workspace_id, data.len() as u64)?;
        self.quota
            .check_and_adjust_logical(h.workspace_id, data.len() as i64, 0)?;

        let bid: BlobId = self.blob.allocate_blob_id();
        let loc = self.blob.write_blob(bid, data, ReserveClass::UserWrite)?;
        self.blob.sync_staged()?;
        let digest = *blake3::hash(data).as_bytes();
        let obj = ObjectRecord {
            blob_id: bid,
            state: BlobState::Published,
            location: loc,
            size: data.len() as u64,
            exclusive_workspace_id: Some(h.workspace_id.0),
            created_rev: 0,
            storage_tier: Default::default(),
            content_hash: Some(digest),
            security_domain: None,
        };

        let mut meta = self
            .meta
            .get_inode(h.branch_id, h.inode_id)?
            .ok_or(FsError::NotFound)?;
        meta.inline_data = None;
        meta.extents = vec![ExtentEntry {
            logical_offset: 0,
            blob_id: bid,
            blob_offset: 0,
            len: data.len() as u64,
        }];
        meta.size = data.len() as u64;
        meta.content_rev.0 += 1;
        meta.mtime_ns = now_unix_ns();

        let checks = vec![ReadCheck::BranchEpochMatches(h.branch_id, h.opened_epoch)];
        let ops = vec![MetaOp::RegisterObject(obj), MetaOp::PutInode(meta)];
        let plan_digest =
            MutationPlan::compute_digest(h.branch_id, h.opened_epoch, &checks, &ops);
        let op_id = OperationId(self.next_op_id.fetch_add(1, Ordering::Relaxed));
        let plan = MutationPlan {
            op_id,
            payload_digest: plan_digest,
            branch_id: h.branch_id,
            expected_epoch: h.opened_epoch,
            durability: DurabilityMode::Durable,
            checks,
            ops,
        };
        let res = self.meta.apply_plan(plan);
        if matches!(res, Err(FsError::StaleEpoch) | Err(FsError::StaleLease { .. })) {
            self.dirty_buffers
                .lock()
                .retain(|(b, _), _| *b != h.branch_id);
        }
        match res? {
            CommitOutcome::Committed { .. } => {
                self.dirty_buffers
                    .lock()
                    .remove(&(h.branch_id, h.inode_id));
                Ok(())
            }
            other => Err(FsError::Conflict(format!("write failed: {:?}", other))),
        }
    }

    pub fn read_handle(&self, handle_id: HandleId) -> FsResult<Bytes> {
        let h = self
            .handles
            .lock()
            .get(&handle_id)
            .cloned()
            .ok_or(FsError::NotFound)?;
        if !h.caps.read {
            return Err(FsError::PermissionDenied("read capability required".into()));
        }
        self.verify_branch_epoch_and_purge(h.branch_id, h.opened_epoch)?;
        let meta = self
            .meta
            .get_inode(h.branch_id, h.inode_id)?
            .ok_or(FsError::NotFound)?;
        if let Some(ref inline) = meta.inline_data {
            return Ok(Bytes::copy_from_slice(inline));
        }
        let mut out = vec![0u8; meta.size as usize];
        for ext in &meta.extents {
            let obj = self
                .meta
                .get_object(ext.blob_id)?
                .ok_or(FsError::NotFound)?;
            let chunk =
                self.blob
                    .read_blob_range(&obj.location, ext.blob_offset, ext.len as usize)?;
            let start = ext.logical_offset as usize;
            let end = (start + chunk.len()).min(out.len());
            out[start..end].copy_from_slice(&chunk[..end - start]);
        }
        Ok(Bytes::from(out))
    }
}
