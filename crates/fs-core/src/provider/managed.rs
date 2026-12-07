use bytes::Bytes;
use std::sync::Arc;

use crate::cache::DirtyBufferManager;
use crate::error::{FsError, FsResult};
use crate::io::{HandleFastPath, HandleRegistry, OpenHandle};
use crate::isolation::{
    CapabilityRegistry, DualTrackQuota, Namespace, RequiredCap, Session, Workspace,
};
use crate::layout::FileLayoutEngine;
use crate::provider::FilesystemProvider;
use crate::provider::batch::{BatchOp, execute_apply_batch};
use crate::traits::{CommitOutcome, MetaOp, MutationPlan, ReadCheck, SharedMetadataStore};
use crate::transaction::TxgCoordinator;
use crate::types::{
    AdvisoryLockKind, DurabilityMode, FallocateMode, FileStat, Generation, HandleId, InodeId,
    InodeMeta, MAX_NLINK, NodeKind, OpenFlags, PosixLockRange, ReaddirCookie, ReaddirPage,
    SeekWhence, XattrLimits, XattrSetFlags,
};

#[derive(Debug, Clone, Copy, Default)]
pub struct SetAttr {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub atime_ns: Option<u64>,
    pub mtime_ns: Option<u64>,
}

/// P0 Managed Filesystem Provider (`FS-001..011`, sparse zero-fill, `ENOTSUP` on `link()`).
pub struct ManagedProvider {
    meta: SharedMetadataStore,
    txg: Arc<TxgCoordinator>,
    layout: Arc<FileLayoutEngine>,
    fast_path: Arc<HandleFastPath>,
    dirty: Arc<DirtyBufferManager>,
    caps: Arc<CapabilityRegistry>,
    quota: Arc<DualTrackQuota>,
    handles: Arc<HandleRegistry>,
}

impl ManagedProvider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        meta: SharedMetadataStore,
        txg: Arc<TxgCoordinator>,
        layout: Arc<FileLayoutEngine>,
        fast_path: Arc<HandleFastPath>,
        dirty: Arc<DirtyBufferManager>,
        caps: Arc<CapabilityRegistry>,
        quota: Arc<DualTrackQuota>,
        handles: Arc<HandleRegistry>,
    ) -> Self {
        Self {
            meta,
            txg,
            layout,
            fast_path,
            dirty,
            caps,
            quota,
            handles,
        }
    }

    pub fn fast_path(&self) -> &Arc<HandleFastPath> {
        &self.fast_path
    }

    fn authorize(&self, ws: &Workspace, sess: &Session, req: RequiredCap) -> FsResult<()> {
        Namespace::check_session_workspace(ws, sess)?;
        self.caps.check(ws.id, sess.id, &ws.capabilities, req)
    }

    fn commit_plan(&self, plan: MutationPlan) -> FsResult<()> {
        match self.txg.commit_txg(plan, vec![])? {
            CommitOutcome::Committed { .. } => Ok(()),
            CommitOutcome::Conflict { reason } | CommitOutcome::Aborted { reason } => {
                Err(FsError::Conflict(reason))
            }
            CommitOutcome::Unknown { op_id } => Err(FsError::UnknownOutcome(op_id)),
        }
    }

    fn current_epoch(&self, ws: &Workspace) -> FsResult<crate::types::BranchEpoch> {
        Ok(self
            .meta
            .get_branch(ws.branch_id)?
            .ok_or(FsError::NotFound)?
            .epoch)
    }

    fn effective_size(&self, ws: &Workspace, meta: &InodeMeta) -> u64 {
        self.dirty
            .get_state(ws.branch_id, meta.id)
            .map(|d| d.effective_size(meta.size))
            .unwrap_or(meta.size)
    }

    pub fn lookup(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        ws.namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)
    }

    pub fn stat_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        let mut st = FileStat::from(&meta);
        st.size = self.effective_size(ws, &meta);
        Ok(st)
    }

    pub fn stat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.stat_inode(ws, sess, ino)
    }

    pub fn lstat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, false)?;
        self.stat_inode(ws, sess, ino)
    }

    pub fn lookup_child(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.meta
            .lookup_dentry(ws.branch_id, parent, name)?
            .ok_or(FsError::NotFound)
    }

    pub fn readdir_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        dir_ino: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let dir_meta = self
            .meta
            .get_inode(ws.branch_id, dir_ino)?
            .ok_or(FsError::NotFound)?;
        if dir_meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        self.meta.readdir(ws.branch_id, dir_ino, cookie, limit)
    }

    pub fn readdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let dir_id = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.readdir_inode(ws, sess, dir_id, cookie, limit)
    }

    pub fn mkdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        ws.namespace
            .validate_name(self.meta.as_ref(), ws.branch_id, parent, name)?;
        self.quota.check_and_adjust_logical(ws.id, 0, 1)?;

        let epoch = self.current_epoch(ws)?;
        let dir_id = InodeId(self.meta.allocate_ids(1)?);
        let dir_meta = InodeMeta::new_dir(dir_id, Generation(1), mode, now_ns);
        let checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::DentryAbsent(parent, name.to_string()),
        ];
        let ops = vec![
            MetaOp::PutInode(dir_meta),
            MetaOp::PutDentry {
                parent,
                name: name.to_string(),
                target: dir_id,
            },
        ];
        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        let res = self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        });
        if res.is_err() {
            let _ = self.quota.check_and_adjust_logical(ws.id, 0, -1);
        }
        res?;
        Ok(dir_id)
    }

    pub fn mkdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let (parent, name) = ws
            .namespace
            .resolve_parent(self.meta.as_ref(), ws.branch_id, path)?;
        self.mkdir_in_dir(ws, sess, parent, &name, mode, now_ns)
    }

    pub fn create_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        ws.namespace
            .validate_name(self.meta.as_ref(), ws.branch_id, parent, name)?;
        self.quota.check_and_adjust_logical(ws.id, 0, 1)?;

        let epoch = self.current_epoch(ws)?;
        let ino = InodeId(self.meta.allocate_ids(1)?);
        let meta = InodeMeta::new_file(ino, Generation(1), mode, now_ns);
        let checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::DentryAbsent(parent, name.to_string()),
        ];
        let ops = vec![
            MetaOp::PutInode(meta),
            MetaOp::PutDentry {
                parent,
                name: name.to_string(),
                target: ino,
            },
        ];
        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        let res = self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        });
        if res.is_err() {
            let _ = self.quota.check_and_adjust_logical(ws.id, 0, -1);
        }
        res?;
        Ok(ino)
    }

    pub fn create_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let (parent, name) = ws
            .namespace
            .resolve_parent(self.meta.as_ref(), ws.branch_id, path)?;
        self.create_in_dir(ws, sess, parent, &name, mode, now_ns)
    }

    pub fn symlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        target: &str,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        ws.namespace.validate_symlink_target(target)?;
        ws.namespace
            .validate_name(self.meta.as_ref(), ws.branch_id, parent, name)?;
        let target_len = target.len() as i64;
        self.quota.check_and_adjust_logical(ws.id, target_len, 1)?;

        let epoch = self.current_epoch(ws)?;
        let ino = InodeId(self.meta.allocate_ids(1)?);
        let meta = InodeMeta::new_symlink(ino, Generation(1), target.to_string(), now_ns);
        let checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::DentryAbsent(parent, name.to_string()),
        ];
        let ops = vec![
            MetaOp::PutInode(meta),
            MetaOp::PutDentry {
                parent,
                name: name.to_string(),
                target: ino,
            },
        ];
        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        let res = self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        });
        if res.is_err() {
            let _ = self.quota.check_and_adjust_logical(ws.id, -target_len, -1);
        }
        res?;
        Ok(ino)
    }

    pub fn symlink(
        &self,
        ws: &Workspace,
        sess: &Session,
        link_path: &str,
        target: &str,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let (parent, name) =
            ws.namespace
                .resolve_parent(self.meta.as_ref(), ws.branch_id, link_path)?;
        self.symlink_in_dir(ws, sess, parent, &name, target, now_ns)
    }

    pub fn readlink_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
    ) -> FsResult<String> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        if meta.kind != NodeKind::Symlink {
            return Err(FsError::InvalidArgument("not a symlink".into()));
        }
        meta.symlink_target
            .ok_or_else(|| FsError::CorruptionDetected("symlink missing target".into()))
    }

    pub fn readlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<String> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, false)?;
        self.readlink_inode(ws, sess, ino)
    }

    /// Creates a hardlink (`FS-009`) to an existing non-directory inode inside `new_parent`.
    pub fn link_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        new_parent: InodeId,
        new_name: &str,
    ) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        self.authorize(ws, sess, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.fast_path.throttle().check_sync(ws.id, true, 0)?;

        let parent_meta = self
            .meta
            .get_inode(ws.branch_id, new_parent)?
            .ok_or(FsError::NotFound)?;
        if parent_meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        ws.namespace
            .validate_name(self.meta.as_ref(), ws.branch_id, new_parent, new_name)?;

        let mut meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        if meta.kind == NodeKind::Dir {
            return Err(FsError::PermissionDenied("cannot hardlink directory".into()));
        }
        if meta.nlink == 0 {
            return Err(FsError::NotFound);
        }
        if meta.nlink >= MAX_NLINK {
            return Err(FsError::TooManyLinks);
        }
        if self
            .meta
            .lookup_dentry(ws.branch_id, new_parent, new_name)?
            .is_some()
        {
            return Err(FsError::AlreadyExists);
        }

        let epoch = self.current_epoch(ws)?;
        let expected_gen = meta.gen;
        meta.nlink = meta.nlink.saturating_add(1);
        meta.ctime_ns = crate::pool::now_unix_ns().max(meta.ctime_ns);
        meta.attr_rev += 1;

        let checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::InodeExists(ino, Some(expected_gen)),
            ReadCheck::InodeExists(new_parent, Some(parent_meta.gen)),
            ReadCheck::DentryAbsent(new_parent, new_name.to_string()),
        ];
        let ops = vec![
            MetaOp::PutInode(meta.clone()),
            MetaOp::PutDentry {
                parent: new_parent,
                name: new_name.to_string(),
                target: ino,
            },
        ];
        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        })?;

        let mut st = FileStat::from(&meta);
        st.size = self.effective_size(ws, &meta);
        Ok(st)
    }

    pub fn link(
        &self,
        ws: &Workspace,
        sess: &Session,
        existing_path: &str,
        new_path: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, existing_path, false)?;
        let (new_parent, new_name) =
            ws.namespace
                .resolve_parent(self.meta.as_ref(), ws.branch_id, new_path)?;
        self.link_in_dir(ws, sess, ino, new_parent, &new_name)?;
        Ok(())
    }

    pub fn unlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Delete)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let target = self
            .meta
            .lookup_dentry(ws.branch_id, parent, name)?
            .ok_or(FsError::NotFound)?;
        let mut meta = self
            .meta
            .get_inode(ws.branch_id, target)?
            .ok_or(FsError::NotFound)?;
        if meta.kind == NodeKind::Dir {
            return Err(FsError::IsADirectory);
        }

        let epoch = self.current_epoch(ws)?;
        let now_ns = crate::pool::now_unix_ns().max(meta.ctime_ns);

        if meta.nlink > 1 {
            let expected_gen = meta.gen;
            meta.nlink -= 1;
            meta.ctime_ns = now_ns;
            meta.attr_rev += 1;
            let checks = vec![
                ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
                ReadCheck::InodeExists(target, Some(expected_gen)),
                ReadCheck::DentryExists(parent, name.to_string(), target),
            ];
            let ops = vec![
                MetaOp::PutInode(meta),
                MetaOp::DeleteDentry {
                    parent,
                    name: name.to_string(),
                },
            ];
            let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
            self.commit_plan(MutationPlan {
                op_id: self.txg.next_op_id(),
                payload_digest: digest,
                branch_id: ws.branch_id,
                expected_epoch: epoch,
                durability: self.txg.default_durability(),
                checks,
                ops,
            })?;
            return Ok(());
        }

        let keep_open = self.handles.has_open_handles(ws.branch_id, target);
        if keep_open {
            self.handles.mark_open_unlinked(ws.branch_id, target);
        }

        let mut checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::DentryExists(parent, name.to_string(), target),
        ];
        let mut ops = vec![MetaOp::DeleteDentry {
            parent,
            name: name.to_string(),
        }];
        let eff = self.effective_size(ws, &meta);
        if keep_open {
            let expected_gen = meta.gen;
            meta.nlink = 0;
            meta.ctime_ns = now_ns;
            meta.attr_rev += 1;
            checks.push(ReadCheck::InodeExists(target, Some(expected_gen)));
            ops.push(MetaOp::PutInode(meta));
        } else {
            let _ = self.dirty.take_inode(ws.branch_id, target);
            ops.push(MetaOp::DeleteInode(target));
            for ext in &meta.extents {
                ops.push(MetaOp::MarkBlobRetired(ext.blob_id));
            }
        }
        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        })?;

        if !keep_open {
            let _ = self
                .quota
                .check_and_adjust_logical(ws.id, -(eff as i64), -1);
        }
        Ok(())
    }

    pub fn unlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Delete)?;
        let (parent, name) = ws
            .namespace
            .resolve_parent(self.meta.as_ref(), ws.branch_id, path)?;
        self.unlink_in_dir(ws, sess, parent, &name)
    }

    pub fn rmdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Delete)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let target = self
            .meta
            .lookup_dentry(ws.branch_id, parent, name)?
            .ok_or(FsError::NotFound)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, target)?
            .ok_or(FsError::NotFound)?;
        if meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let epoch = self.current_epoch(ws)?;
        let checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::DentryExists(parent, name.to_string(), target),
            ReadCheck::DirEmpty(target),
        ];
        let ops = vec![
            MetaOp::DeleteDentry {
                parent,
                name: name.to_string(),
            },
            MetaOp::DeleteInode(target),
        ];
        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        })?;
        let _ = self.quota.check_and_adjust_logical(ws.id, 0, -1);
        Ok(())
    }

    pub fn rmdir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Delete)?;
        let (parent, name) = ws
            .namespace
            .resolve_parent(self.meta.as_ref(), ws.branch_id, path)?;
        self.rmdir_in_dir(ws, sess, parent, &name)
    }

    pub fn rename_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let src_ino = self
            .meta
            .lookup_dentry(ws.branch_id, src_parent, src_name)?
            .ok_or(FsError::NotFound)?;
        if src_parent == dst_parent && src_name == dst_name {
            return Ok(());
        }
        ws.namespace
            .validate_name(self.meta.as_ref(), ws.branch_id, dst_parent, dst_name)?;

        let src_meta = self
            .meta
            .get_inode(ws.branch_id, src_ino)?
            .ok_or(FsError::NotFound)?;
        let epoch = self.current_epoch(ws)?;

        let mut checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::DentryExists(src_parent, src_name.to_string(), src_ino),
        ];
        if src_meta.kind == NodeKind::Dir {
            checks.push(ReadCheck::RenameNoCycle {
                src_inode: src_ino,
                dst_parent,
            });
        }

        let mut ops = vec![
            MetaOp::DeleteDentry {
                parent: src_parent,
                name: src_name.to_string(),
            },
            MetaOp::PutDentry {
                parent: dst_parent,
                name: dst_name.to_string(),
                target: src_ino,
            },
        ];

        let mut freed_bytes = 0u64;
        let mut freed_inodes = 0i64;
        if let Some(dst_ino) = self
            .meta
            .lookup_dentry(ws.branch_id, dst_parent, dst_name)?
        {
            if dst_ino == src_ino {
                return Ok(());
            }
            let dst_meta = self
                .meta
                .get_inode(ws.branch_id, dst_ino)?
                .ok_or(FsError::NotFound)?;
            if src_meta.kind == NodeKind::Dir && dst_meta.kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            if src_meta.kind != NodeKind::Dir && dst_meta.kind == NodeKind::Dir {
                return Err(FsError::IsADirectory);
            }
            checks.push(ReadCheck::DentryExists(
                dst_parent,
                dst_name.to_string(),
                dst_ino,
            ));
            if dst_meta.kind == NodeKind::Dir {
                checks.push(ReadCheck::DirEmpty(dst_ino));
            }
            if dst_meta.kind != NodeKind::Dir && dst_meta.nlink > 1 {
                let mut updated_dst = dst_meta.clone();
                updated_dst.nlink -= 1;
                updated_dst.ctime_ns = crate::pool::now_unix_ns().max(updated_dst.ctime_ns);
                updated_dst.attr_rev += 1;
                checks.push(ReadCheck::InodeExists(dst_ino, Some(dst_meta.gen)));
                ops.push(MetaOp::PutInode(updated_dst));
            } else {
                let keep_open = self.handles.has_open_handles(ws.branch_id, dst_ino);
                if keep_open {
                    self.handles.mark_open_unlinked(ws.branch_id, dst_ino);
                    let mut updated_dst = dst_meta.clone();
                    updated_dst.nlink = 0;
                    updated_dst.ctime_ns = crate::pool::now_unix_ns().max(updated_dst.ctime_ns);
                    updated_dst.attr_rev += 1;
                    checks.push(ReadCheck::InodeExists(dst_ino, Some(dst_meta.gen)));
                    ops.push(MetaOp::PutInode(updated_dst));
                } else {
                    let _ = self.dirty.take_inode(ws.branch_id, dst_ino);
                    ops.push(MetaOp::DeleteInode(dst_ino));
                    for ext in &dst_meta.extents {
                        ops.push(MetaOp::MarkBlobRetired(ext.blob_id));
                    }
                    freed_bytes = self.effective_size(ws, &dst_meta);
                    freed_inodes = 1;
                }
            }
        } else {
            checks.push(ReadCheck::DentryAbsent(dst_parent, dst_name.to_string()));
        }

        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        })?;
        if freed_inodes > 0 {
            let _ = self
                .quota
                .check_and_adjust_logical(ws.id, -(freed_bytes as i64), -freed_inodes);
        }
        Ok(())
    }

    pub fn rename(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_path: &str,
        dst_path: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let (src_parent, src_name) =
            ws.namespace
                .resolve_parent(self.meta.as_ref(), ws.branch_id, src_path)?;
        let (dst_parent, dst_name) =
            ws.namespace
                .resolve_parent(self.meta.as_ref(), ws.branch_id, dst_path)?;
        self.rename_in_dir(ws, sess, src_parent, &src_name, dst_parent, &dst_name)
    }

    pub fn setattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        attr: SetAttr,
        size: Option<u64>,
        now_ns: u64,
    ) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let epoch = self.current_epoch(ws)?;
        if let Some(new_size) = size {
            let meta = self
                .meta
                .get_inode(ws.branch_id, ino)?
                .ok_or(FsError::NotFound)?;
            if meta.kind != NodeKind::File {
                return Err(FsError::IsADirectory);
            }
            let prev_size = self.effective_size(ws, &meta);
            let delta = new_size as i64 - prev_size as i64;
            if delta > 0 {
                self.quota.check_and_adjust_logical(ws.id, delta, 0)?;
            }
            self.dirty
                .truncate_dirty(ws.branch_id, epoch, ws.id, ino, new_size);
            if delta < 0 {
                let _ = self.quota.check_and_adjust_logical(ws.id, delta, 0);
            }
            self.fast_path
                .flush_inode(ws.branch_id, epoch, ws.id, ino, false, now_ns)?;
        }

        let mut meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        let has_attr_change = attr.mode.is_some()
            || attr.uid.is_some()
            || attr.gid.is_some()
            || attr.atime_ns.is_some()
            || attr.mtime_ns.is_some();
        if has_attr_change {
            if let Some(m) = attr.mode {
                meta.mode = m;
            }
            if let Some(u) = attr.uid {
                meta.uid = u;
            }
            if let Some(g) = attr.gid {
                meta.gid = g;
            }
            if let Some(a) = attr.atime_ns {
                meta.atime_ns = a;
            }
            if let Some(m) = attr.mtime_ns {
                meta.mtime_ns = m;
            }
            meta.ctime_ns = now_ns;
            meta.attr_rev += 1;

            let checks = vec![
                ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
                ReadCheck::InodeExists(ino, Some(meta.gen)),
            ];
            let ops = vec![MetaOp::PutInode(meta.clone())];
            let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
            self.commit_plan(MutationPlan {
                op_id: self.txg.next_op_id(),
                payload_digest: digest,
                branch_id: ws.branch_id,
                expected_epoch: epoch,
                durability: self.txg.default_durability(),
                checks,
                ops,
            })?;
        }
        let mut st = FileStat::from(&meta);
        st.size = self.effective_size(ws, &meta);
        Ok(st)
    }

    pub fn truncate(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        new_size: u64,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        let _ = self.setattr_inode(ws, sess, ino, SetAttr::default(), Some(new_size), now_ns)?;
        Ok(())
    }

    pub fn set_attr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        attr: SetAttr,
        now_ns: u64,
    ) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.setattr_inode(ws, sess, ino, attr, None, now_ns)
    }

    pub fn open_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        flags: OpenFlags,
        now_ns: u64,
    ) -> FsResult<OpenHandle> {
        Namespace::check_session_workspace(ws, sess)?;
        if flags.read {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Read)?;
        }
        if flags.write || flags.truncate {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Write)?;
        }
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        if meta.kind == NodeKind::Dir && flags.write {
            return Err(FsError::IsADirectory);
        }

        let epoch = self.current_epoch(ws)?;
        if flags.truncate && flags.write && meta.kind == NodeKind::File {
            let prev = self.effective_size(ws, &meta);
            self.dirty
                .truncate_dirty(ws.branch_id, epoch, ws.id, ino, 0);
            let _ = self
                .quota
                .check_and_adjust_logical(ws.id, -(prev as i64), 0);
            self.fast_path
                .flush_inode(ws.branch_id, epoch, ws.id, ino, false, now_ns)?;
        }

        Ok(self.handles.open(
            ws.id,
            sess.id,
            ws.branch_id,
            epoch,
            ino,
            meta.gen,
            flags,
            ws.capabilities,
        ))
    }

    pub fn open(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        flags: OpenFlags,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<OpenHandle> {
        Namespace::check_session_workspace(ws, sess)?;
        if flags.read {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Read)?;
        }
        if flags.write || flags.truncate {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Write)?;
        }

        let resolved = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true);
        let ino = match resolved {
            Ok(id) => {
                if flags.create && flags.exclusive {
                    return Err(FsError::AlreadyExists);
                }
                id
            }
            Err(FsError::NotFound) if flags.create => self.create_file(ws, sess, path, mode, now_ns)?,
            Err(e) => return Err(e),
        };

        self.open_inode(ws, sess, ino, flags, now_ns)
    }

    fn close_inner(
        &self,
        handle_id: HandleId,
        scope: Option<(WorkspaceId, SessionId)>,
        now_ns: u64,
    ) -> FsResult<()> {
        let h = match scope {
            Some((ws_id, sess_id)) => self.handles.get_for_session(handle_id, ws_id, sess_id)?,
            None => self.handles.get(handle_id)?,
        };
        let branch = self.meta.get_branch(h.branch_id)?;
        if let Some(b) = branch {
            if b.epoch == h.branch_epoch && h.flags.write {
                let _ = self.fast_path.flush_inode(
                    h.branch_id,
                    h.branch_epoch,
                    h.workspace_id,
                    h.inode_id,
                    false,
                    now_ns,
                );
            }
        }
        let (closed, cleanup_unlinked) = match scope {
            Some((ws_id, sess_id)) => self.handles.close_for_session(handle_id, ws_id, sess_id)?,
            None => self.handles.close(handle_id)?,
        };
        if cleanup_unlinked {
            self.fast_path.cleanup_open_unlinked(&closed)?;
        }
        Ok(())
    }

    pub fn close(&self, handle_id: HandleId, now_ns: u64) -> FsResult<()> {
        self.close_inner(handle_id, None, now_ns)
    }

    pub fn close_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        now_ns: u64,
    ) -> FsResult<()> {
        Namespace::check_session_workspace(ws, sess)?;
        self.close_inner(handle_id, Some((ws.id, sess.id)), now_ns)
    }

    pub fn fsync_dir_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        dir_ino: InodeId,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, dir_ino)?
            .ok_or(FsError::NotFound)?;
        if meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        if self.txg.default_durability() == DurabilityMode::Durable {
            self.txg.fsync_barrier(ws.branch_id)?;
        }
        Ok(())
    }

    pub fn fsync_dir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.fsync_dir_inode(ws, sess, ino)
    }

    pub fn read_file(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<Bytes> {
        let h = self.open(ws, sess, path, OpenFlags::read_only(), 0o644, 0)?;
        let st = self.fast_path.stat_scoped(ws.id, sess.id, h.id)?;
        let data = self
            .fast_path
            .read_at_scoped(ws.id, sess.id, h.id, 0, st.size as usize);
        let _ = self.close_scoped(ws, sess, h.id, 0);
        data
    }

    pub fn write_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        data: &[u8],
        now_ns: u64,
    ) -> FsResult<()> {
        let mut flags = OpenFlags::read_write();
        flags.truncate = true;
        let h = self.open(ws, sess, path, flags, 0o644, now_ns)?;
        let wr = self
            .fast_path
            .write_at_scoped(ws.id, sess.id, h.id, 0, data);
        let fl = if wr.is_ok() {
            self.fast_path.flush_scoped(ws.id, sess.id, h.id, now_ns)
        } else {
            Ok(())
        };
        let cl = self.close_scoped(ws, sess, h.id, now_ns);
        wr?;
        fl?;
        cl
    }

    pub fn apply_batch(
        &self,
        ws: &Workspace,
        sess: &Session,
        ops: Vec<BatchOp>,
        now_ns: u64,
    ) -> FsResult<()> {
        Namespace::check_session_workspace(ws, sess)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        execute_apply_batch(
            &self.meta,
            &self.txg,
            &self.layout,
            &self.dirty,
            &self.caps,
            &self.quota,
            ws,
            sess,
            ops,
            now_ns,
        )
    }
}

use crate::types::{SessionId, WorkspaceId};

impl FilesystemProvider for ManagedProvider {
    fn fast_path(&self) -> &Arc<HandleFastPath> {
        self.fast_path()
    }
    fn lookup(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<InodeId> {
        self.lookup(ws, sess, path)
    }
    fn stat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat> {
        self.stat(ws, sess, path)
    }
    fn lstat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat> {
        self.lstat(ws, sess, path)
    }
    fn readdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.readdir(ws, sess, path, cookie, limit)
    }
    fn mkdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.mkdir(ws, sess, path, mode, now_ns)
    }
    fn create_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.create_file(ws, sess, path, mode, now_ns)
    }
    fn symlink(
        &self,
        ws: &Workspace,
        sess: &Session,
        link_path: &str,
        target: &str,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.symlink(ws, sess, link_path, target, now_ns)
    }
    fn readlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<String> {
        self.readlink(ws, sess, path)
    }
    fn link(
        &self,
        ws: &Workspace,
        sess: &Session,
        existing_path: &str,
        new_path: &str,
    ) -> FsResult<()> {
        self.link(ws, sess, existing_path, new_path)
    }
    fn unlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.unlink(ws, sess, path)
    }
    fn rmdir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.rmdir(ws, sess, path)
    }
    fn rename(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_path: &str,
        dst_path: &str,
    ) -> FsResult<()> {
        self.rename(ws, sess, src_path, dst_path)
    }
    fn truncate(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        new_size: u64,
        now_ns: u64,
    ) -> FsResult<()> {
        self.truncate(ws, sess, path, new_size, now_ns)
    }
    fn set_attr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        attr: SetAttr,
        now_ns: u64,
    ) -> FsResult<FileStat> {
        self.set_attr(ws, sess, path, attr, now_ns)
    }
    fn open(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        flags: OpenFlags,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<OpenHandle> {
        self.open(ws, sess, path, flags, mode, now_ns)
    }
    fn close(&self, handle_id: HandleId, now_ns: u64) -> FsResult<()> {
        self.close(handle_id, now_ns)
    }
    fn close_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        now_ns: u64,
    ) -> FsResult<()> {
        self.close_scoped(ws, sess, handle_id, now_ns)
    }
    fn fsync_dir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.fsync_dir(ws, sess, path)
    }
    fn read_file(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<Bytes> {
        self.read_file(ws, sess, path)
    }
    fn write_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        data: &[u8],
        now_ns: u64,
    ) -> FsResult<()> {
        self.write_file(ws, sess, path, data, now_ns)
    }
    fn apply_batch(
        &self,
        ws: &Workspace,
        sess: &Session,
        ops: Vec<BatchOp>,
        now_ns: u64,
    ) -> FsResult<()> {
        self.apply_batch(ws, sess, ops, now_ns)
    }
    fn punch_hole(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        offset: u64,
        len: u64,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.fallocate_inode(ws, sess, ino, FallocateMode::PunchHole, offset, len, now_ns)
    }

    fn fallocate_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        mode: FallocateMode,
        offset: u64,
        len: u64,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.fast_path.throttle().check_sync(ws.id, true, 0)?;

        let epoch = self.current_epoch(ws)?;
        self.fast_path
            .flush_inode(ws.branch_id, epoch, ws.id, ino, false, now_ns)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }

        match mode {
            FallocateMode::PunchHole => {
                let (next_meta, retired_blobs, reclaimed_exclusive) =
                    self.layout.punch_hole_inode(&meta, offset, len, now_ns)?;
                if next_meta == meta && retired_blobs.is_empty() {
                    return Ok(());
                }
                let checks = vec![
                    ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
                    ReadCheck::InodeExists(ino, Some(meta.gen)),
                ];
                let mut ops = vec![MetaOp::PutInode(next_meta)];
                for bid in retired_blobs {
                    ops.push(MetaOp::MarkBlobRetired(bid));
                }
                let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
                self.commit_plan(MutationPlan {
                    op_id: self.txg.next_op_id(),
                    payload_digest: digest,
                    branch_id: ws.branch_id,
                    expected_epoch: epoch,
                    durability: self.txg.default_durability(),
                    checks,
                    ops,
                })?;
                if reclaimed_exclusive > 0 {
                    self.quota
                        .release_exclusive_physical(ws.id, reclaimed_exclusive);
                }
                Ok(())
            }
            FallocateMode::Allocate | FallocateMode::KeepSize => {
                let keep_size = mode == FallocateMode::KeepSize;
                let next_meta =
                    self.layout
                        .allocate_range_inode(&meta, keep_size, offset, len, now_ns);
                let size_delta = next_meta.size.saturating_sub(meta.size) as i64;
                if size_delta > 0 {
                    self.quota
                        .check_and_adjust_logical(ws.id, size_delta, 0)?;
                }
                let checks = vec![
                    ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
                    ReadCheck::InodeExists(ino, Some(meta.gen)),
                ];
                let ops = vec![MetaOp::PutInode(next_meta)];
                let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
                let res = self.commit_plan(MutationPlan {
                    op_id: self.txg.next_op_id(),
                    payload_digest: digest,
                    branch_id: ws.branch_id,
                    expected_epoch: epoch,
                    durability: self.txg.default_durability(),
                    checks,
                    ops,
                });
                if res.is_err() && size_delta > 0 {
                    let _ = self
                        .quota
                        .check_and_adjust_logical(ws.id, -size_delta, 0);
                }
                res
            }
        }
    }

    fn lseek_hole(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        offset: u64,
        whence: SeekWhence,
    ) -> FsResult<u64> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.fast_path.throttle().check_sync(ws.id, false, 0)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        let dirty = self.dirty.get_state(ws.branch_id, ino);
        self.layout
            .lseek_hole(&meta, None, dirty.as_ref(), offset, whence)
    }

    fn getxattr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        name: &str,
    ) -> FsResult<Vec<u8>> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.getxattr_inode(ws, sess, ino, name)
    }

    fn setxattr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        name: &str,
        value: &[u8],
        flags: XattrSetFlags,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.setxattr_inode(ws, sess, ino, name, value, flags, now_ns)
    }

    fn listxattr(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<Vec<String>> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.listxattr_inode(ws, sess, ino)
    }

    fn removexattr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        name: &str,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = ws
            .namespace
            .resolve_inode(self.meta.as_ref(), ws.branch_id, path, true)?;
        self.removexattr_inode(ws, sess, ino, name, now_ns)
    }

    fn getxattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        name: &str,
    ) -> FsResult<Vec<u8>> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        XattrLimits::default().validate_name(name)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        meta.xattrs.get(name).cloned().ok_or(FsError::NotFound)
    }

    fn setxattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        name: &str,
        value: &[u8],
        flags: XattrSetFlags,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.fast_path.throttle().check_sync(ws.id, true, 0)?;
        let epoch = self.current_epoch(ws)?;
        let mut meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        let expected_gen = meta.gen;
        XattrLimits::default().apply_set(&mut meta.xattrs, name, value, flags)?;
        meta.ctime_ns = meta.ctime_ns.max(now_ns);
        meta.attr_rev += 1;
        let checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::InodeExists(ino, Some(expected_gen)),
        ];
        let ops = vec![MetaOp::PutInode(meta)];
        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        })
    }

    fn listxattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
    ) -> FsResult<Vec<String>> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        Ok(meta.xattrs.keys().cloned().collect())
    }

    fn removexattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        name: &str,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.fast_path.throttle().check_sync(ws.id, true, 0)?;
        let epoch = self.current_epoch(ws)?;
        let mut meta = self
            .meta
            .get_inode(ws.branch_id, ino)?
            .ok_or(FsError::NotFound)?;
        let expected_gen = meta.gen;
        XattrLimits::default().apply_remove(&mut meta.xattrs, name)?;
        meta.ctime_ns = meta.ctime_ns.max(now_ns);
        meta.attr_rev += 1;
        let checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::InodeExists(ino, Some(expected_gen)),
        ];
        let ops = vec![MetaOp::PutInode(meta)];
        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &ops);
        self.commit_plan(MutationPlan {
            op_id: self.txg.next_op_id(),
            payload_digest: digest,
            branch_id: ws.branch_id,
            expected_epoch: epoch,
            durability: self.txg.default_durability(),
            checks,
            ops,
        })
    }

    fn flock(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        kind: AdvisoryLockKind,
        nonblocking: bool,
    ) -> FsResult<()> {
        let req = match kind {
            AdvisoryLockKind::Exclusive => RequiredCap::Write,
            AdvisoryLockKind::Shared | AdvisoryLockKind::Unlock => RequiredCap::Read,
        };
        self.authorize(ws, sess, req)?;
        let h = self.handles.get_for_session(handle_id, ws.id, sess.id)?;
        if self.current_epoch(ws)? != h.branch_epoch {
            return Err(FsError::StaleEpoch);
        }
        self.handles
            .locks()
            .flock(h.branch_id, h.inode_id, h.id, kind, nonblocking)
    }

    fn getlk(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        req: PosixLockRange,
    ) -> FsResult<Option<PosixLockRange>> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let h = self.handles.get_for_session(handle_id, ws.id, sess.id)?;
        if self.current_epoch(ws)? != h.branch_epoch {
            return Err(FsError::StaleEpoch);
        }
        self.handles.locks().getlk(h.branch_id, h.inode_id, req)
    }

    fn setlk(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        req: PosixLockRange,
    ) -> FsResult<()> {
        let cap = match req.kind {
            AdvisoryLockKind::Exclusive => RequiredCap::Write,
            AdvisoryLockKind::Shared | AdvisoryLockKind::Unlock => RequiredCap::Read,
        };
        self.authorize(ws, sess, cap)?;
        let h = self.handles.get_for_session(handle_id, ws.id, sess.id)?;
        if self.current_epoch(ws)? != h.branch_epoch {
            return Err(FsError::StaleEpoch);
        }
        self.handles
            .locks()
            .setlk(h.branch_id, h.inode_id, h.id, req)
    }
    fn stat_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<FileStat> {
        self.stat_inode(ws, sess, ino)
    }
    fn lookup_child(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<InodeId> {
        self.lookup_child(ws, sess, parent, name)
    }
    fn readdir_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        dir_ino: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.readdir_inode(ws, sess, dir_ino, cookie, limit)
    }
    fn mkdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.mkdir_in_dir(ws, sess, parent, name, mode, now_ns)
    }
    fn create_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.create_in_dir(ws, sess, parent, name, mode, now_ns)
    }
    fn symlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        target: &str,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.symlink_in_dir(ws, sess, parent, name, target, now_ns)
    }
    fn readlink_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<String> {
        self.readlink_inode(ws, sess, ino)
    }
    fn unlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        self.unlink_in_dir(ws, sess, parent, name)
    }
    fn rmdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        self.rmdir_in_dir(ws, sess, parent, name)
    }
    fn rename_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> FsResult<()> {
        self.rename_in_dir(ws, sess, src_parent, src_name, dst_parent, dst_name)
    }
    fn setattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        attr: SetAttr,
        size: Option<u64>,
        now_ns: u64,
    ) -> FsResult<FileStat> {
        self.setattr_inode(ws, sess, ino, attr, size, now_ns)
    }
    fn open_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        flags: OpenFlags,
        now_ns: u64,
    ) -> FsResult<OpenHandle> {
        self.open_inode(ws, sess, ino, flags, now_ns)
    }
    fn fsync_dir_inode(&self, ws: &Workspace, sess: &Session, dir_ino: InodeId) -> FsResult<()> {
        self.fsync_dir_inode(ws, sess, dir_ino)
    }
    fn link_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        new_parent: InodeId,
        new_name: &str,
    ) -> FsResult<FileStat> {
        self.link_in_dir(ws, sess, ino, new_parent, new_name)
    }
}
