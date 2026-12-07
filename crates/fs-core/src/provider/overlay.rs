use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use crate::cache::DirtyBufferManager;
use crate::error::{FsError, FsResult};
use crate::io::{HandleFastPath, HandleRegistry, OpenHandle};
use crate::isolation::{
    CapabilityRegistry, DualTrackQuota, Namespace, RequiredCap, Session, Workspace,
};
use crate::layout::{FileLayoutEngine, OverlayCopyUpMode};
use crate::provider::batch::BatchOp;
use crate::provider::lower::FrozenLower;
use crate::provider::{FilesystemProvider, SetAttr};
use crate::traits::{CommitOutcome, MetaOp, MutationPlan, ReadCheck, SharedMetadataStore};
use crate::transaction::TxgCoordinator;
use crate::types::{
    AdvisoryLockKind, BranchEpoch, BranchId, ContentRevision, Dentry, DurabilityMode, FallocateMode,
    FileStat, Generation, HandleId, InodeId, InodeMeta, LowerExtentRef, MAX_NLINK, NodeKind,
    OVERLAY_LOWER_INO_BASE, OpenFlags, PosixLockRange, ROOT_INODE_ID, ReaddirCookie, ReaddirPage,
    ReserveClass, SeekWhence, SessionId, WorkspaceId, XattrLimits, XattrSetFlags,
};

const MAX_SYMLINK_DEPTH: usize = 40;

/// P0 Frozen-Lower Overlay Provider (`ADR-0002`, `ADR-0013`, Baseline v0.3 ADR-054):
/// layers a writable `Managed` upper `Branch` over an immutable `FrozenLower`, supporting
/// `Whiteout`, `Opaque Directory`, `Metadata Copy-up`, core `Extent Copy-up`, `Full Copy-up`
/// fallback, and stable overlay inode identity across copy-up.
pub struct OverlayProvider {
    meta: SharedMetadataStore,
    txg: Arc<TxgCoordinator>,
    layout: Arc<FileLayoutEngine>,
    fast_path: Arc<HandleFastPath>,
    dirty: Arc<DirtyBufferManager>,
    caps: Arc<CapabilityRegistry>,
    quota: Arc<DualTrackQuota>,
    handles: Arc<HandleRegistry>,
    lower: Arc<dyn FrozenLower>,
    copy_up_mode: OverlayCopyUpMode,
    lower_parents: RwLock<HashMap<InodeId, (InodeId, String)>>,
}

impl OverlayProvider {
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
        lower: Arc<dyn FrozenLower>,
        copy_up_mode: OverlayCopyUpMode,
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
            lower,
            copy_up_mode,
            lower_parents: RwLock::new(HashMap::new()),
        }
    }

    pub fn lower(&self) -> &Arc<dyn FrozenLower> {
        &self.lower
    }

    pub fn copy_up_mode(&self) -> OverlayCopyUpMode {
        self.copy_up_mode
    }

    pub fn fast_path(&self) -> &Arc<HandleFastPath> {
        &self.fast_path
    }

    fn to_overlay_ino(&self, lower_ino: InodeId) -> InodeId {
        if lower_ino == self.lower.root_inode() {
            ROOT_INODE_ID
        } else {
            InodeId(OVERLAY_LOWER_INO_BASE | lower_ino.0)
        }
    }

    fn to_lower_ino(&self, overlay_ino: InodeId) -> Option<InodeId> {
        if overlay_ino == ROOT_INODE_ID {
            Some(self.lower.root_inode())
        } else if (overlay_ino.0 & OVERLAY_LOWER_INO_BASE) != 0 {
            Some(InodeId(overlay_ino.0 & !OVERLAY_LOWER_INO_BASE))
        } else {
            None
        }
    }

    fn authorize(&self, ws: &Workspace, sess: &Session, req: RequiredCap) -> FsResult<()> {
        Namespace::check_session_workspace(ws, sess)?;
        self.caps.check(ws.id, sess.id, &ws.capabilities, req)
    }

    fn current_epoch(&self, ws: &Workspace) -> FsResult<BranchEpoch> {
        Ok(self
            .meta
            .get_branch(ws.branch_id)?
            .ok_or(FsError::NotFound)?
            .epoch)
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

    fn effective_size(&self, branch_id: BranchId, meta: &InodeMeta) -> u64 {
        self.dirty
            .get_state(branch_id, meta.id)
            .map(|d| d.effective_size(meta.size))
            .unwrap_or(meta.size)
    }

    fn synthesize_from_lower(&self, overlay_ino: InodeId, lower_ino: InodeId) -> FsResult<InodeMeta> {
        let lm = self.lower.stat(lower_ino)?;
        let mut m = InodeMeta {
            id: overlay_ino,
            gen: Generation(1),
            kind: lm.kind,
            mode: lm.mode,
            uid: lm.uid,
            gid: lm.gid,
            size: lm.size,
            nlink: 1,
            content_rev: ContentRevision(1),
            attr_rev: 1,
            atime_ns: lm.atime_ns,
            mtime_ns: lm.mtime_ns,
            ctime_ns: lm.ctime_ns,
            inline_data: None,
            extents: Vec::new(),
            symlink_target: lm.symlink_target,
            lower_extents: Vec::new(),
            overlay_whiteout: false,
            overlay_opaque: false,
            overlay_lower_ino: Some(lower_ino),
            xattrs: {
                let mut map = std::collections::BTreeMap::new();
                if let Ok(keys) = self.lower.listxattr(lower_ino) {
                    for k in keys {
                        if let Ok(v) = self.lower.getxattr(lower_ino, &k) {
                            map.insert(k, v);
                        }
                    }
                }
                map
            },
        };
        if lm.kind == NodeKind::File && lm.size > 0 {
            m.lower_extents.push(LowerExtentRef {
                logical_offset: 0,
                lower_inode: lower_ino,
                lower_offset: 0,
                len: lm.size,
            });
        }
        Ok(m)
    }

    fn get_merged_inode(&self, branch_id: BranchId, ino: InodeId) -> FsResult<(InodeMeta, bool)> {
        if let Some(m) = self.meta.get_inode(branch_id, ino)? {
            if m.overlay_whiteout {
                return Err(FsError::NotFound);
            }
            return Ok((m, true));
        }
        if let Some(l_ino) = self.to_lower_ino(ino) {
            let m = self.synthesize_from_lower(ino, l_ino)?;
            return Ok((m, false));
        }
        Err(FsError::NotFound)
    }

    fn is_dir_opaque(&self, branch_id: BranchId, dir_ino: InodeId) -> FsResult<bool> {
        Ok(self
            .meta
            .get_inode(branch_id, dir_ino)?
            .map(|m| m.overlay_opaque)
            .unwrap_or(false))
    }

    fn lookup_child_raw(&self, branch_id: BranchId, parent: InodeId, name: &str) -> FsResult<InodeId> {
        if let Some(child_ino) = self.meta.lookup_dentry(branch_id, parent, name)? {
            if let Some(m) = self.meta.get_inode(branch_id, child_ino)? {
                if m.overlay_whiteout {
                    return Err(FsError::NotFound);
                }
                return Ok(child_ino);
            }
            return Err(FsError::NotFound);
        }
        if self.is_dir_opaque(branch_id, parent)? {
            return Err(FsError::NotFound);
        }
        if let Some(l_parent) = self.to_lower_ino(parent) {
            if let Some(l_child) = self.lower.lookup(l_parent, name)? {
                let child_overlay = self.to_overlay_ino(l_child);
                self.lower_parents
                    .write()
                    .insert(child_overlay, (parent, name.to_string()));
                return Ok(child_overlay);
            }
        }
        Err(FsError::NotFound)
    }

    fn find_lower_parent(&self, target_overlay: InodeId) -> Option<(InodeId, String)> {
        if let Some(cached) = self.lower_parents.read().get(&target_overlay).cloned() {
            return Some(cached);
        }
        let target_lower = self.to_lower_ino(target_overlay)?;
        let root_lower = self.lower.root_inode();
        if target_lower == root_lower {
            return None;
        }
        let mut queue = VecDeque::new();
        queue.push_back(root_lower);
        let mut discovered = HashMap::new();
        while let Some(dir_l) = queue.pop_front() {
            let Ok(entries) = self.lower.readdir(dir_l) else {
                continue;
            };
            let parent_ov = self.to_overlay_ino(dir_l);
            for d in entries {
                let child_ov = self.to_overlay_ino(d.inode_id);
                discovered.insert(child_ov, (parent_ov, d.name.clone()));
                if d.inode_id == target_lower {
                    self.lower_parents.write().extend(discovered);
                    return Some((parent_ov, d.name));
                }
                if let Ok(st) = self.lower.stat(d.inode_id) {
                    if st.kind == NodeKind::Dir {
                        queue.push_back(d.inode_id);
                    }
                }
            }
        }
        self.lower_parents.write().extend(discovered);
        None
    }

    fn ensure_upper_inode(
        &self,
        ws: &Workspace,
        ino: InodeId,
        now_ns: u64,
    ) -> FsResult<InodeMeta> {
        if let Some(m) = self.meta.get_inode(ws.branch_id, ino)? {
            if m.overlay_whiteout {
                return Err(FsError::NotFound);
            }
            return Ok(m);
        }
        let _l_ino = self.to_lower_ino(ino).ok_or(FsError::NotFound)?;
        let mut chain: Vec<(InodeId, InodeId, String)> = Vec::new();
        let mut cur = ino;
        while cur != ROOT_INODE_ID {
            if let Some(m) = self.meta.get_inode(ws.branch_id, cur)? {
                if m.overlay_whiteout {
                    return Err(FsError::NotFound);
                }
                break;
            }
            let (p, name) = self.find_lower_parent(cur).ok_or(FsError::NotFound)?;
            chain.push((p, cur, name));
            cur = p;
        }

        let epoch = self.current_epoch(ws)?;
        let mut checks = vec![ReadCheck::BranchEpochMatches(ws.branch_id, epoch)];
        let mut ops = Vec::new();
        let mut created_meta = None;

        for (parent, node_ino, name) in chain.into_iter().rev() {
            let l_id = self.to_lower_ino(node_ino).ok_or(FsError::NotFound)?;
            let mut m = self.synthesize_from_lower(node_ino, l_id)?;
            m.mtime_ns = m.mtime_ns.max(now_ns);
            checks.push(ReadCheck::DentryAbsent(parent, name.clone()));
            ops.push(MetaOp::PutInode(m.clone()));
            ops.push(MetaOp::PutDentry {
                parent,
                name,
                target: node_ino,
            });
            if node_ino == ino {
                created_meta = Some(m);
            }
        }

        if !ops.is_empty() {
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

        match created_meta {
            Some(m) => Ok(m),
            None => self
                .meta
                .get_inode(ws.branch_id, ino)?
                .ok_or(FsError::NotFound),
        }
    }

    fn resolve_overlay_inode(
        &self,
        ws: &Workspace,
        path: &str,
        follow_last_symlink: bool,
    ) -> FsResult<InodeId> {
        let mut queue: VecDeque<String> = path
            .split('/')
            .filter(|c| !c.is_empty() && *c != ".")
            .map(str::to_string)
            .collect();
        let mut stack: Vec<InodeId> = vec![ws.namespace.root_inode];
        let mut depth = 0usize;

        while let Some(comp) = queue.pop_front() {
            if comp.is_empty() || comp == "." {
                continue;
            }
            if comp == ".." {
                if stack.len() <= 1 {
                    return Err(FsError::NamespaceEscape(format!(
                        "path {:?} escapes namespace root",
                        path
                    )));
                }
                stack.pop();
                continue;
            }

            let parent = *stack.last().unwrap();
            let target = self.lookup_child_raw(ws.branch_id, parent, &comp)?;
            let (node, _) = self.get_merged_inode(ws.branch_id, target)?;
            let is_last = queue.is_empty();

            if node.kind == NodeKind::Symlink && (!is_last || follow_last_symlink) {
                depth += 1;
                if depth > MAX_SYMLINK_DEPTH {
                    return Err(FsError::InvalidArgument("symlink loop detected".into()));
                }
                let sym = node
                    .symlink_target
                    .ok_or_else(|| FsError::CorruptionDetected("symlink missing target".into()))?;
                if sym.is_empty() || sym.contains('\0') {
                    return Err(FsError::InvalidArgument("invalid symlink target".into()));
                }
                if sym.starts_with('/') {
                    stack.truncate(1);
                }
                let sym_parts: Vec<&str> = sym
                    .split('/')
                    .filter(|c| !c.is_empty() && *c != ".")
                    .collect();
                for part in sym_parts.into_iter().rev() {
                    queue.push_front(part.to_string());
                }
                continue;
            }

            if !is_last && node.kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            stack.push(target);
        }

        Ok(*stack.last().unwrap())
    }

    fn resolve_overlay_parent(&self, ws: &Workspace, path: &str) -> FsResult<(InodeId, String)> {
        let trimmed = path.trim_end_matches('/');
        if trimmed.is_empty() || trimmed == "/" {
            return Err(FsError::InvalidArgument("root path has no parent".into()));
        }
        let (parent_str, leaf) = match trimmed.rsplit_once('/') {
            Some((p, l)) => (if p.is_empty() { "/" } else { p }, l),
            None => ("/", trimmed),
        };
        if leaf.is_empty() || leaf == "." || leaf == ".." {
            if leaf == ".." {
                let _ = self.resolve_overlay_inode(ws, trimmed, false)?;
            }
            return Err(FsError::InvalidArgument(format!(
                "invalid target leaf name {:?}",
                leaf
            )));
        }
        let parent_id = self.resolve_overlay_inode(ws, parent_str, true)?;
        let (parent_meta, _) = self.get_merged_inode(ws.branch_id, parent_id)?;
        if parent_meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok((parent_id, leaf.to_string()))
    }

    fn validate_merged_name(
        &self,
        ws: &Workspace,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        ws.namespace.validate_name_syntax(name)?;
        if ws.namespace.portability == crate::profile::PortabilityProfile::Portable {
            let lower_name = name.to_ascii_lowercase();
            let merged = self.collect_merged_readdir(ws.branch_id, parent)?;
            for entry in merged {
                if entry.name != name && entry.name.to_ascii_lowercase() == lower_name {
                    return Err(FsError::PortabilityViolation(format!(
                        "portable profile detected case-insensitive collision between {:?} and {:?}",
                        name, entry.name
                    )));
                }
            }
        }
        Ok(())
    }

    fn collect_merged_readdir(&self, branch_id: BranchId, dir_ino: InodeId) -> FsResult<Vec<Dentry>> {
        let (dir_meta, _) = self.get_merged_inode(branch_id, dir_ino)?;
        if dir_meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }

        let mut merged: BTreeMap<String, InodeId> = BTreeMap::new();
        let mut hidden: BTreeSet<String> = BTreeSet::new();

        if self.meta.get_inode(branch_id, dir_ino)?.is_some() {
            let mut cookie: Option<ReaddirCookie> = None;
            loop {
                let page = self.meta.readdir(branch_id, dir_ino, cookie.as_ref(), 1024)?;
                for d in page.entries {
                    if let Some(m) = self.meta.get_inode(branch_id, d.inode_id)? {
                        if m.overlay_whiteout {
                            hidden.insert(d.name);
                        } else {
                            merged.insert(d.name, d.inode_id);
                        }
                    }
                }
                match page.next_cookie {
                    Some(c) => cookie = Some(c),
                    None => break,
                }
            }
        }

        if !dir_meta.overlay_opaque {
            if let Some(l_dir) = self.to_lower_ino(dir_ino) {
                for d in self.lower.readdir(l_dir)? {
                    if !hidden.contains(&d.name) && !merged.contains_key(&d.name) {
                        let ov = self.to_overlay_ino(d.inode_id);
                        self.lower_parents
                            .write()
                            .insert(ov, (dir_ino, d.name.clone()));
                        merged.insert(d.name, ov);
                    }
                }
            }
        }

        Ok(merged
            .into_iter()
            .map(|(name, inode_id)| Dentry { name, inode_id })
            .collect())
    }

    fn lower_has_child(&self, branch_id: BranchId, parent: InodeId, name: &str) -> FsResult<bool> {
        if self.is_dir_opaque(branch_id, parent)? {
            return Ok(false);
        }
        if let Some(l_parent) = self.to_lower_ino(parent) {
            return Ok(self.lower.lookup(l_parent, name)?.is_some());
        }
        Ok(false)
    }

    fn create_entry_in_dir(
        &self,
        ws: &Workspace,
        parent: InodeId,
        name: &str,
        kind: NodeKind,
        mode: u32,
        symlink_target: Option<String>,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        if self.lookup_child_raw(ws.branch_id, parent, name).is_ok() {
            return Err(FsError::AlreadyExists);
        }
        self.validate_merged_name(ws, parent, name)?;
        let _ = self.ensure_upper_inode(ws, parent, now_ns)?;

        let byte_delta = symlink_target.as_ref().map(|s| s.len() as i64).unwrap_or(0);
        self.quota.check_and_adjust_logical(ws.id, byte_delta, 1)?;

        let epoch = self.current_epoch(ws)?;
        let new_id = InodeId(self.meta.allocate_ids(1)?);
        let existing_upper = self.meta.lookup_dentry(ws.branch_id, parent, name)?;
        let had_lower_entry = self.lower_has_child(ws.branch_id, parent, name)?;

        let mut meta = match kind {
            NodeKind::Dir => InodeMeta::new_dir(new_id, Generation(1), mode, now_ns),
            NodeKind::File => InodeMeta::new_file(new_id, Generation(1), mode, now_ns),
            NodeKind::Symlink => {
                InodeMeta::new_symlink(new_id, Generation(1), symlink_target.unwrap_or_default(), now_ns)
            }
        };
        if kind == NodeKind::Dir && (existing_upper.is_some() || had_lower_entry) {
            meta.overlay_opaque = true;
        }

        let mut checks = vec![ReadCheck::BranchEpochMatches(ws.branch_id, epoch)];
        let mut ops = Vec::new();
        if let Some(old_wh) = existing_upper {
            checks.push(ReadCheck::DentryExists(parent, name.to_string(), old_wh));
            ops.push(MetaOp::DeleteInode(old_wh));
        } else {
            checks.push(ReadCheck::DentryAbsent(parent, name.to_string()));
        }
        ops.push(MetaOp::PutInode(meta));
        ops.push(MetaOp::PutDentry {
            parent,
            name: name.to_string(),
            target: new_id,
        });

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
            let _ = self.quota.check_and_adjust_logical(ws.id, -byte_delta, -1);
        }
        res?;
        Ok(new_id)
    }

    fn materialize_lower_dir_tree_for_rename(
        &self,
        ws: &Workspace,
        dir_ino: InodeId,
        now_ns: u64,
    ) -> FsResult<()> {
        let mut stack = vec![dir_ino];
        while let Some(cur_dir) = stack.pop() {
            let _ = self.ensure_upper_inode(ws, cur_dir, now_ns)?;
            let entries = self.collect_merged_readdir(ws.branch_id, cur_dir)?;
            let mut cur_meta = self
                .meta
                .get_inode(ws.branch_id, cur_dir)?
                .ok_or(FsError::NotFound)?;
            if !cur_meta.overlay_opaque {
                cur_meta.overlay_opaque = true;
                let epoch = self.current_epoch(ws)?;
                let checks = vec![
                    ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
                    ReadCheck::InodeExists(cur_dir, Some(cur_meta.gen)),
                ];
                let ops = vec![MetaOp::PutInode(cur_meta)];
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
            for entry in entries {
                let child_meta = self.ensure_upper_inode(ws, entry.inode_id, now_ns)?;
                if child_meta.kind == NodeKind::Dir {
                    stack.push(entry.inode_id);
                }
            }
        }
        Ok(())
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
}

impl FilesystemProvider for OverlayProvider {
    fn fast_path(&self) -> &Arc<HandleFastPath> {
        &self.fast_path
    }

    fn lookup(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.resolve_overlay_inode(ws, path, true)
    }

    fn stat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = self.resolve_overlay_inode(ws, path, true)?;
        self.stat_inode(ws, sess, ino)
    }

    fn lstat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = self.resolve_overlay_inode(ws, path, false)?;
        self.stat_inode(ws, sess, ino)
    }

    fn readdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let dir_ino = self.resolve_overlay_inode(ws, path, true)?;
        self.readdir_inode(ws, sess, dir_ino, cookie, limit)
    }

    fn mkdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let (parent, name) = self.resolve_overlay_parent(ws, path)?;
        self.mkdir_in_dir(ws, sess, parent, &name, mode, now_ns)
    }

    fn create_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let (parent, name) = self.resolve_overlay_parent(ws, path)?;
        self.create_in_dir(ws, sess, parent, &name, mode, now_ns)
    }

    fn symlink(
        &self,
        ws: &Workspace,
        sess: &Session,
        link_path: &str,
        target: &str,
        now_ns: u64,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        let (parent, name) = self.resolve_overlay_parent(ws, link_path)?;
        self.symlink_in_dir(ws, sess, parent, &name, target, now_ns)
    }

    fn readlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<String> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = self.resolve_overlay_inode(ws, path, false)?;
        self.readlink_inode(ws, sess, ino)
    }

    fn link(
        &self,
        ws: &Workspace,
        sess: &Session,
        existing_path: &str,
        new_path: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Create)?;
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = self.resolve_overlay_inode(ws, existing_path, false)?;
        let (new_parent, new_name) = self.resolve_overlay_parent(ws, new_path)?;
        self.link_in_dir(ws, sess, ino, new_parent, &new_name)?;
        Ok(())
    }

    fn unlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Delete)?;
        let (parent, name) = self.resolve_overlay_parent(ws, path)?;
        self.unlink_in_dir(ws, sess, parent, &name)
    }

    fn rmdir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Delete)?;
        let (parent, name) = self.resolve_overlay_parent(ws, path)?;
        self.rmdir_in_dir(ws, sess, parent, &name)
    }

    fn rename(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_path: &str,
        dst_path: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let (src_parent, src_name) = self.resolve_overlay_parent(ws, src_path)?;
        let (dst_parent, dst_name) = self.resolve_overlay_parent(ws, dst_path)?;
        self.rename_in_dir(ws, sess, src_parent, &src_name, dst_parent, &dst_name)
    }

    fn truncate(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        new_size: u64,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = self.resolve_overlay_inode(ws, path, true)?;
        let _ = self.setattr_inode(ws, sess, ino, SetAttr::default(), Some(new_size), now_ns)?;
        Ok(())
    }

    fn set_attr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        attr: SetAttr,
        now_ns: u64,
    ) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let ino = self.resolve_overlay_inode(ws, path, true)?;
        self.setattr_inode(ws, sess, ino, attr, None, now_ns)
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
        Namespace::check_session_workspace(ws, sess)?;
        if flags.read {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Read)?;
        }
        if flags.write || flags.truncate {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Write)?;
        }
        let ino = match self.resolve_overlay_inode(ws, path, true) {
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

    fn close(&self, handle_id: HandleId, now_ns: u64) -> FsResult<()> {
        self.close_inner(handle_id, None, now_ns)
    }

    fn close_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        now_ns: u64,
    ) -> FsResult<()> {
        Namespace::check_session_workspace(ws, sess)?;
        self.close_inner(handle_id, Some((ws.id, sess.id)), now_ns)
    }

    fn fsync_dir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let dir_ino = self.resolve_overlay_inode(ws, path, true)?;
        self.fsync_dir_inode(ws, sess, dir_ino)
    }

    fn read_file(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<Bytes> {
        let h = self.open(ws, sess, path, OpenFlags::read_only(), 0o644, 0)?;
        let st = self.fast_path.stat_scoped(ws.id, sess.id, h.id)?;
        let data = self
            .fast_path
            .read_at_scoped(ws.id, sess.id, h.id, 0, st.size as usize);
        let _ = self.close_scoped(ws, sess, h.id, 0);
        data
    }

    fn write_file(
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

    fn apply_batch(
        &self,
        ws: &Workspace,
        sess: &Session,
        ops: Vec<BatchOp>,
        now_ns: u64,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        if ops.is_empty() {
            return Ok(());
        }

        // Pre-check permissions required by individual batch ops.
        for op in &ops {
            match op {
                BatchOp::WriteFile { .. } | BatchOp::CreateDir { .. } => {
                    self.caps
                        .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Create)?;
                }
                BatchOp::Unlink { .. } => {
                    self.caps
                        .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Delete)?;
                }
                _ => {}
            }
        }

        // Materialize referenced targets and stage into an atomic virtual transaction overlay
        // so ANY sub-operation failure rolls back with zero visible upper mutations (INV-030).
        let mut staged_inodes: HashMap<InodeId, Option<InodeMeta>> = HashMap::new();
        let mut staged_dentries: HashMap<(InodeId, String), Option<InodeId>> = HashMap::new();
        let mut staged_contents: HashMap<InodeId, Vec<u8>> = HashMap::new();
        let checks: Vec<ReadCheck> = vec![ReadCheck::BranchEpochMatches(
            ws.branch_id,
            self.current_epoch(ws)?,
        )];
        let epoch = self.current_epoch(ws)?;
        let mut logical_delta: i64 = 0;
        let mut inode_delta: i64 = 0;

        let lookup_staged_child = |parent: InodeId,
                                   name: &str,
                                   s_inodes: &HashMap<InodeId, Option<InodeMeta>>,
                                   s_dentries: &HashMap<(InodeId, String), Option<InodeId>>|
         -> FsResult<InodeId> {
            if let Some(v) = s_dentries.get(&(parent, name.to_string())) {
                return match v {
                    Some(id) => {
                        if let Some(Some(m)) = s_inodes.get(id) {
                            if m.overlay_whiteout {
                                return Err(FsError::NotFound);
                            }
                        }
                        Ok(*id)
                    }
                    None => Err(FsError::NotFound),
                };
            }
            self.lookup_child_raw(ws.branch_id, parent, name)
        };

        let get_staged_ino = |id: InodeId,
                              s_inodes: &HashMap<InodeId, Option<InodeMeta>>|
         -> FsResult<Option<InodeMeta>> {
            if let Some(v) = s_inodes.get(&id) {
                return Ok(v.clone());
            }
            match self.get_merged_inode(ws.branch_id, id) {
                Ok((m, _)) => Ok(Some(m)),
                Err(FsError::NotFound) => Ok(None),
                Err(e) => Err(e),
            }
        };

        let resolve_staged_inode = |path: &str,
                                    follow_last: bool,
                                    s_inodes: &HashMap<InodeId, Option<InodeMeta>>,
                                    s_dentries: &HashMap<(InodeId, String), Option<InodeId>>|
         -> FsResult<InodeId> {
            let mut queue: VecDeque<String> = path
                .split('/')
                .filter(|c| !c.is_empty() && *c != ".")
                .map(str::to_string)
                .collect();
            let mut stack: Vec<InodeId> = vec![ws.namespace.root_inode];
            let mut depth = 0usize;
            while let Some(comp) = queue.pop_front() {
                if comp.is_empty() || comp == "." {
                    continue;
                }
                if comp == ".." {
                    if stack.len() <= 1 {
                        return Err(FsError::NamespaceEscape(format!(
                            "path {:?} escapes namespace root",
                            path
                        )));
                    }
                    stack.pop();
                    continue;
                }
                let parent = *stack.last().unwrap();
                let target = lookup_staged_child(parent, &comp, s_inodes, s_dentries)?;
                let node = get_staged_ino(target, s_inodes)?.ok_or(FsError::NotFound)?;
                let is_last = queue.is_empty();
                if node.kind == NodeKind::Symlink && (!is_last || follow_last) {
                    depth += 1;
                    if depth > MAX_SYMLINK_DEPTH {
                        return Err(FsError::InvalidArgument("symlink loop detected".into()));
                    }
                    let sym = node.symlink_target.ok_or_else(|| {
                        FsError::CorruptionDetected("symlink missing target".into())
                    })?;
                    if sym.starts_with('/') {
                        stack.truncate(1);
                    }
                    for part in sym
                        .split('/')
                        .filter(|c| !c.is_empty() && *c != ".")
                        .rev()
                    {
                        queue.push_front(part.to_string());
                    }
                    continue;
                }
                if !is_last && node.kind != NodeKind::Dir {
                    return Err(FsError::NotADirectory);
                }
                stack.push(target);
            }
            Ok(*stack.last().unwrap())
        };

        let resolve_staged_parent = |path: &str,
                                     s_inodes: &HashMap<InodeId, Option<InodeMeta>>,
                                     s_dentries: &HashMap<(InodeId, String), Option<InodeId>>|
         -> FsResult<(InodeId, String)> {
            let trimmed = path.trim_end_matches('/');
            if trimmed.is_empty() || trimmed == "/" {
                return Err(FsError::InvalidArgument("root path has no parent".into()));
            }
            let (parent_str, leaf) = match trimmed.rsplit_once('/') {
                Some((p, l)) => (if p.is_empty() { "/" } else { p }, l),
                None => ("/", trimmed),
            };
            if leaf.is_empty() || leaf == "." || leaf == ".." {
                return Err(FsError::InvalidArgument(format!(
                    "invalid target leaf name {:?}",
                    leaf
                )));
            }
            let p_id = resolve_staged_inode(parent_str, true, s_inodes, s_dentries)?;
            let p_meta = get_staged_ino(p_id, s_inodes)?.ok_or(FsError::NotFound)?;
            if p_meta.kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            Ok((p_id, leaf.to_string()))
        };

        for op in ops {
            match op {
                BatchOp::CreateDir { path, mode } => {
                    let (parent, name) =
                        resolve_staged_parent(&path, &staged_inodes, &staged_dentries)?;
                    self.validate_merged_name(ws, parent, &name)?;
                    if lookup_staged_child(parent, &name, &staged_inodes, &staged_dentries).is_ok()
                    {
                        return Err(FsError::AlreadyExists);
                    }
                    let id = InodeId(self.meta.allocate_ids(1)?);
                    let mut m = InodeMeta::new_dir(id, Generation(1), mode, now_ns);
                    if self.lower_has_child(ws.branch_id, parent, &name)? {
                        m.overlay_opaque = true;
                    }
                    staged_inodes.insert(id, Some(m));
                    staged_dentries.insert((parent, name), Some(id));
                    inode_delta += 1;
                }
                BatchOp::WriteFile { path, data } => {
                    let (parent, name) =
                        resolve_staged_parent(&path, &staged_inodes, &staged_dentries)?;
                    if let Ok(ino) =
                        lookup_staged_child(parent, &name, &staged_inodes, &staged_dentries)
                    {
                        let m = get_staged_ino(ino, &staged_inodes)?.ok_or(FsError::NotFound)?;
                        if m.kind != NodeKind::File {
                            return Err(FsError::IsADirectory);
                        }
                        let prev = staged_contents
                            .get(&ino)
                            .map(|c| c.len() as u64)
                            .unwrap_or_else(|| self.effective_size(ws.branch_id, &m));
                        logical_delta += data.len() as i64 - prev as i64;
                        staged_inodes.insert(ino, Some(m));
                        staged_contents.insert(ino, data);
                    } else {
                        self.validate_merged_name(ws, parent, &name)?;
                        let id = InodeId(self.meta.allocate_ids(1)?);
                        let m = InodeMeta::new_file(id, Generation(1), 0o644, now_ns);
                        logical_delta += data.len() as i64;
                        inode_delta += 1;
                        staged_inodes.insert(id, Some(m));
                        staged_dentries.insert((parent, name), Some(id));
                        staged_contents.insert(id, data);
                    }
                }
                BatchOp::PatchRange { path, offset, data } => {
                    let ino = resolve_staged_inode(&path, true, &staged_inodes, &staged_dentries)?;
                    let m = get_staged_ino(ino, &staged_inodes)?.ok_or(FsError::NotFound)?;
                    if m.kind != NodeKind::File {
                        return Err(FsError::IsADirectory);
                    }
                    let mut buf = if let Some(existing) = staged_contents.get(&ino) {
                        existing.clone()
                    } else {
                        let d = self.dirty.get_state(ws.branch_id, ino);
                        let eff = self.effective_size(ws.branch_id, &m);
                        self.layout
                            .read_with_dirty_and_lower(
                                &m,
                                Some(self.lower.as_ref()),
                                d.as_ref(),
                                0,
                                eff as usize,
                            )?
                            .to_vec()
                    };
                    let prev_len = buf.len() as u64;
                    let end = offset as usize + data.len();
                    if end > buf.len() {
                        buf.resize(end, 0);
                    }
                    buf[offset as usize..end].copy_from_slice(&data);
                    logical_delta += buf.len() as i64 - prev_len as i64;
                    staged_inodes.insert(ino, Some(m));
                    staged_contents.insert(ino, buf);
                }
                BatchOp::Truncate { path, new_size } => {
                    let ino = resolve_staged_inode(&path, true, &staged_inodes, &staged_dentries)?;
                    let m = get_staged_ino(ino, &staged_inodes)?.ok_or(FsError::NotFound)?;
                    if m.kind != NodeKind::File {
                        return Err(FsError::IsADirectory);
                    }
                    let mut buf = if let Some(existing) = staged_contents.get(&ino) {
                        existing.clone()
                    } else {
                        let d = self.dirty.get_state(ws.branch_id, ino);
                        let eff = self.effective_size(ws.branch_id, &m);
                        let read_len = eff.min(new_size) as usize;
                        self.layout
                            .read_with_dirty_and_lower(
                                &m,
                                Some(self.lower.as_ref()),
                                d.as_ref(),
                                0,
                                read_len,
                            )?
                            .to_vec()
                    };
                    let prev_len = staged_contents
                        .get(&ino)
                        .map(|c| c.len() as u64)
                        .unwrap_or_else(|| self.effective_size(ws.branch_id, &m));
                    buf.resize(new_size as usize, 0);
                    logical_delta += new_size as i64 - prev_len as i64;
                    staged_inodes.insert(ino, Some(m));
                    staged_contents.insert(ino, buf);
                }
                BatchOp::Unlink { path } => {
                    let (parent, name) =
                        resolve_staged_parent(&path, &staged_inodes, &staged_dentries)?;
                    let target =
                        lookup_staged_child(parent, &name, &staged_inodes, &staged_dentries)?;
                    let m = get_staged_ino(target, &staged_inodes)?.ok_or(FsError::NotFound)?;
                    if m.kind == NodeKind::Dir {
                        return Err(FsError::IsADirectory);
                    }
                    let eff = staged_contents
                        .get(&target)
                        .map(|c| c.len() as u64)
                        .unwrap_or_else(|| self.effective_size(ws.branch_id, &m));
                    logical_delta -= eff as i64;
                    inode_delta -= 1;
                    staged_contents.remove(&target);
                    if self.lower_has_child(ws.branch_id, parent, &name)? {
                        let wh = InodeId(self.meta.allocate_ids(1)?);
                        staged_inodes.insert(wh, Some(InodeMeta::new_whiteout(wh, now_ns)));
                        staged_dentries.insert((parent, name), Some(wh));
                        if self.meta.get_inode(ws.branch_id, target)?.is_some() {
                            staged_inodes.insert(target, None);
                        }
                    } else {
                        staged_dentries.insert((parent, name), None);
                        staged_inodes.insert(target, None);
                    }
                }
                BatchOp::Rename { src, dst } => {
                    let (sp, sn) = resolve_staged_parent(&src, &staged_inodes, &staged_dentries)?;
                    let (dp, dn) = resolve_staged_parent(&dst, &staged_inodes, &staged_dentries)?;
                    let src_ino = lookup_staged_child(sp, &sn, &staged_inodes, &staged_dentries)?;
                    let src_meta =
                        get_staged_ino(src_ino, &staged_inodes)?.ok_or(FsError::NotFound)?;
                    if src_meta.kind == NodeKind::Dir {
                        return Err(FsError::IsADirectory);
                    }
                    self.validate_merged_name(ws, dp, &dn)?;
                    staged_inodes.entry(src_ino).or_insert(Some(src_meta));
                    if self.lower_has_child(ws.branch_id, sp, &sn)? {
                        let wh = InodeId(self.meta.allocate_ids(1)?);
                        staged_inodes.insert(wh, Some(InodeMeta::new_whiteout(wh, now_ns)));
                        staged_dentries.insert((sp, sn), Some(wh));
                    } else {
                        staged_dentries.insert((sp, sn), None);
                    }
                    staged_dentries.insert((dp, dn), Some(src_ino));
                }
            }
        }

        if logical_delta > 0 || inode_delta > 0 {
            self.quota.check_and_adjust_logical(
                ws.id,
                logical_delta.max(0),
                inode_delta.max(0),
            )?;
        }

        // Ensure all touched pre-existing upper parents exist before atomic MutationPlan commit.
        let parent_ids: BTreeSet<InodeId> = staged_dentries.keys().map(|(p, _)| *p).collect();
        for p in parent_ids {
            if matches!(staged_inodes.get(&p), Some(Some(_))) {
                continue;
            }
            if let Err(e) = self.ensure_upper_inode(ws, p, now_ns) {
                if logical_delta > 0 || inode_delta > 0 {
                    let _ = self.quota.check_and_adjust_logical(
                        ws.id,
                        -logical_delta.max(0),
                        -inode_delta.max(0),
                    );
                }
                return Err(e);
            }
        }

        let active_rev = self.meta.active_revision(ws.branch_id)?;
        let mut staged_blobs: Vec<crate::traits::ObjectRecord> = Vec::new();
        let mut meta_ops = Vec::new();

        for (ino, content) in staged_contents {
            if let Some(Some(mut m)) = staged_inodes.remove(&ino) {
                for ext in m.extents.drain(..) {
                    meta_ops.push(MetaOp::MarkBlobRetired(ext.blob_id));
                }
                m.lower_extents.clear();
                m.size = content.len() as u64;
                m.content_rev = ContentRevision(m.content_rev.0 + 1);
                m.mtime_ns = now_ns;
                m.ctime_ns = now_ns;
                if content.len() <= self.layout.config().inline_threshold {
                    m.inline_data = Some(content);
                } else {
                    m.inline_data = None;
                    let chunk_sz = self.layout.config().chunk_size;
                    for (idx, chunk) in content.chunks(chunk_sz).enumerate() {
                        if let Err(e) = self
                            .quota
                            .reserve_exclusive_physical(ws.id, chunk.len() as u64)
                        {
                            for s in &staged_blobs {
                                self.quota.release_exclusive_physical(ws.id, s.size);
                            }
                            if logical_delta > 0 || inode_delta > 0 {
                                let _ = self.quota.check_and_adjust_logical(
                                    ws.id,
                                    -logical_delta.max(0),
                                    -inode_delta.max(0),
                                );
                            }
                            return Err(e);
                        }
                        let obj = self.txg.stage_blob(
                            chunk,
                            ReserveClass::UserWrite,
                            Some(ws.id.0),
                            active_rev,
                        )?;
                        let bid = obj.blob_id;
                        staged_blobs.push(obj);
                        m.extents.push(crate::types::ExtentEntry {
                            logical_offset: (idx * chunk_sz) as u64,
                            blob_id: bid,
                            blob_offset: 0,
                            len: chunk.len() as u64,
                        });
                    }
                }
                meta_ops.push(MetaOp::PutInode(m));
            }
        }
        for (ino, maybe_m) in staged_inodes {
            match maybe_m {
                Some(m) => meta_ops.push(MetaOp::PutInode(m)),
                None => meta_ops.push(MetaOp::DeleteInode(ino)),
            }
        }
        for ((parent, name), maybe_target) in staged_dentries {
            match maybe_target {
                Some(target) => meta_ops.push(MetaOp::PutDentry {
                    parent,
                    name,
                    target,
                }),
                None => meta_ops.push(MetaOp::DeleteDentry { parent, name }),
            }
        }

        let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &checks, &meta_ops);
        let res = self.txg.commit_txg(
            MutationPlan {
                op_id: self.txg.next_op_id(),
                payload_digest: digest,
                branch_id: ws.branch_id,
                expected_epoch: epoch,
                durability: self.txg.default_durability(),
                checks,
                ops: meta_ops,
            },
            staged_blobs.clone(),
        );
        match res {
            Ok(CommitOutcome::Committed { .. }) => {
                if logical_delta < 0 || inode_delta < 0 {
                    let _ = self.quota.check_and_adjust_logical(
                        ws.id,
                        if logical_delta < 0 { logical_delta } else { 0 },
                        if inode_delta < 0 { inode_delta } else { 0 },
                    );
                }
                Ok(())
            }
            Ok(CommitOutcome::Conflict { reason } | CommitOutcome::Aborted { reason }) => {
                for s in &staged_blobs {
                    self.quota.release_exclusive_physical(ws.id, s.size);
                }
                if logical_delta > 0 || inode_delta > 0 {
                    let _ = self.quota.check_and_adjust_logical(
                        ws.id,
                        -logical_delta.max(0),
                        -inode_delta.max(0),
                    );
                }
                Err(FsError::Conflict(reason))
            }
            Ok(CommitOutcome::Unknown { op_id }) => Err(FsError::UnknownOutcome(op_id)),
            Err(e) => {
                for s in &staged_blobs {
                    self.quota.release_exclusive_physical(ws.id, s.size);
                }
                if logical_delta > 0 || inode_delta > 0 {
                    let _ = self.quota.check_and_adjust_logical(
                        ws.id,
                        -logical_delta.max(0),
                        -inode_delta.max(0),
                    );
                }
                Err(e)
            }
        }
    }

    fn stat_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<FileStat> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let (meta, _) = self.get_merged_inode(ws.branch_id, ino)?;
        let mut st = FileStat::from(&meta);
        st.size = self.effective_size(ws.branch_id, &meta);
        Ok(st)
    }

    fn lookup_child(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<InodeId> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.lookup_child_raw(ws.branch_id, parent, name)
    }

    fn readdir_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        dir_ino: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let all = self.collect_merged_readdir(ws.branch_id, dir_ino)?;
        let max_items = if limit == 0 { usize::MAX } else { limit };
        let mut entries = Vec::new();
        let mut next_cookie = None;
        for d in all {
            if let Some(c) = cookie {
                if d.name <= c.0 {
                    continue;
                }
            }
            if entries.len() < max_items {
                entries.push(d);
            } else {
                next_cookie = entries.last().map(|x: &Dentry| ReaddirCookie(x.name.clone()));
                break;
            }
        }
        Ok(ReaddirPage {
            entries,
            next_cookie,
        })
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
        self.authorize(ws, sess, RequiredCap::Create)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.create_entry_in_dir(ws, parent, name, NodeKind::Dir, mode, None, now_ns)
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
        self.authorize(ws, sess, RequiredCap::Create)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.create_entry_in_dir(ws, parent, name, NodeKind::File, mode, None, now_ns)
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
        self.authorize(ws, sess, RequiredCap::Create)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        ws.namespace.validate_symlink_target(target)?;
        self.create_entry_in_dir(
            ws,
            parent,
            name,
            NodeKind::Symlink,
            0o777,
            Some(target.to_string()),
            now_ns,
        )
    }

    fn readlink_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<String> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let (meta, _) = self.get_merged_inode(ws.branch_id, ino)?;
        if meta.kind != NodeKind::Symlink {
            return Err(FsError::InvalidArgument("not a symlink".into()));
        }
        meta.symlink_target
            .ok_or_else(|| FsError::CorruptionDetected("symlink missing target".into()))
    }

    fn unlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Delete)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let target = self.lookup_child_raw(ws.branch_id, parent, name)?;
        let (mut meta, is_upper) = self.get_merged_inode(ws.branch_id, target)?;
        if meta.kind == NodeKind::Dir {
            return Err(FsError::IsADirectory);
        }
        let now_ns = crate::pool::now_unix_ns().max(meta.ctime_ns);
        let _ = self.ensure_upper_inode(ws, parent, now_ns)?;

        let epoch = self.current_epoch(ws)?;
        let need_whiteout = self.lower_has_child(ws.branch_id, parent, name)?;

        if meta.nlink > 1 {
            let expected_gen = meta.gen;
            meta.nlink -= 1;
            meta.ctime_ns = now_ns;
            meta.attr_rev += 1;

            let mut checks = vec![
                ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
                ReadCheck::InodeExists(target, Some(expected_gen)),
            ];
            if is_upper {
                checks.push(ReadCheck::DentryExists(parent, name.to_string(), target));
            }
            let mut ops = vec![MetaOp::PutInode(meta)];
            if need_whiteout {
                let wh_id = InodeId(self.meta.allocate_ids(1)?);
                ops.push(MetaOp::PutInode(InodeMeta::new_whiteout(wh_id, now_ns)));
                ops.push(MetaOp::PutDentry {
                    parent,
                    name: name.to_string(),
                    target: wh_id,
                });
            } else {
                ops.push(MetaOp::DeleteDentry {
                    parent,
                    name: name.to_string(),
                });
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
            return Ok(());
        }

        let keep_open = self.handles.has_open_handles(ws.branch_id, target);
        if keep_open {
            if !is_upper {
                // Materialize upper inode before detaching dentry so open handle keeps valid backing
                meta = self.ensure_upper_inode(ws, target, now_ns)?;
            }
            self.handles.mark_open_unlinked(ws.branch_id, target);
        }

        let mut checks = vec![ReadCheck::BranchEpochMatches(ws.branch_id, epoch)];
        if is_upper {
            checks.push(ReadCheck::DentryExists(parent, name.to_string(), target));
        }
        let mut ops = Vec::new();
        if need_whiteout {
            let wh_id = InodeId(self.meta.allocate_ids(1)?);
            ops.push(MetaOp::PutInode(InodeMeta::new_whiteout(wh_id, now_ns)));
            ops.push(MetaOp::PutDentry {
                parent,
                name: name.to_string(),
                target: wh_id,
            });
        } else {
            ops.push(MetaOp::DeleteDentry {
                parent,
                name: name.to_string(),
            });
        }
        let eff = self.effective_size(ws.branch_id, &meta);
        if keep_open {
            let expected_gen = meta.gen;
            meta.nlink = 0;
            meta.ctime_ns = now_ns;
            meta.attr_rev += 1;
            checks.push(ReadCheck::InodeExists(target, Some(expected_gen)));
            ops.push(MetaOp::PutInode(meta));
        } else if is_upper {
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

    fn rmdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Delete)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let target = self.lookup_child_raw(ws.branch_id, parent, name)?;
        let (meta, is_upper) = self.get_merged_inode(ws.branch_id, target)?;
        if meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let children = self.collect_merged_readdir(ws.branch_id, target)?;
        if !children.is_empty() {
            return Err(FsError::NotEmpty);
        }

        let _ = self.ensure_upper_inode(ws, parent, meta.ctime_ns)?;
        let epoch = self.current_epoch(ws)?;
        let need_whiteout = self.lower_has_child(ws.branch_id, parent, name)?;

        let mut checks = vec![ReadCheck::BranchEpochMatches(ws.branch_id, epoch)];
        let mut ops = Vec::new();
        if is_upper {
            checks.push(ReadCheck::DentryExists(parent, name.to_string(), target));
            // Clean up any internal whiteouts inside this upper directory
            let mut cookie: Option<ReaddirCookie> = None;
            loop {
                let page = self.meta.readdir(ws.branch_id, target, cookie.as_ref(), 1024)?;
                for d in page.entries {
                    ops.push(MetaOp::DeleteDentry {
                        parent: target,
                        name: d.name,
                    });
                    ops.push(MetaOp::DeleteInode(d.inode_id));
                }
                match page.next_cookie {
                    Some(c) => cookie = Some(c),
                    None => break,
                }
            }
            ops.push(MetaOp::DeleteInode(target));
        }

        if need_whiteout {
            let wh_id = InodeId(self.meta.allocate_ids(1)?);
            ops.push(MetaOp::PutInode(InodeMeta::new_whiteout(wh_id, meta.ctime_ns)));
            ops.push(MetaOp::PutDentry {
                parent,
                name: name.to_string(),
                target: wh_id,
            });
        } else {
            ops.push(MetaOp::DeleteDentry {
                parent,
                name: name.to_string(),
            });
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
        let _ = self.quota.check_and_adjust_logical(ws.id, 0, -1);
        Ok(())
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
        self.authorize(ws, sess, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let src_ino = self.lookup_child_raw(ws.branch_id, src_parent, src_name)?;
        if src_parent == dst_parent && src_name == dst_name {
            return Ok(());
        }
        self.validate_merged_name(ws, dst_parent, dst_name)?;

        let (src_meta, _) = self.get_merged_inode(ws.branch_id, src_ino)?;
        let _ = self.ensure_upper_inode(ws, src_parent, src_meta.ctime_ns)?;
        let _ = self.ensure_upper_inode(ws, dst_parent, src_meta.ctime_ns)?;
        if src_meta.kind == NodeKind::Dir {
            self.materialize_lower_dir_tree_for_rename(ws, src_ino, src_meta.ctime_ns)?;
        } else {
            let _ = self.ensure_upper_inode(ws, src_ino, src_meta.ctime_ns)?;
        }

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

        let mut ops = Vec::new();
        if self.lower_has_child(ws.branch_id, src_parent, src_name)? {
            let wh = InodeId(self.meta.allocate_ids(1)?);
            ops.push(MetaOp::PutInode(InodeMeta::new_whiteout(wh, src_meta.ctime_ns)));
            ops.push(MetaOp::PutDentry {
                parent: src_parent,
                name: src_name.to_string(),
                target: wh,
            });
        } else {
            ops.push(MetaOp::DeleteDentry {
                parent: src_parent,
                name: src_name.to_string(),
            });
        }

        let mut freed_bytes = 0u64;
        let mut freed_inodes = 0i64;
        if let Ok(dst_ino) = self.lookup_child_raw(ws.branch_id, dst_parent, dst_name) {
            if dst_ino == src_ino {
                return Ok(());
            }
            let (dst_meta, dst_upper) = self.get_merged_inode(ws.branch_id, dst_ino)?;
            if src_meta.kind == NodeKind::Dir && dst_meta.kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            if src_meta.kind != NodeKind::Dir && dst_meta.kind == NodeKind::Dir {
                return Err(FsError::IsADirectory);
            }
            if dst_meta.kind == NodeKind::Dir
                && !self.collect_merged_readdir(ws.branch_id, dst_ino)?.is_empty()
            {
                return Err(FsError::NotEmpty);
            }
            let now_ns = crate::pool::now_unix_ns().max(dst_meta.ctime_ns);
            if dst_upper {
                checks.push(ReadCheck::DentryExists(
                    dst_parent,
                    dst_name.to_string(),
                    dst_ino,
                ));
                if dst_meta.kind != NodeKind::Dir && dst_meta.nlink > 1 {
                    let mut updated_dst = dst_meta.clone();
                    updated_dst.nlink -= 1;
                    updated_dst.ctime_ns = now_ns;
                    updated_dst.attr_rev += 1;
                    checks.push(ReadCheck::InodeExists(dst_ino, Some(dst_meta.gen)));
                    ops.push(MetaOp::PutInode(updated_dst));
                } else {
                    let keep_open = self.handles.has_open_handles(ws.branch_id, dst_ino);
                    if keep_open {
                        self.handles.mark_open_unlinked(ws.branch_id, dst_ino);
                        let mut updated_dst = dst_meta.clone();
                        updated_dst.nlink = 0;
                        updated_dst.ctime_ns = now_ns;
                        updated_dst.attr_rev += 1;
                        checks.push(ReadCheck::InodeExists(dst_ino, Some(dst_meta.gen)));
                        ops.push(MetaOp::PutInode(updated_dst));
                    } else {
                        let _ = self.dirty.take_inode(ws.branch_id, dst_ino);
                        ops.push(MetaOp::DeleteInode(dst_ino));
                        for ext in &dst_meta.extents {
                            ops.push(MetaOp::MarkBlobRetired(ext.blob_id));
                        }
                        freed_bytes = self.effective_size(ws.branch_id, &dst_meta);
                        freed_inodes = 1;
                    }
                }
            } else if dst_meta.kind != NodeKind::Dir
                && self.handles.has_open_handles(ws.branch_id, dst_ino)
            {
                let mut copied_dst = self.ensure_upper_inode(ws, dst_ino, now_ns)?;
                copied_dst.nlink = 0;
                copied_dst.ctime_ns = now_ns;
                copied_dst.attr_rev += 1;
                checks.push(ReadCheck::InodeExists(dst_ino, Some(copied_dst.gen)));
                ops.push(MetaOp::PutInode(copied_dst));
                self.handles.mark_open_unlinked(ws.branch_id, dst_ino);
            } else {
                freed_bytes = self.effective_size(ws.branch_id, &dst_meta);
                freed_inodes = 1;
            }
        } else if let Some(wh_ino) = self
            .meta
            .lookup_dentry(ws.branch_id, dst_parent, dst_name)?
        {
            checks.push(ReadCheck::DentryExists(
                dst_parent,
                dst_name.to_string(),
                wh_ino,
            ));
            ops.push(MetaOp::DeleteInode(wh_ino));
        } else {
            checks.push(ReadCheck::DentryAbsent(dst_parent, dst_name.to_string()));
        }

        ops.push(MetaOp::PutDentry {
            parent: dst_parent,
            name: dst_name.to_string(),
            target: src_ino,
        });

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

    fn setattr_inode(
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
        // Metadata Copy-up (zero blob duplication) if only lower existed:
        let mut meta = self.ensure_upper_inode(ws, ino, now_ns)?;
        let epoch = self.current_epoch(ws)?;

        if let Some(new_size) = size {
            if meta.kind != NodeKind::File {
                return Err(FsError::IsADirectory);
            }
            let prev_size = self.effective_size(ws.branch_id, &meta);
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
            meta = self
                .meta
                .get_inode(ws.branch_id, ino)?
                .ok_or(FsError::NotFound)?;
        }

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
        st.size = self.effective_size(ws.branch_id, &meta);
        Ok(st)
    }

    fn open_inode(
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

        // Ensure fast_path knows this branch's FrozenLower for read-only lower reads & Extent Copy-up.
        self.fast_path
            .register_branch_lower(ws.branch_id, self.lower.clone(), self.copy_up_mode);

        let meta = if flags.write || flags.truncate {
            self.ensure_upper_inode(ws, ino, now_ns)?
        } else {
            self.get_merged_inode(ws.branch_id, ino)?.0
        };
        if meta.kind == NodeKind::Dir && flags.write {
            return Err(FsError::IsADirectory);
        }

        let epoch = self.current_epoch(ws)?;
        if flags.truncate && flags.write && meta.kind == NodeKind::File {
            let prev = self.effective_size(ws.branch_id, &meta);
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

    fn fsync_dir_inode(&self, ws: &Workspace, sess: &Session, dir_ino: InodeId) -> FsResult<()> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let (meta, _) = self.get_merged_inode(ws.branch_id, dir_ino)?;
        if meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        if self.txg.default_durability() == DurabilityMode::Durable {
            self.txg.fsync_barrier(ws.branch_id)?;
        }
        Ok(())
    }

    fn link_in_dir(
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

        let (parent_merged, _) = self.get_merged_inode(ws.branch_id, new_parent)?;
        if parent_merged.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        if self
            .lookup_child_raw(ws.branch_id, new_parent, new_name)
            .is_ok()
        {
            return Err(FsError::AlreadyExists);
        }
        self.validate_merged_name(ws, new_parent, new_name)?;

        let (src_merged, _) = self.get_merged_inode(ws.branch_id, ino)?;
        if src_merged.kind == NodeKind::Dir {
            return Err(FsError::PermissionDenied("cannot hardlink directory".into()));
        }
        if src_merged.nlink == 0 {
            return Err(FsError::NotFound);
        }
        if src_merged.nlink >= MAX_NLINK {
            return Err(FsError::TooManyLinks);
        }

        let now_ns = crate::pool::now_unix_ns().max(src_merged.ctime_ns);
        let _ = self.ensure_upper_inode(ws, new_parent, now_ns)?;
        // Metadata Copy-up preserves `Stable Overlay Inode` (`OVERLAY_LOWER_INO_BASE | lower_ino`)
        let mut meta = self.ensure_upper_inode(ws, ino, now_ns)?;
        if meta.kind == NodeKind::Dir {
            return Err(FsError::PermissionDenied("cannot hardlink directory".into()));
        }
        if meta.nlink == 0 {
            return Err(FsError::NotFound);
        }
        if meta.nlink >= MAX_NLINK {
            return Err(FsError::TooManyLinks);
        }

        let epoch = self.current_epoch(ws)?;
        let expected_gen = meta.gen;
        meta.nlink = meta.nlink.saturating_add(1);
        meta.ctime_ns = now_ns.max(meta.ctime_ns);
        meta.attr_rev += 1;

        let existing_upper = self.meta.lookup_dentry(ws.branch_id, new_parent, new_name)?;
        let mut checks = vec![
            ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
            ReadCheck::InodeExists(ino, Some(expected_gen)),
        ];
        let mut ops = Vec::new();
        if let Some(old_wh) = existing_upper {
            checks.push(ReadCheck::DentryExists(
                new_parent,
                new_name.to_string(),
                old_wh,
            ));
            ops.push(MetaOp::DeleteInode(old_wh));
        } else {
            checks.push(ReadCheck::DentryAbsent(new_parent, new_name.to_string()));
        }
        ops.push(MetaOp::PutInode(meta.clone()));
        ops.push(MetaOp::PutDentry {
            parent: new_parent,
            name: new_name.to_string(),
            target: ino,
        });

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
        st.size = self.effective_size(ws.branch_id, &meta);
        Ok(st)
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
        let ino = self.resolve_overlay_inode(ws, path, true)?;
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
        let mut meta = self.ensure_upper_inode(ws, ino, now_ns)?;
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
                meta = next_meta;
                let checks = vec![
                    ReadCheck::BranchEpochMatches(ws.branch_id, epoch),
                    ReadCheck::InodeExists(ino, Some(meta.gen)),
                ];
                let ops = vec![MetaOp::PutInode(meta)];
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
        let (meta, _) = self.get_merged_inode(ws.branch_id, ino)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        let dirty = self.dirty.get_state(ws.branch_id, ino);
        self.layout.lseek_hole(
            &meta,
            Some(self.lower.as_ref()),
            dirty.as_ref(),
            offset,
            whence,
        )
    }

    fn getxattr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        name: &str,
    ) -> FsResult<Vec<u8>> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = self.resolve_overlay_inode(ws, path, true)?;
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
        let ino = self.resolve_overlay_inode(ws, path, true)?;
        self.setxattr_inode(ws, sess, ino, name, value, flags, now_ns)
    }

    fn listxattr(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<Vec<String>> {
        self.authorize(ws, sess, RequiredCap::Read)?;
        let ino = self.resolve_overlay_inode(ws, path, true)?;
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
        let ino = self.resolve_overlay_inode(ws, path, true)?;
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
        let (meta, _) = self.get_merged_inode(ws.branch_id, ino)?;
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
        let mut meta = self.ensure_upper_inode(ws, ino, now_ns)?;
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
        let (meta, _) = self.get_merged_inode(ws.branch_id, ino)?;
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
        let mut meta = self.ensure_upper_inode(ws, ino, now_ns)?;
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
}
