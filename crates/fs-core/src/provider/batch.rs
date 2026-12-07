use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use crate::cache::DirtyBufferManager;
use crate::error::{FsError, FsResult};
use crate::isolation::{
    CapabilityRegistry, DualTrackQuota, RequiredCap, Session, Workspace,
};
use crate::layout::FileLayoutEngine;
use crate::traits::{
    CommitOutcome, MetaOp, MutationPlan, ObjectRecord, ReadCheck, SharedMetadataStore,
};
use crate::transaction::TxgCoordinator;
use crate::types::{
    BlobId, ContentRevision, Generation, InodeId, InodeMeta, NodeKind, ROOT_INODE_ID,
    ReaddirCookie, ReserveClass,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum BatchOp {
    WriteFile { path: String, data: Vec<u8> },
    PatchRange { path: String, offset: u64, data: Vec<u8> },
    CreateDir { path: String, mode: u32 },
    Rename { src: String, dst: String },
    Unlink { path: String },
    Truncate { path: String, new_size: u64 },
}

struct BatchOverlay<'a> {
    meta: &'a SharedMetadataStore,
    layout: &'a FileLayoutEngine,
    dirty: &'a DirtyBufferManager,
    ws: &'a Workspace,
    inodes: HashMap<InodeId, Option<InodeMeta>>,
    dentries: HashMap<(InodeId, String), Option<InodeId>>,
    contents: HashMap<InodeId, Vec<u8>>,
    next_alloc_ids: Vec<u64>,
    checks: Vec<ReadCheck>,
    delta_bytes: i64,
    delta_inodes: i64,
}

impl<'a> BatchOverlay<'a> {
    fn new(
        meta: &'a SharedMetadataStore,
        layout: &'a FileLayoutEngine,
        dirty: &'a DirtyBufferManager,
        ws: &'a Workspace,
    ) -> Self {
        Self {
            meta,
            layout,
            dirty,
            ws,
            inodes: HashMap::new(),
            dentries: HashMap::new(),
            contents: HashMap::new(),
            next_alloc_ids: Vec::new(),
            checks: Vec::new(),
            delta_bytes: 0,
            delta_inodes: 0,
        }
    }

    fn get_inode(&mut self, id: InodeId) -> FsResult<Option<InodeMeta>> {
        if let Some(v) = self.inodes.get(&id) {
            return Ok(v.clone());
        }
        let fetched = self.meta.get_inode(self.ws.branch_id, id)?;
        self.inodes.insert(id, fetched.clone());
        Ok(fetched)
    }

    fn lookup_dentry(&mut self, parent: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        let key = (parent, name.to_string());
        if let Some(v) = self.dentries.get(&key) {
            return Ok(*v);
        }
        let fetched = self.meta.lookup_dentry(self.ws.branch_id, parent, name)?;
        self.dentries.insert(key, fetched);
        Ok(fetched)
    }

    fn list_dir_entries(&mut self, parent: InodeId) -> FsResult<HashMap<String, InodeId>> {
        let mut map = HashMap::new();
        let mut cookie: Option<ReaddirCookie> = None;
        loop {
            let page = self
                .meta
                .readdir(self.ws.branch_id, parent, cookie.as_ref(), 256)?;
            for d in &page.entries {
                map.insert(d.name.clone(), d.inode_id);
            }
            if page.next_cookie.is_none() {
                break;
            }
            cookie = page.next_cookie;
        }
        for ((p, name), val) in &self.dentries {
            if *p == parent {
                match val {
                    Some(id) => {
                        map.insert(name.clone(), *id);
                    }
                    None => {
                        map.remove(name);
                    }
                }
            }
        }
        Ok(map)
    }

    fn validate_name_overlay(&mut self, parent: InodeId, name: &str) -> FsResult<()> {
        if name.is_empty()
            || name == "."
            || name == ".."
            || name.contains('/')
            || name.contains('\0')
        {
            return Err(FsError::InvalidArgument(format!("invalid name {:?}", name)));
        }
        if self.ws.namespace.portability == crate::PortabilityProfile::Portable {
            let siblings = self.list_dir_entries(parent)?;
            let lower = name.to_ascii_lowercase();
            for existing in siblings.keys() {
                if existing != name && existing.to_ascii_lowercase() == lower {
                    return Err(FsError::PortabilityViolation(format!(
                        "case-insensitive collision with {:?}",
                        existing
                    )));
                }
            }
            // Also run static portable checks (reserved names / chars) by validating against empty parent
            let dummy_id = InodeId(u64::MAX);
            if name.ends_with(' ') || name.ends_with('.') {
                return Err(FsError::PortabilityViolation(format!(
                    "portable profile forbids trailing dot/space in {:?}",
                    name
                )));
            }
            for ch in name.chars() {
                if ch < '\x20' || matches!(ch, '<' | '>' | ':' | '"' | '\\' | '|' | '?' | '*') {
                    return Err(FsError::PortabilityViolation(format!(
                        "portable profile forbids char {:?} in {:?}",
                        ch, name
                    )));
                }
            }
            let stem = name.split('.').next().unwrap_or(name).to_ascii_uppercase();
            if [
                "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6",
                "COM7", "COM8", "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7",
                "LPT8", "LPT9",
            ]
            .contains(&stem.as_str())
            {
                return Err(FsError::PortabilityViolation(format!(
                    "portable profile forbids Windows reserved name {:?}",
                    name
                )));
            }
            let _ = dummy_id;
        }
        Ok(())
    }

    fn resolve_inode(&mut self, path: &str) -> FsResult<InodeId> {
        let mut stack = vec![self.ws.namespace.root_inode];
        for comp in path.split('/').filter(|c| !c.is_empty() && *c != ".") {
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
            let next = self
                .lookup_dentry(parent, comp)?
                .ok_or(FsError::NotFound)?;
            stack.push(next);
        }
        Ok(*stack.last().unwrap())
    }

    fn resolve_parent(&mut self, path: &str) -> FsResult<(InodeId, String)> {
        let trimmed = path.trim_end_matches('/');
        if trimmed.is_empty() || trimmed == "/" {
            return Err(FsError::InvalidArgument("root has no parent".into()));
        }
        let (p_str, leaf) = match trimmed.rsplit_once('/') {
            Some((p, l)) => (if p.is_empty() { "/" } else { p }, l),
            None => ("/", trimmed),
        };
        if leaf.is_empty() || leaf == "." || leaf == ".." {
            if leaf == ".." {
                let _ = self.resolve_inode(trimmed)?;
            }
            return Err(FsError::InvalidArgument(format!("invalid leaf {:?}", leaf)));
        }
        let parent_id = self.resolve_inode(p_str)?;
        let pmeta = self.get_inode(parent_id)?.ok_or(FsError::NotFound)?;
        if pmeta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok((parent_id, leaf.to_string()))
    }

    fn alloc_temp_id(&mut self) -> FsResult<InodeId> {
        let id = self.meta.allocate_ids(1)?;
        self.next_alloc_ids.push(id);
        Ok(InodeId(id))
    }

    fn load_content(&mut self, id: InodeId) -> FsResult<Vec<u8>> {
        if let Some(c) = self.contents.get(&id) {
            return Ok(c.clone());
        }
        let meta = self.get_inode(id)?.ok_or(FsError::NotFound)?;
        let d = self.dirty.get_state(self.ws.branch_id, id);
        let sz = d.as_ref().map(|x| x.effective_size(meta.size)).unwrap_or(meta.size);
        let bytes = self
            .layout
            .read_with_dirty(&meta, d.as_ref(), 0, sz as usize)?;
        let vec = bytes.to_vec();
        self.contents.insert(id, vec.clone());
        Ok(vec)
    }

    fn check_simulated_quota(&self, quota: &DualTrackQuota) -> FsResult<()> {
        let cur = quota.usage(self.ws.id);
        let eff_bytes = if self.delta_bytes >= 0 {
            cur.logical_bytes.saturating_add(self.delta_bytes as u64)
        } else {
            cur.logical_bytes.saturating_sub((-self.delta_bytes) as u64)
        };
        let eff_inodes = if self.delta_inodes >= 0 {
            cur.logical_inodes.saturating_add(self.delta_inodes as u64)
        } else {
            cur.logical_inodes.saturating_sub((-self.delta_inodes) as u64)
        };
        if let Some(max_b) = self.ws.quota.max_logical_bytes {
            if self.delta_bytes > 0 && eff_bytes > max_b {
                return Err(FsError::QuotaExceeded(format!(
                    "batch logical byte quota exceeded: {} > {}",
                    eff_bytes, max_b
                )));
            }
        }
        if let Some(max_i) = self.ws.quota.max_inodes {
            if self.delta_inodes > 0 && eff_inodes > max_i {
                return Err(FsError::QuotaExceeded(format!(
                    "batch inode quota exceeded: {} > {}",
                    eff_inodes, max_i
                )));
            }
        }
        Ok(())
    }
}

/// `FS-017` Multi-File Atomic Batch (`apply_batch`, `INV-030`):
/// Validates all operations against an isolated staging overlay, enforces `Namespace`,
/// `Capability`, `PortabilityProfile`, and `DualTrackQuota`, then commits all mutations
/// in a single atomic TXG. Any error/conflict leaves zero partial changes.
#[allow(clippy::too_many_arguments)]
pub fn execute_apply_batch(
    meta: &SharedMetadataStore,
    txg: &Arc<TxgCoordinator>,
    layout: &Arc<FileLayoutEngine>,
    dirty: &Arc<DirtyBufferManager>,
    caps: &Arc<CapabilityRegistry>,
    quota: &Arc<DualTrackQuota>,
    ws: &Workspace,
    sess: &Session,
    ops: Vec<BatchOp>,
    now_ns: u64,
) -> FsResult<()> {
    caps.check(ws.id, sess.id, &ws.capabilities, RequiredCap::Write)?;
    if ops.is_empty() {
        return Ok(());
    }

    let branch = meta.get_branch(ws.branch_id)?.ok_or(FsError::NotFound)?;
    let epoch = branch.epoch;
    let active_rev = branch.active_rev;

    let mut overlay = BatchOverlay::new(meta, layout.as_ref(), dirty.as_ref(), ws);
    overlay
        .checks
        .push(ReadCheck::BranchEpochMatches(ws.branch_id, epoch));

    let mut newly_created_inodes = BTreeSet::new();

    for op in ops {
        match op {
            BatchOp::CreateDir { path, mode } => {
                caps.check(ws.id, sess.id, &ws.capabilities, RequiredCap::Create)?;
                let (parent, name) = overlay.resolve_parent(&path)?;
                overlay.validate_name_overlay(parent, &name)?;
                if overlay.lookup_dentry(parent, &name)?.is_some() {
                    return Err(FsError::AlreadyExists);
                }
                let dir_id = overlay.alloc_temp_id()?;
                newly_created_inodes.insert(dir_id);
                let meta_dir = InodeMeta::new_dir(dir_id, Generation(1), mode, now_ns);
                overlay.inodes.insert(dir_id, Some(meta_dir));
                overlay.dentries.insert((parent, name), Some(dir_id));
                overlay.delta_inodes += 1;
                overlay.check_simulated_quota(quota.as_ref())?;
            }
            BatchOp::WriteFile { path, data } => {
                let (parent, name) = overlay.resolve_parent(&path)?;
                let existing = overlay.lookup_dentry(parent, &name)?;
                let (ino, prev_sz) = match existing {
                    Some(id) => {
                        let m = overlay.get_inode(id)?.ok_or(FsError::NotFound)?;
                        if m.kind != NodeKind::File {
                            return Err(FsError::IsADirectory);
                        }
                        let ps = overlay
                            .contents
                            .get(&id)
                            .map(|c| c.len() as u64)
                            .unwrap_or_else(|| {
                                dirty
                                    .get_state(ws.branch_id, id)
                                    .map(|d| d.effective_size(m.size))
                                    .unwrap_or(m.size)
                            });
                        (id, ps)
                    }
                    None => {
                        caps.check(ws.id, sess.id, &ws.capabilities, RequiredCap::Create)?;
                        overlay.validate_name_overlay(parent, &name)?;
                        let id = overlay.alloc_temp_id()?;
                        newly_created_inodes.insert(id);
                        let m = InodeMeta::new_file(id, Generation(1), 0o644, now_ns);
                        overlay.inodes.insert(id, Some(m));
                        overlay.dentries.insert((parent, name), Some(id));
                        overlay.delta_inodes += 1;
                        (id, 0)
                    }
                };
                overlay.delta_bytes += data.len() as i64 - prev_sz as i64;
                overlay.contents.insert(ino, data);
                overlay.check_simulated_quota(quota.as_ref())?;
            }
            BatchOp::PatchRange { path, offset, data } => {
                let ino = overlay.resolve_inode(&path)?;
                let m = overlay.get_inode(ino)?.ok_or(FsError::NotFound)?;
                if m.kind != NodeKind::File {
                    return Err(FsError::IsADirectory);
                }
                let mut content = overlay.load_content(ino)?;
                let prev_sz = content.len() as u64;
                let end = offset as usize + data.len();
                if end > content.len() {
                    content.resize(end, 0);
                }
                content[offset as usize..end].copy_from_slice(&data);
                overlay.delta_bytes += content.len() as i64 - prev_sz as i64;
                overlay.contents.insert(ino, content);
                overlay.check_simulated_quota(quota.as_ref())?;
            }
            BatchOp::Truncate { path, new_size } => {
                let ino = overlay.resolve_inode(&path)?;
                let m = overlay.get_inode(ino)?.ok_or(FsError::NotFound)?;
                if m.kind != NodeKind::File {
                    return Err(FsError::IsADirectory);
                }
                let mut content = overlay.load_content(ino)?;
                let prev_sz = content.len() as u64;
                content.resize(new_size as usize, 0);
                overlay.delta_bytes += content.len() as i64 - prev_sz as i64;
                overlay.contents.insert(ino, content);
                overlay.check_simulated_quota(quota.as_ref())?;
            }
            BatchOp::Unlink { path } => {
                caps.check(ws.id, sess.id, &ws.capabilities, RequiredCap::Delete)?;
                let (parent, name) = overlay.resolve_parent(&path)?;
                let target = overlay
                    .lookup_dentry(parent, &name)?
                    .ok_or(FsError::NotFound)?;
                let m = overlay.get_inode(target)?.ok_or(FsError::NotFound)?;
                if m.kind == NodeKind::Dir {
                    return Err(FsError::IsADirectory);
                }
                let eff_sz = overlay
                    .contents
                    .get(&target)
                    .map(|c| c.len() as u64)
                    .unwrap_or_else(|| {
                        dirty
                            .get_state(ws.branch_id, target)
                            .map(|d| d.effective_size(m.size))
                            .unwrap_or(m.size)
                    });
                overlay.dentries.insert((parent, name), None);
                overlay.inodes.insert(target, None);
                overlay.contents.remove(&target);
                overlay.delta_bytes -= eff_sz as i64;
                overlay.delta_inodes -= 1;
            }
            BatchOp::Rename { src, dst } => {
                let (sp, sn) = overlay.resolve_parent(&src)?;
                let (dp, dn) = overlay.resolve_parent(&dst)?;
                let src_ino = overlay.lookup_dentry(sp, &sn)?.ok_or(FsError::NotFound)?;
                if sp == dp && sn == dn {
                    continue;
                }
                overlay.validate_name_overlay(dp, &dn)?;
                let src_meta = overlay.get_inode(src_ino)?.ok_or(FsError::NotFound)?;
                if src_meta.kind == NodeKind::Dir {
                    if src_ino == dp {
                        return Err(FsError::RenameCycle);
                    }
                    // Cycle check against current overlay state
                    let mut cur = dp;
                    let mut seen = BTreeSet::new();
                    while cur != ROOT_INODE_ID && seen.insert(cur) {
                        if cur == src_ino {
                            return Err(FsError::RenameCycle);
                        }
                        // Find parent of cur
                        let mut found_parent = None;
                        // Check root children/all known dentries via meta scan? Wait: for pre-existing dirs use RenameNoCycle in checks, plus overlay dentries!
                        for ((p, _), t) in &overlay.dentries {
                            if *t == Some(cur) {
                                found_parent = Some(*p);
                                break;
                            }
                        }
                        if let Some(fp) = found_parent {
                            cur = fp;
                        } else {
                            break;
                        }
                    }
                    if !newly_created_inodes.contains(&src_ino) && !newly_created_inodes.contains(&dp) {
                        overlay.checks.push(ReadCheck::RenameNoCycle {
                            src_inode: src_ino,
                            dst_parent: dp,
                        });
                    }
                }

                if let Some(dst_ino) = overlay.lookup_dentry(dp, &dn)? {
                    if dst_ino != src_ino {
                        let dm = overlay.get_inode(dst_ino)?.ok_or(FsError::NotFound)?;
                        if src_meta.kind == NodeKind::Dir && dm.kind != NodeKind::Dir {
                            return Err(FsError::NotADirectory);
                        }
                        if src_meta.kind != NodeKind::Dir && dm.kind == NodeKind::Dir {
                            return Err(FsError::IsADirectory);
                        }
                        if dm.kind == NodeKind::Dir && !overlay.list_dir_entries(dst_ino)?.is_empty() {
                            return Err(FsError::NotEmpty);
                        }
                        let eff_sz = overlay
                            .contents
                            .get(&dst_ino)
                            .map(|c| c.len() as u64)
                            .unwrap_or(dm.size);
                        overlay.inodes.insert(dst_ino, None);
                        overlay.contents.remove(&dst_ino);
                        overlay.delta_bytes -= eff_sz as i64;
                        overlay.delta_inodes -= 1;
                    }
                }
                overlay.dentries.insert((sp, sn), None);
                overlay.dentries.insert((dp, dn), Some(src_ino));
            }
        }
    }

    // Materialize modified contents into inline or chunked staged blobs
    let mut staged_objects: Vec<ObjectRecord> = Vec::new();
    let mut retired_blobs: Vec<BlobId> = Vec::new();
    let mut reserved_physical: u64 = 0;

    let inline_thresh = layout.config().inline_threshold;
    let chunk_size = layout.config().chunk_size;

    let content_ids: Vec<InodeId> = overlay.contents.keys().copied().collect();
    for id in content_ids {
        let data = overlay.contents.get(&id).unwrap().clone();
        let mut inode_meta = match overlay.inodes.get(&id).and_then(|v| v.clone()) {
            Some(m) => m,
            None => continue,
        };
        for old in inode_meta.extents.drain(..) {
            retired_blobs.push(old.blob_id);
        }
        inode_meta.size = data.len() as u64;
        inode_meta.content_rev = ContentRevision(inode_meta.content_rev.0 + 1);
        inode_meta.mtime_ns = now_ns;
        inode_meta.ctime_ns = now_ns;

        if data.len() <= inline_thresh {
            inode_meta.inline_data = Some(data);
        } else {
            inode_meta.inline_data = None;
            let mut off = 0usize;
            while off < data.len() {
                let end = (off + chunk_size).min(data.len());
                let slice = &data[off..end];
                if let Err(e) = quota.reserve_exclusive_physical(ws.id, slice.len() as u64) {
                    if reserved_physical > 0 {
                        quota.release_exclusive_physical(ws.id, reserved_physical);
                    }
                    return Err(e);
                }
                reserved_physical += slice.len() as u64;
                let obj = match txg.stage_blob(
                    slice,
                    ReserveClass::UserWrite,
                    Some(ws.id.0),
                    active_rev,
                ) {
                    Ok(o) => o,
                    Err(e) => {
                        quota.release_exclusive_physical(ws.id, reserved_physical);
                        return Err(e);
                    }
                };
                let bid = obj.blob_id;
                staged_objects.push(obj);
                inode_meta.extents.push(crate::types::ExtentEntry {
                    logical_offset: off as u64,
                    blob_id: bid,
                    blob_offset: 0,
                    len: (end - off) as u64,
                });
                off = end;
            }
        }
        overlay.inodes.insert(id, Some(inode_meta));
    }

    // Also retire blobs from deleted/overwritten inodes
    let mut plan_ops = Vec::new();
    for (id, maybe_meta) in &overlay.inodes {
        match maybe_meta {
            Some(m) => plan_ops.push(MetaOp::PutInode(m.clone())),
            None => {
                if let Some(orig) = meta.get_inode(ws.branch_id, *id)? {
                    for ext in &orig.extents {
                        retired_blobs.push(ext.blob_id);
                    }
                }
                plan_ops.push(MetaOp::DeleteInode(*id));
            }
        }
    }
    for ((parent, name), maybe_target) in &overlay.dentries {
        match maybe_target {
            Some(target) => plan_ops.push(MetaOp::PutDentry {
                parent: *parent,
                name: name.clone(),
                target: *target,
            }),
            None => plan_ops.push(MetaOp::DeleteDentry {
                parent: *parent,
                name: name.clone(),
            }),
        }
    }
    for b in retired_blobs {
        plan_ops.push(MetaOp::MarkBlobRetired(b));
    }

    let digest = MutationPlan::compute_digest(ws.branch_id, epoch, &overlay.checks, &plan_ops);
    let plan = MutationPlan {
        op_id: txg.next_op_id(),
        payload_digest: digest,
        branch_id: ws.branch_id,
        expected_epoch: epoch,
        durability: txg.default_durability(),
        checks: overlay.checks,
        ops: plan_ops,
    };

    match txg.commit_txg(plan, staged_objects) {
        Ok(CommitOutcome::Committed { .. }) => {
            if overlay.delta_bytes != 0 || overlay.delta_inodes != 0 {
                let _ = quota.check_and_adjust_logical(
                    ws.id,
                    overlay.delta_bytes,
                    overlay.delta_inodes,
                );
            }
            for id in overlay.contents.keys() {
                let _ = dirty.take_inode(ws.branch_id, *id);
            }
            Ok(())
        }
        Ok(CommitOutcome::Conflict { reason } | CommitOutcome::Aborted { reason }) => {
            if reserved_physical > 0 {
                quota.release_exclusive_physical(ws.id, reserved_physical);
            }
            Err(FsError::Conflict(reason))
        }
        Ok(CommitOutcome::Unknown { op_id }) => Err(FsError::UnknownOutcome(op_id)),
        Err(e) => {
            if reserved_physical > 0 {
                quota.release_exclusive_physical(ws.id, reserved_physical);
            }
            Err(e)
        }
    }
}

/// Convenience helper for `Bytes` construction in batch callers.
pub fn batch_write(path: impl Into<String>, data: impl Into<Bytes>) -> BatchOp {
    let b: Bytes = data.into();
    BatchOp::WriteFile {
        path: path.into(),
        data: b.to_vec(),
    }
}
