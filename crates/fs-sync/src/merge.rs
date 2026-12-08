use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, BlobId, BlobState, BlobStore, BranchId, ChangeSummary,
    CommitId, CommitNode, DurabilityMode, ExtentEntry, FsError, FsResult, Generation,
    INLINE_THRESHOLD_DEFAULT, InodeId, InodeMeta, MergeConflictKind, MergeSessionId, MetaOp,
    MetadataStore, MutationPlan, NodeKind, NoopAuditSink, ObjectRecord, ROOT_INODE_ID, ReadCheck,
    ReserveClass, SharedAuditSink, SharedBlobStore, SharedMetadataStore, StagedMergeConflict,
    StagedMergeSession, StagedMergeStatus,
};

use crate::diff::{
    MaterializedNode, MaterializedTree, materialize_commit_tree, read_inode_bytes,
};

/// Outcome returned by a `MergeDriver` when attempting to merge file contents (`VER-011`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeDriverOutcome {
    Merged(Vec<u8>),
    Conflict { marker_preview: Option<Vec<u8>> },
}

/// Pluggable content merge driver seam (`VER-011`).
pub trait MergeDriver: Send + Sync {
    fn driver_name(&self) -> &str;
    fn merge_content(
        &self,
        path: &str,
        base: Option<&[u8]>,
        target: Option<&[u8]>,
        source: Option<&[u8]>,
    ) -> FsResult<MergeDriverOutcome>;
}

/// Line-based three-way text merge driver that auto-merges non-overlapping hunks and emits
/// conflict markers for overlapping edits (`VER-010`, `VER-011`).
#[derive(Debug, Default)]
pub struct ThreeWayTextMergeDriver;

impl MergeDriver for ThreeWayTextMergeDriver {
    fn driver_name(&self) -> &str {
        "three_way_text"
    }

    fn merge_content(
        &self,
        _path: &str,
        base: Option<&[u8]>,
        target: Option<&[u8]>,
        source: Option<&[u8]>,
    ) -> FsResult<MergeDriverOutcome> {
        if let (Some(t), Some(s)) = (target, source) {
            if t == s {
                return Ok(MergeDriverOutcome::Merged(t.to_vec()));
            }
        }
        if base == target {
            if let Some(s) = source {
                return Ok(MergeDriverOutcome::Merged(s.to_vec()));
            }
        }
        if base == source {
            if let Some(t) = target {
                return Ok(MergeDriverOutcome::Merged(t.to_vec()));
            }
        }

        let Some(t_bytes) = target else {
            return Ok(MergeDriverOutcome::Conflict {
                marker_preview: None,
            });
        };
        let Some(s_bytes) = source else {
            return Ok(MergeDriverOutcome::Conflict {
                marker_preview: None,
            });
        };
        let b_bytes = base.unwrap_or(&[]);

        if is_binary_bytes(b_bytes) || is_binary_bytes(t_bytes) || is_binary_bytes(s_bytes) {
            return Ok(MergeDriverOutcome::Conflict {
                marker_preview: None,
            });
        }

        let b_str = std::str::from_utf8(b_bytes)
            .map_err(|_| FsError::InvalidArgument("non-utf8 base".into()))?;
        let t_str = std::str::from_utf8(t_bytes)
            .map_err(|_| FsError::InvalidArgument("non-utf8 target".into()))?;
        let s_str = std::str::from_utf8(s_bytes)
            .map_err(|_| FsError::InvalidArgument("non-utf8 source".into()))?;

        Ok(three_way_line_merge(b_str, t_str, s_str))
    }
}

/// Built-in driver resolving every conflict in favor of the target ("ours") side.
#[derive(Debug, Default)]
pub struct OursMergeDriver;

impl MergeDriver for OursMergeDriver {
    fn driver_name(&self) -> &str {
        "ours"
    }

    fn merge_content(
        &self,
        _path: &str,
        _base: Option<&[u8]>,
        target: Option<&[u8]>,
        _source: Option<&[u8]>,
    ) -> FsResult<MergeDriverOutcome> {
        Ok(MergeDriverOutcome::Merged(
            target.unwrap_or_default().to_vec(),
        ))
    }
}

/// Built-in driver resolving every conflict in favor of the source ("theirs") side.
#[derive(Debug, Default)]
pub struct TheirsMergeDriver;

impl MergeDriver for TheirsMergeDriver {
    fn driver_name(&self) -> &str {
        "theirs"
    }

    fn merge_content(
        &self,
        _path: &str,
        _base: Option<&[u8]>,
        _target: Option<&[u8]>,
        source: Option<&[u8]>,
    ) -> FsResult<MergeDriverOutcome> {
        Ok(MergeDriverOutcome::Merged(
            source.unwrap_or_default().to_vec(),
        ))
    }
}

/// Built-in driver for binary files: allows trivial one-sided or identical changes,
/// otherwise reports a conflict without text markers.
#[derive(Debug, Default)]
pub struct BinaryConflictDriver;

impl MergeDriver for BinaryConflictDriver {
    fn driver_name(&self) -> &str {
        "binary_conflict"
    }

    fn merge_content(
        &self,
        _path: &str,
        base: Option<&[u8]>,
        target: Option<&[u8]>,
        source: Option<&[u8]>,
    ) -> FsResult<MergeDriverOutcome> {
        if let (Some(t), Some(s)) = (target, source) {
            if t == s {
                return Ok(MergeDriverOutcome::Merged(t.to_vec()));
            }
            if base == Some(t) {
                return Ok(MergeDriverOutcome::Merged(s.to_vec()));
            }
            if base == Some(s) {
                return Ok(MergeDriverOutcome::Merged(t.to_vec()));
            }
        }
        Ok(MergeDriverOutcome::Conflict {
            marker_preview: None,
        })
    }
}

/// Registry mapping driver names, file extensions, and path patterns to `MergeDriver` impls (`VER-011`).
#[derive(Clone)]
pub struct MergeDriverRegistry {
    drivers: HashMap<String, Arc<dyn MergeDriver>>,
    ext_bindings: HashMap<String, String>,
    path_bindings: Vec<(String, String)>,
}

impl Default for MergeDriverRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl MergeDriverRegistry {
    pub fn new() -> Self {
        let mut reg = Self {
            drivers: HashMap::new(),
            ext_bindings: HashMap::new(),
            path_bindings: Vec::new(),
        };
        reg.register_driver(Arc::new(ThreeWayTextMergeDriver));
        reg.register_driver(Arc::new(OursMergeDriver));
        reg.register_driver(Arc::new(TheirsMergeDriver));
        reg.register_driver(Arc::new(BinaryConflictDriver));
        reg
    }

    pub fn register_driver(&mut self, driver: Arc<dyn MergeDriver>) {
        self.drivers
            .insert(driver.driver_name().to_string(), driver);
    }

    pub fn bind_extension(&mut self, ext: impl Into<String>, driver_name: impl Into<String>) {
        let cleaned = ext.into().trim_start_matches('.').to_ascii_lowercase();
        self.ext_bindings.insert(cleaned, driver_name.into());
    }

    pub fn bind_path_pattern(
        &mut self,
        pattern: impl Into<String>,
        driver_name: impl Into<String>,
    ) {
        self.path_bindings
            .push((pattern.into(), driver_name.into()));
    }

    pub fn get_driver(&self, name: &str) -> Option<Arc<dyn MergeDriver>> {
        self.drivers.get(name).cloned()
    }

    pub fn resolve_driver_for_path(&self, path: &str, is_binary: bool) -> Arc<dyn MergeDriver> {
        for (pattern, driver_name) in self.path_bindings.iter().rev() {
            if pattern_matches(pattern, path) {
                if let Some(drv) = self.drivers.get(driver_name) {
                    return drv.clone();
                }
            }
        }
        if let Some(ext) = path_extension(path) {
            if let Some(driver_name) = self.ext_bindings.get(&ext) {
                if let Some(drv) = self.drivers.get(driver_name) {
                    return drv.clone();
                }
            }
        }
        if is_binary {
            self.drivers
                .get("binary_conflict")
                .cloned()
                .expect("built-in binary_conflict driver registered")
        } else {
            self.drivers
                .get("three_way_text")
                .cloned()
                .expect("built-in three_way_text driver registered")
        }
    }
}

fn path_extension(path: &str) -> Option<String> {
    let fname = path.rsplit('/').next()?;
    let (_, ext) = fname.rsplit_once('.')?;
    if ext.is_empty() {
        None
    } else {
        Some(ext.to_ascii_lowercase())
    }
}

fn pattern_matches(pattern: &str, path: &str) -> bool {
    if pattern == path {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        if !prefix.contains('*') {
            return path.starts_with(prefix);
        }
    }
    if let Some(suffix) = pattern.strip_prefix('*') {
        if !suffix.contains('*') {
            return path.ends_with(suffix)
                || path
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| name.ends_with(suffix));
        }
    }
    false
}

/// Finds the Lowest Common Ancestor (LCA) of two commits in the multi-parent commit DAG.
pub fn find_lca(
    meta: &dyn MetadataStore,
    a: CommitId,
    b: CommitId,
) -> FsResult<Option<CommitId>> {
    if meta.get_commit(a)?.is_none() || meta.get_commit(b)?.is_none() {
        return Err(FsError::NotFound);
    }
    if a == b {
        return Ok(Some(a));
    }

    let dist_a = bfs_ancestors(meta, a)?;
    let dist_b = bfs_ancestors(meta, b)?;

    let mut best: Option<((usize, usize, Reverse<u64>, Reverse<u64>), CommitId)> = None;
    for (&cid, &da) in &dist_a {
        if let Some(&db) = dist_b.get(&cid) {
            let node = meta.get_commit(cid)?.ok_or(FsError::NotFound)?;
            let key = (da + db, da.max(db), Reverse(node.created_ns), Reverse(cid.0));
            if best.as_ref().is_none_or(|(best_key, _)| key < *best_key) {
                best = Some((key, cid));
            }
        }
    }

    Ok(best.map(|(_, cid)| cid))
}

fn bfs_ancestors(
    meta: &dyn MetadataStore,
    start: CommitId,
) -> FsResult<HashMap<CommitId, usize>> {
    let mut dist = HashMap::new();
    let mut queue = VecDeque::new();
    dist.insert(start, 0usize);
    queue.push_back(start);

    while let Some(cid) = queue.pop_front() {
        let d = dist[&cid];
        let Some(node) = meta.get_commit(cid)? else {
            continue;
        };
        for &parent in &node.parents {
            if !dist.contains_key(&parent) {
                dist.insert(parent, d + 1);
                queue.push_back(parent);
            }
        }
    }
    Ok(dist)
}

/// Resolution choice supplied to `MergeEngine::resolve_conflict`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictResolution {
    ManualBytes(Vec<u8>),
    Driver(String),
    KeepDeleted,
}

/// Persisted interactive three-way merge coordinator (`VER-010`, `VER-011`, `INV-016`).
pub struct MergeEngine {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
    drivers: MergeDriverRegistry,
    audit: SharedAuditSink,
    inline_threshold: usize,
}

impl MergeEngine {
    pub fn new(meta: SharedMetadataStore, blob: SharedBlobStore) -> Self {
        Self {
            meta,
            blob,
            drivers: MergeDriverRegistry::new(),
            audit: Arc::new(NoopAuditSink),
            inline_threshold: INLINE_THRESHOLD_DEFAULT,
        }
    }

    pub fn with_drivers(mut self, drivers: MergeDriverRegistry) -> Self {
        self.drivers = drivers;
        self
    }

    pub fn with_audit_sink(mut self, audit: SharedAuditSink) -> Self {
        self.audit = audit;
        self
    }

    pub fn with_inline_threshold(mut self, inline_threshold: usize) -> Self {
        self.inline_threshold = inline_threshold;
        self
    }

    pub fn drivers(&self) -> &MergeDriverRegistry {
        &self.drivers
    }

    pub fn drivers_mut(&mut self) -> &mut MergeDriverRegistry {
        &mut self.drivers
    }

    /// Starts a persisted three-way merge of `source_commit` into `target_branch` without
    /// modifying `target_branch`'s `HEAD` (`INV-016`).
    pub fn begin_merge(
        &self,
        target_branch: BranchId,
        source_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<StagedMergeSession> {
        let branch = self
            .meta
            .get_branch(target_branch)?
            .ok_or(FsError::NotFound)?;
        let source_node = self
            .meta
            .get_commit(source_commit)?
            .ok_or(FsError::NotFound)?;
        if source_node.volume_id != branch.volume_id {
            return Err(FsError::InvalidArgument(
                "source_commit belongs to different volume".into(),
            ));
        }

        let base_commit = find_lca(self.meta.as_ref(), branch.head_commit, source_commit)?;
        let base_tree = match base_commit {
            Some(cid) => Some(materialize_commit_tree(self.meta.as_ref(), cid)?),
            None => None,
        };
        let target_tree = materialize_commit_tree(self.meta.as_ref(), branch.head_commit)?;
        let source_tree = materialize_commit_tree(self.meta.as_ref(), source_commit)?;

        let mut all_paths: BTreeSet<String> = BTreeSet::new();
        if let Some(ref bt) = base_tree {
            all_paths.extend(bt.nodes.keys().cloned());
        }
        all_paths.extend(target_tree.nodes.keys().cloned());
        all_paths.extend(source_tree.nodes.keys().cloned());

        let mut staged_blobs = Vec::new();
        let mut conflicts = Vec::new();
        let mut clean_merged_paths = Vec::new();

        for path in all_paths {
            let b = base_tree.as_ref().and_then(|t| t.nodes.get(&path));
            let t = target_tree.nodes.get(&path);
            let s = source_tree.nodes.get(&path);

            if nodes_semantically_equal(self.meta.as_ref(), self.blob.as_ref(), t, s)? {
                continue;
            }
            if nodes_semantically_equal(self.meta.as_ref(), self.blob.as_ref(), b, t)? {
                clean_merged_paths.push(path);
                continue;
            }
            if nodes_semantically_equal(self.meta.as_ref(), self.blob.as_ref(), b, s)? {
                clean_merged_paths.push(path);
                continue;
            }

            match (b, t, s) {
                (_, Some(tn), None) => {
                    let base_blob = self.stage_optional_node_blob(b, &mut staged_blobs)?;
                    let target_blob = self.stage_optional_node_blob(Some(tn), &mut staged_blobs)?;
                    conflicts.push(StagedMergeConflict {
                        path,
                        kind: MergeConflictKind::ModifyDelete,
                        base_blob,
                        target_blob,
                        source_blob: None,
                        resolved: false,
                        resolution_driver: None,
                        resolved_blob: None,
                        resolved_inline: None,
                        keep_deleted: false,
                    });
                }
                (_, None, Some(sn)) => {
                    let base_blob = self.stage_optional_node_blob(b, &mut staged_blobs)?;
                    let source_blob = self.stage_optional_node_blob(Some(sn), &mut staged_blobs)?;
                    conflicts.push(StagedMergeConflict {
                        path,
                        kind: MergeConflictKind::DeleteModify,
                        base_blob,
                        target_blob: None,
                        source_blob,
                        resolved: false,
                        resolution_driver: None,
                        resolved_blob: None,
                        resolved_inline: None,
                        keep_deleted: false,
                    });
                }
                (_, Some(tn), Some(sn)) => {
                    let kind_mismatch = tn.meta.kind != sn.meta.kind
                        || b.is_some_and(|bn| bn.meta.kind != tn.meta.kind || bn.meta.kind != sn.meta.kind);
                    if kind_mismatch {
                        let base_blob = self.stage_optional_node_blob(b, &mut staged_blobs)?;
                        let target_blob =
                            self.stage_optional_node_blob(Some(tn), &mut staged_blobs)?;
                        let source_blob =
                            self.stage_optional_node_blob(Some(sn), &mut staged_blobs)?;
                        conflicts.push(StagedMergeConflict {
                            path,
                            kind: MergeConflictKind::TypeMismatch,
                            base_blob,
                            target_blob,
                            source_blob,
                            resolved: false,
                            resolution_driver: None,
                            resolved_blob: None,
                            resolved_inline: None,
                            keep_deleted: false,
                        });
                        continue;
                    }

                    match tn.meta.kind {
                        NodeKind::Dir => {
                            if merge_metadata_three_way(b.map(|n| &n.meta), &tn.meta, &sn.meta)
                                .is_some()
                            {
                                clean_merged_paths.push(path);
                            } else {
                                conflicts.push(StagedMergeConflict {
                                    path,
                                    kind: MergeConflictKind::MetadataConflict,
                                    base_blob: None,
                                    target_blob: None,
                                    source_blob: None,
                                    resolved: false,
                                    resolution_driver: None,
                                    resolved_blob: None,
                                    resolved_inline: None,
                                    keep_deleted: false,
                                });
                            }
                        }
                        NodeKind::Symlink => {
                            let same_target = tn.meta.symlink_target == sn.meta.symlink_target;
                            let meta_ok = merge_metadata_three_way(
                                b.map(|n| &n.meta),
                                &tn.meta,
                                &sn.meta,
                            )
                            .is_some();
                            if same_target && meta_ok {
                                clean_merged_paths.push(path);
                            } else {
                                let kind = if b.is_none() {
                                    MergeConflictKind::AddAdd
                                } else if !same_target {
                                    MergeConflictKind::ContentOverlap
                                } else {
                                    MergeConflictKind::MetadataConflict
                                };
                                conflicts.push(StagedMergeConflict {
                                    path,
                                    kind,
                                    base_blob: None,
                                    target_blob: None,
                                    source_blob: None,
                                    resolved: false,
                                    resolution_driver: None,
                                    resolved_blob: None,
                                    resolved_inline: None,
                                    keep_deleted: false,
                                });
                            }
                        }
                        NodeKind::File => {
                            let b_bytes = match b {
                                Some(bn) if bn.meta.kind == NodeKind::File => {
                                    Some(read_inode_bytes(self.meta.as_ref(), self.blob.as_ref(), &bn.meta)?)
                                }
                                _ => None,
                            };
                            let t_bytes =
                                read_inode_bytes(self.meta.as_ref(), self.blob.as_ref(), &tn.meta)?;
                            let s_bytes =
                                read_inode_bytes(self.meta.as_ref(), self.blob.as_ref(), &sn.meta)?;

                            if t_bytes == s_bytes {
                                if merge_metadata_three_way(
                                    b.map(|n| &n.meta),
                                    &tn.meta,
                                    &sn.meta,
                                )
                                .is_some()
                                {
                                    clean_merged_paths.push(path);
                                } else {
                                    let base_blob = self.stage_bytes_opt(
                                        b_bytes.as_deref(),
                                        &mut staged_blobs,
                                    )?;
                                    let target_blob =
                                        self.stage_bytes_opt(Some(&t_bytes), &mut staged_blobs)?;
                                    let source_blob =
                                        self.stage_bytes_opt(Some(&s_bytes), &mut staged_blobs)?;
                                    conflicts.push(StagedMergeConflict {
                                        path,
                                        kind: MergeConflictKind::MetadataConflict,
                                        base_blob,
                                        target_blob,
                                        source_blob,
                                        resolved: false,
                                        resolution_driver: None,
                                        resolved_blob: None,
                                        resolved_inline: None,
                                        keep_deleted: false,
                                    });
                                }
                                continue;
                            }

                            let is_binary = b_bytes.as_deref().is_some_and(is_binary_bytes)
                                || is_binary_bytes(&t_bytes)
                                || is_binary_bytes(&s_bytes);
                            let driver = self.drivers.resolve_driver_for_path(&path, is_binary);
                            match driver.merge_content(
                                &path,
                                b_bytes.as_deref(),
                                Some(&t_bytes),
                                Some(&s_bytes),
                            )? {
                                MergeDriverOutcome::Merged(merged) => {
                                    let _ = self.stage_bytes_opt(
                                        Some(&merged),
                                        &mut staged_blobs,
                                    )?;
                                    clean_merged_paths.push(path);
                                }
                                MergeDriverOutcome::Conflict { .. } => {
                                    let base_blob = self.stage_bytes_opt(
                                        b_bytes.as_deref(),
                                        &mut staged_blobs,
                                    )?;
                                    let target_blob =
                                        self.stage_bytes_opt(Some(&t_bytes), &mut staged_blobs)?;
                                    let source_blob =
                                        self.stage_bytes_opt(Some(&s_bytes), &mut staged_blobs)?;
                                    let kind = if b.is_none() {
                                        MergeConflictKind::AddAdd
                                    } else if is_binary {
                                        MergeConflictKind::BinaryConflict
                                    } else {
                                        MergeConflictKind::ContentOverlap
                                    };
                                    conflicts.push(StagedMergeConflict {
                                        path,
                                        kind,
                                        base_blob,
                                        target_blob,
                                        source_blob,
                                        resolved: false,
                                        resolution_driver: None,
                                        resolved_blob: None,
                                        resolved_inline: None,
                                        keep_deleted: false,
                                    });
                                }
                            }
                        }
                    }
                }
                (_, None, None) => {}
            }
        }

        if !staged_blobs.is_empty() {
            self.blob.sync_staged()?;
        }

        let session_id = MergeSessionId(self.meta.allocate_ids(1)?);
        let status = if conflicts.is_empty() {
            StagedMergeStatus::ReadyToCommit
        } else {
            StagedMergeStatus::InProgress
        };
        let session = StagedMergeSession {
            session_id,
            volume_id: branch.volume_id,
            target_branch,
            target_head_commit: branch.head_commit,
            target_epoch: branch.epoch,
            source_commit,
            base_commit,
            status,
            staged_blobs,
            conflicts,
            clean_merged_paths,
            created_ns: now_ns,
        };
        self.meta.put_merge_session(session.clone())?;

        let mut ev = AuditEvent::new(
            AuditAction::MergeBegin,
            AuditOutcome::Success,
            "merge-engine",
            format!(
                "begin merge {:?} -> {:?} ({} conflicts)",
                source_commit,
                target_branch,
                session.conflicts.len()
            ),
            now_ns,
        );
        ev.volume_id = Some(branch.volume_id);
        ev.branch_id = Some(target_branch);
        ev.commit_id = Some(source_commit);
        let _ = self.audit.record(ev);

        Ok(session)
    }

    pub fn get_session(
        &self,
        session_id: MergeSessionId,
    ) -> FsResult<Option<StagedMergeSession>> {
        self.meta.get_merge_session(session_id)
    }

    pub fn list_sessions(&self, branch: Option<BranchId>) -> FsResult<Vec<StagedMergeSession>> {
        self.meta.list_merge_sessions(branch)
    }

    /// Resolves a recorded conflict in a `StagedMergeSession` via manual bytes, a named
    /// `MergeDriver`, or `KeepDeleted`, and persists the updated session.
    pub fn resolve_conflict(
        &self,
        session_id: MergeSessionId,
        path: &str,
        resolution: ConflictResolution,
    ) -> FsResult<StagedMergeSession> {
        let mut session = self
            .meta
            .get_merge_session(session_id)?
            .ok_or(FsError::NotFound)?;
        if matches!(
            session.status,
            StagedMergeStatus::Committed | StagedMergeStatus::Aborted
        ) {
            return Err(FsError::Conflict(
                "cannot resolve conflict on finalized merge session".into(),
            ));
        }

        let conflict_idx = session
            .conflicts
            .iter()
            .position(|c| c.path == path)
            .ok_or(FsError::NotFound)?;

        let mut staged_blobs = session.staged_blobs.clone();
        let mut conflict = session.conflicts[conflict_idx].clone();

        match resolution {
            ConflictResolution::ManualBytes(bytes) => {
                let bid = self.stage_bytes_opt(Some(&bytes), &mut staged_blobs)?;
                self.blob.sync_staged()?;
                conflict.resolved = true;
                conflict.resolution_driver = Some("manual".to_string());
                conflict.resolved_blob = bid;
                conflict.resolved_inline = Some(bytes);
                conflict.keep_deleted = false;
            }
            ConflictResolution::KeepDeleted => {
                conflict.resolved = true;
                conflict.resolution_driver = Some("keep_deleted".to_string());
                conflict.resolved_blob = None;
                conflict.resolved_inline = None;
                conflict.keep_deleted = true;
            }
            ConflictResolution::Driver(driver_name) => {
                let driver = self
                    .drivers
                    .get_driver(&driver_name)
                    .ok_or_else(|| FsError::InvalidArgument(format!("unknown merge driver: {driver_name}")))?;

                if driver_name == "ours" && conflict.target_blob.is_none() && conflict.kind == MergeConflictKind::DeleteModify {
                    conflict.resolved = true;
                    conflict.resolution_driver = Some(driver_name);
                    conflict.resolved_blob = None;
                    conflict.resolved_inline = None;
                    conflict.keep_deleted = true;
                } else if driver_name == "theirs" && conflict.source_blob.is_none() && conflict.kind == MergeConflictKind::ModifyDelete {
                    conflict.resolved = true;
                    conflict.resolution_driver = Some(driver_name);
                    conflict.resolved_blob = None;
                    conflict.resolved_inline = None;
                    conflict.keep_deleted = true;
                } else {
                    let base = self.read_staged_blob_opt(conflict.base_blob)?;
                    let target = self.read_staged_blob_opt(conflict.target_blob)?;
                    let source = self.read_staged_blob_opt(conflict.source_blob)?;

                    match driver.merge_content(
                        path,
                        base.as_deref(),
                        target.as_deref(),
                        source.as_deref(),
                    )? {
                        MergeDriverOutcome::Merged(bytes) => {
                            let bid = self.stage_bytes_opt(Some(&bytes), &mut staged_blobs)?;
                            self.blob.sync_staged()?;
                            conflict.resolved = true;
                            conflict.resolution_driver = Some(driver_name);
                            conflict.resolved_blob = bid;
                            conflict.resolved_inline = Some(bytes);
                            conflict.keep_deleted = false;
                        }
                        MergeDriverOutcome::Conflict { .. } => {
                            return Err(FsError::MergeConflict(format!(
                                "driver '{}' could not resolve conflict at {}",
                                driver_name, path
                            )));
                        }
                    }
                }
            }
        }

        session.staged_blobs = staged_blobs;
        session.conflicts[conflict_idx] = conflict;
        session.status = if session.conflicts.iter().all(|c| c.resolved) {
            StagedMergeStatus::ReadyToCommit
        } else {
            StagedMergeStatus::InProgress
        };
        self.meta.put_merge_session(session.clone())?;
        Ok(session)
    }

    /// Aborts a staged merge session, retiring staged blobs without modifying target `HEAD` (`INV-016`).
    pub fn abort_merge(
        &self,
        session_id: MergeSessionId,
        now_ns: u64,
    ) -> FsResult<StagedMergeSession> {
        let mut session = self
            .meta
            .get_merge_session(session_id)?
            .ok_or(FsError::NotFound)?;
        if session.status == StagedMergeStatus::Committed {
            return Err(FsError::Conflict(
                "cannot abort an already committed merge session".into(),
            ));
        }

        for &bid in &session.staged_blobs {
            if let Some(obj) = self.meta.get_object(bid)? {
                if obj.state == BlobState::Staged {
                    let _ = self.meta.transition_object_state(
                        bid,
                        BlobState::Staged,
                        BlobState::Retired,
                    );
                }
            }
        }

        session.status = StagedMergeStatus::Aborted;
        let _ = self.meta.delete_merge_session(session_id)?;

        let mut ev = AuditEvent::new(
            AuditAction::MergeAbort,
            AuditOutcome::Success,
            "merge-engine",
            format!("aborted merge session {:?}", session_id),
            now_ns,
        );
        ev.volume_id = Some(session.volume_id);
        ev.branch_id = Some(session.target_branch);
        ev.commit_id = Some(session.source_commit);
        let _ = self.audit.record(ev);

        Ok(session)
    }

    /// Commits a resolved `StagedMergeSession`, verifying target `(head_commit, epoch)`
    /// has not diverged, materializing the merged tree, and publishing a two-parent `CommitNode`.
    pub fn commit_merge(
        &self,
        session_id: MergeSessionId,
        message: Option<String>,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let session = self
            .meta
            .get_merge_session(session_id)?
            .ok_or(FsError::NotFound)?;
        if matches!(
            session.status,
            StagedMergeStatus::Committed | StagedMergeStatus::Aborted
        ) {
            return Err(FsError::Conflict(
                "merge session already finalized".into(),
            ));
        }

        let unresolved = session.conflicts.iter().filter(|c| !c.resolved).count();
        if unresolved > 0 {
            return Err(FsError::MergeConflict(format!(
                "{unresolved} unresolved conflict(s) remain"
            )));
        }

        let branch = self
            .meta
            .get_branch(session.target_branch)?
            .ok_or(FsError::NotFound)?;
        if branch.epoch != session.target_epoch {
            return Err(FsError::StaleEpoch);
        }
        if branch.head_commit != session.target_head_commit {
            return Err(FsError::Conflict(format!(
                "target branch {:?} head {:?} diverged from staged {:?}",
                session.target_branch, branch.head_commit, session.target_head_commit
            )));
        }

        let base_tree = match session.base_commit {
            Some(cid) => Some(materialize_commit_tree(self.meta.as_ref(), cid)?),
            None => None,
        };
        let target_tree =
            materialize_commit_tree(self.meta.as_ref(), session.target_head_commit)?;
        let source_tree = materialize_commit_tree(self.meta.as_ref(), session.source_commit)?;

        let conflict_map: HashMap<&str, &StagedMergeConflict> = session
            .conflicts
            .iter()
            .map(|c| (c.path.as_str(), c))
            .collect();

        let mut all_paths: BTreeSet<String> = BTreeSet::new();
        if let Some(ref bt) = base_tree {
            all_paths.extend(bt.nodes.keys().cloned());
        }
        all_paths.extend(target_tree.nodes.keys().cloned());
        all_paths.extend(source_tree.nodes.keys().cloned());

        // Compute desired final nodes keyed by path
        let mut desired: BTreeMap<String, DesiredNode> = BTreeMap::new();
        let mut used_blobs: HashSet<BlobId> = HashSet::new();

        for path in all_paths {
            let b = base_tree.as_ref().and_then(|t| t.nodes.get(&path));
            let t = target_tree.nodes.get(&path);
            let s = source_tree.nodes.get(&path);

            if let Some(c) = conflict_map.get(path.as_str()) {
                if c.keep_deleted {
                    continue;
                }
                if let Some(bid) = c.resolved_blob {
                    used_blobs.insert(bid);
                    let template = t.or(s).or(b).map(|n| &n.meta);
                    let mut meta = match template {
                        Some(m) if m.kind == NodeKind::File => m.clone(),
                        _ => InodeMeta::new_file(InodeId(0), Generation(1), 0o644, now_ns),
                    };
                    let size = c
                        .resolved_inline
                        .as_ref()
                        .map(|v| v.len() as u64)
                        .or_else(|| self.meta.get_object(bid).ok().flatten().map(|o| o.size))
                        .unwrap_or(0);
                    meta.kind = NodeKind::File;
                    meta.size = size;
                    meta.inline_data = None;
                    meta.extents = if size > 0 {
                        vec![ExtentEntry {
                            logical_offset: 0,
                            blob_id: bid,
                            blob_offset: 0,
                            len: size,
                        }]
                    } else {
                        Vec::new()
                    };
                    meta.symlink_target = None;
                    meta.content_rev.0 += 1;
                    meta.mtime_ns = now_ns;
                    meta.ctime_ns = now_ns;
                    desired.insert(
                        path,
                        DesiredNode {
                            meta,
                            reusable_target_ino: t.map(|tn| tn.meta.id),
                            hardlink_source_ino: None,
                        },
                    );
                } else if let Some(ref bytes) = c.resolved_inline {
                    let mut meta = t
                        .or(s)
                        .or(b)
                        .map(|n| n.meta.clone())
                        .unwrap_or_else(|| InodeMeta::new_file(InodeId(0), Generation(1), 0o644, now_ns));
                    meta.kind = NodeKind::File;
                    meta.size = bytes.len() as u64;
                    meta.inline_data = Some(bytes.clone());
                    meta.extents.clear();
                    meta.symlink_target = None;
                    meta.content_rev.0 += 1;
                    meta.mtime_ns = now_ns;
                    meta.ctime_ns = now_ns;
                    desired.insert(
                        path,
                        DesiredNode {
                            meta,
                            reusable_target_ino: t.map(|tn| tn.meta.id),
                            hardlink_source_ino: None,
                        },
                    );
                } else if c.resolution_driver.as_deref() == Some("ours") {
                    if let Some(tn) = t {
                        desired.insert(
                            path,
                            DesiredNode::from_existing(tn, true),
                        );
                    }
                } else if c.resolution_driver.as_deref() == Some("theirs") {
                    if let Some(sn) = s {
                        desired.insert(
                            path,
                            DesiredNode::from_existing(sn, false),
                        );
                    }
                }
                continue;
            }

            // Non-conflicting path: deterministic 3-way merge
            if nodes_semantically_equal(self.meta.as_ref(), self.blob.as_ref(), t, s)? {
                if let Some(tn) = t {
                    desired.insert(path, DesiredNode::from_existing(tn, true));
                }
            } else if nodes_semantically_equal(self.meta.as_ref(), self.blob.as_ref(), b, t)? {
                if let Some(sn) = s {
                    desired.insert(path, DesiredNode::from_existing(sn, false));
                }
            } else if nodes_semantically_equal(self.meta.as_ref(), self.blob.as_ref(), b, s)? {
                if let Some(tn) = t {
                    desired.insert(path, DesiredNode::from_existing(tn, true));
                }
            } else if let (Some(tn), Some(sn)) = (t, s) {
                match tn.meta.kind {
                    NodeKind::Dir | NodeKind::Symlink => {
                        let merged_meta =
                            merge_metadata_three_way(b.map(|n| &n.meta), &tn.meta, &sn.meta)
                                .unwrap_or_else(|| tn.meta.clone());
                        desired.insert(
                            path,
                            DesiredNode {
                                meta: merged_meta,
                                reusable_target_ino: Some(tn.meta.id),
                                hardlink_source_ino: None,
                            },
                        );
                    }
                    NodeKind::File => {
                        let b_bytes = match b {
                            Some(bn) if bn.meta.kind == NodeKind::File => Some(read_inode_bytes(
                                self.meta.as_ref(),
                                self.blob.as_ref(),
                                &bn.meta,
                            )?),
                            _ => None,
                        };
                        let t_bytes =
                            read_inode_bytes(self.meta.as_ref(), self.blob.as_ref(), &tn.meta)?;
                        let s_bytes =
                            read_inode_bytes(self.meta.as_ref(), self.blob.as_ref(), &sn.meta)?;
                        let merged = if t_bytes == s_bytes {
                            t_bytes
                        } else {
                            let is_binary = b_bytes.as_deref().is_some_and(is_binary_bytes)
                                || is_binary_bytes(&t_bytes)
                                || is_binary_bytes(&s_bytes);
                            let driver = self.drivers.resolve_driver_for_path(&path, is_binary);
                            match driver.merge_content(
                                &path,
                                b_bytes.as_deref(),
                                Some(&t_bytes),
                                Some(&s_bytes),
                            )? {
                                MergeDriverOutcome::Merged(bytes) => bytes,
                                MergeDriverOutcome::Conflict { .. } => {
                                    return Err(FsError::MergeConflict(format!(
                                        "auto-merged path {path} conflicted on commit"
                                    )));
                                }
                            }
                        };
                        let mut meta =
                            merge_metadata_three_way(b.map(|n| &n.meta), &tn.meta, &sn.meta)
                                .unwrap_or_else(|| tn.meta.clone());
                        meta.size = merged.len() as u64;
                        if merged.len() <= self.inline_threshold {
                            meta.inline_data = Some(merged);
                            meta.extents.clear();
                        } else {
                            let bid = self.blob.allocate_blob_id();
                            let loc = self.blob.write_blob(
                                bid,
                                &merged,
                                ReserveClass::UserWrite,
                            )?;
                            self.blob.sync_staged()?;
                            self.meta.put_object(ObjectRecord {
                                blob_id: bid,
                                state: BlobState::Published,
                                location: loc,
                                size: merged.len() as u64,
                                exclusive_workspace_id: None,
                                created_rev: 0,
                                storage_tier: Default::default(),
                                content_hash: None,
                                security_domain: None,
                            })?;
                            meta.inline_data = None;
                            meta.extents = vec![ExtentEntry {
                                logical_offset: 0,
                                blob_id: bid,
                                blob_offset: 0,
                                len: merged.len() as u64,
                            }];
                            used_blobs.insert(bid);
                        }
                        meta.content_rev.0 += 1;
                        meta.mtime_ns = now_ns;
                        meta.ctime_ns = now_ns;
                        desired.insert(
                            path,
                            DesiredNode {
                                meta,
                                reusable_target_ino: Some(tn.meta.id),
                                hardlink_source_ino: None,
                            },
                        );
                    }
                }
            }
        }

        // Ensure every ancestor directory exists for all desired paths
        let path_list: Vec<String> = desired.keys().cloned().collect();
        for p in path_list {
            let mut cur = p.as_str();
            while let Some((parent, _)) = cur.rsplit_once('/') {
                if parent.is_empty() {
                    break;
                }
                if !desired.contains_key(parent) {
                    let reused = target_tree
                        .nodes
                        .get(parent)
                        .filter(|n| n.meta.kind == NodeKind::Dir)
                        .map(|n| n.meta.id);
                    desired.insert(
                        parent.to_string(),
                        DesiredNode {
                            meta: InodeMeta::new_dir(InodeId(0), Generation(1), 0o755, now_ns),
                            reusable_target_ino: reused,
                            hardlink_source_ino: None,
                        },
                    );
                }
                cur = parent;
            }
        }

        // Transition used staged blobs to Published before committing metadata
        for &bid in &used_blobs {
            if let Some(obj) = self.meta.get_object(bid)? {
                if obj.state == BlobState::Staged {
                    let _ = self.meta.transition_object_state(
                        bid,
                        BlobState::Staged,
                        BlobState::Published,
                    )?;
                }
            }
        }

        // Materialize inodes & dentries and compute diff against target_tree
        let (ops, summary) = self.build_materialization_ops(
            &target_tree,
            &desired,
            &session.staged_blobs,
            &used_blobs,
            now_ns,
        )?;

        let durability = if self.meta.capabilities().durable_persistence {
            DurabilityMode::Durable
        } else {
            DurabilityMode::Writeback
        };
        let checks = vec![ReadCheck::BranchEpochMatches(
            session.target_branch,
            session.target_epoch,
        )];
        let op_id = fs_core::OperationId(self.meta.allocate_ids(1)?);
        let payload_digest = MutationPlan::compute_digest(
            session.target_branch,
            session.target_epoch,
            &checks,
            &ops,
        );
        match self.meta.apply_plan(MutationPlan {
            op_id,
            payload_digest,
            branch_id: session.target_branch,
            expected_epoch: session.target_epoch,
            durability,
            checks,
            ops,
        })? {
            fs_core::CommitOutcome::Committed { .. } => {}
            fs_core::CommitOutcome::Conflict { reason }
            | fs_core::CommitOutcome::Aborted { reason } => {
                return Err(FsError::Conflict(reason));
            }
            fs_core::CommitOutcome::Unknown { op_id } => {
                return Err(FsError::UnknownOutcome(op_id));
            }
        }

        let commit_msg = message.or_else(|| {
            Some(format!(
                "merge {:?} into {:?}",
                session.source_commit, session.target_branch
            ))
        });
        let node = self.meta.publish_merge_commit(
            session.volume_id,
            session.target_branch,
            vec![session.target_head_commit, session.source_commit],
            commit_msg,
            summary,
            now_ns,
        )?;

        let _ = self.meta.delete_merge_session(session_id)?;

        let mut ev = AuditEvent::new(
            AuditAction::MergeCommit,
            AuditOutcome::Success,
            "merge-engine",
            format!(
                "committed merge {:?} -> {:?} ({:?})",
                session.source_commit, session.target_branch, node.id
            ),
            now_ns,
        );
        ev.volume_id = Some(session.volume_id);
        ev.branch_id = Some(session.target_branch);
        ev.commit_id = Some(node.id);
        let _ = self.audit.record(ev);

        Ok(node)
    }

    fn stage_optional_node_blob(
        &self,
        node: Option<&MaterializedNode>,
        staged_blobs: &mut Vec<BlobId>,
    ) -> FsResult<Option<BlobId>> {
        let Some(n) = node else {
            return Ok(None);
        };
        if n.meta.kind != NodeKind::File {
            return Ok(None);
        }
        let bytes = read_inode_bytes(self.meta.as_ref(), self.blob.as_ref(), &n.meta)?;
        self.stage_bytes_opt(Some(&bytes), staged_blobs)
    }

    fn stage_bytes_opt(
        &self,
        bytes: Option<&[u8]>,
        staged_blobs: &mut Vec<BlobId>,
    ) -> FsResult<Option<BlobId>> {
        let Some(data) = bytes else {
            return Ok(None);
        };
        let bid = self.blob.allocate_blob_id();
        let loc = self
            .blob
            .write_blob(bid, data, ReserveClass::UserWrite)?;
        self.meta.put_object(ObjectRecord {
            blob_id: bid,
            state: BlobState::Staged,
            location: loc,
            size: data.len() as u64,
            exclusive_workspace_id: None,
            created_rev: 0,
            storage_tier: Default::default(),
            content_hash: None,
            security_domain: None,
        })?;
        staged_blobs.push(bid);
        Ok(Some(bid))
    }

    fn read_staged_blob_opt(&self, bid: Option<BlobId>) -> FsResult<Option<Vec<u8>>> {
        let Some(id) = bid else {
            return Ok(None);
        };
        let obj = self.meta.get_object(id)?.ok_or(FsError::NotFound)?;
        let bytes = self.blob.read_blob(&obj.location)?;
        Ok(Some(bytes.to_vec()))
    }

    fn build_materialization_ops(
        &self,
        target_tree: &MaterializedTree,
        desired: &BTreeMap<String, DesiredNode>,
        staged_blobs: &[BlobId],
        used_blobs: &HashSet<BlobId>,
        now_ns: u64,
    ) -> FsResult<(Vec<MetaOp>, ChangeSummary)> {
        let mut new_inodes: BTreeMap<u64, InodeMeta> = BTreeMap::new();
        let mut root_meta = target_tree.root.clone();
        root_meta.mtime_ns = now_ns;
        root_meta.ctime_ns = now_ns;
        new_inodes.insert(ROOT_INODE_ID.0, root_meta);

        let mut path_to_ino: BTreeMap<String, InodeId> = BTreeMap::new();
        path_to_ino.insert("/".to_string(), ROOT_INODE_ID);

        // Preserve hardlink groups coming purely from source or target when multiple paths share an inode
        let mut source_hl_ino_map: HashMap<u64, InodeId> = HashMap::new();
        let mut assigned_inos: HashSet<u64> = HashSet::new();
        assigned_inos.insert(ROOT_INODE_ID.0);

        for (path, dn) in desired {
            let ino = if let Some(reused) = dn.reusable_target_ino {
                if assigned_inos.insert(reused.0) {
                    reused
                } else {
                    InodeId(self.meta.allocate_ids(1)?)
                }
            } else if let Some(src_ino) = dn.hardlink_source_ino {
                if let Some(&mapped) = source_hl_ino_map.get(&src_ino.0) {
                    mapped
                } else {
                    let fresh = InodeId(self.meta.allocate_ids(1)?);
                    assigned_inos.insert(fresh.0);
                    source_hl_ino_map.insert(src_ino.0, fresh);
                    fresh
                }
            } else {
                let fresh = InodeId(self.meta.allocate_ids(1)?);
                assigned_inos.insert(fresh.0);
                fresh
            };

            path_to_ino.insert(path.clone(), ino);
            let mut meta = dn.meta.clone();
            meta.id = ino;
            new_inodes.entry(ino.0).or_insert(meta);
        }

        // Build dentries & recompute nlink accurately
        let mut new_dentries: BTreeMap<(u64, String), u64> = BTreeMap::new();
        let mut link_counts: HashMap<u64, u32> = HashMap::new();
        for (path, &child_ino) in &path_to_ino {
            if path == "/" {
                continue;
            }
            let (parent_path, name) = split_parent_name(path);
            let parent_ino = path_to_ino[parent_path];
            new_dentries.insert((parent_ino.0, name.to_string()), child_ino.0);
            *link_counts.entry(child_ino.0).or_insert(0) += 1;
        }

        for (ino_id, meta) in new_inodes.iter_mut() {
            if meta.kind == NodeKind::Dir {
                meta.nlink = 1;
            } else {
                meta.nlink = link_counts.get(ino_id).copied().unwrap_or(1);
            }
        }

        // Old dentries and inodes in target_tree
        let mut old_dentries: BTreeMap<(u64, String), u64> = BTreeMap::new();
        let mut old_inodes: HashSet<u64> = HashSet::new();
        old_inodes.insert(ROOT_INODE_ID.0);
        for (path, n) in &target_tree.nodes {
            old_inodes.insert(n.meta.id.0);
            let (parent_path, name) = split_parent_name(path);
            let parent_ino = if parent_path == "/" {
                ROOT_INODE_ID.0
            } else {
                target_tree
                    .nodes
                    .get(parent_path)
                    .map(|pn| pn.meta.id.0)
                    .unwrap_or(ROOT_INODE_ID.0)
            };
            old_dentries.insert((parent_ino, name.to_string()), n.meta.id.0);
        }

        let mut ops = Vec::new();
        let mut summary = ChangeSummary::default();

        for (key, _) in &old_dentries {
            if !new_dentries.contains_key(key) {
                ops.push(MetaOp::DeleteDentry {
                    parent: InodeId(key.0),
                    name: key.1.clone(),
                });
            }
        }
        for &old_ino in &old_inodes {
            if !new_inodes.contains_key(&old_ino) {
                ops.push(MetaOp::DeleteInode(InodeId(old_ino)));
            }
        }
        for meta in new_inodes.values() {
            ops.push(MetaOp::PutInode(meta.clone()));
        }
        for ((parent, name), &target) in &new_dentries {
            if old_dentries.get(&(*parent, name.clone())) != Some(&target) {
                ops.push(MetaOp::PutDentry {
                    parent: InodeId(*parent),
                    name: name.clone(),
                    target: InodeId(target),
                });
            }
        }
        for &bid in staged_blobs {
            if !used_blobs.contains(&bid) {
                ops.push(MetaOp::MarkBlobRetired(bid));
            }
        }

        for path in desired.keys() {
            if !target_tree.nodes.contains_key(path) {
                summary.created += 1;
                summary.touched_paths.push(path.clone());
            } else if target_tree.nodes.get(path).map(|n| &n.meta)
                != desired.get(path).map(|d| &d.meta)
            {
                summary.modified += 1;
                summary.touched_paths.push(path.clone());
            }
        }
        for path in target_tree.nodes.keys() {
            if !desired.contains_key(path) {
                summary.removed += 1;
                summary.touched_paths.push(path.clone());
            }
        }

        Ok((ops, summary))
    }
}

#[derive(Debug, Clone)]
struct DesiredNode {
    meta: InodeMeta,
    reusable_target_ino: Option<InodeId>,
    hardlink_source_ino: Option<InodeId>,
}

impl DesiredNode {
    fn from_existing(node: &MaterializedNode, is_target: bool) -> Self {
        Self {
            meta: node.meta.clone(),
            reusable_target_ino: if is_target { Some(node.meta.id) } else { None },
            hardlink_source_ino: if !is_target && !node.hardlink_peers.is_empty() {
                Some(node.meta.id)
            } else {
                None
            },
        }
    }
}

fn split_parent_name(path: &str) -> (&str, &str) {
    match path.rsplit_once('/') {
        Some(("", name)) => ("/", name),
        Some((parent, name)) => (parent, name),
        None => ("/", path),
    }
}

fn nodes_semantically_equal(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    a: Option<&MaterializedNode>,
    b: Option<&MaterializedNode>,
) -> FsResult<bool> {
    match (a, b) {
        (None, None) => Ok(true),
        (Some(_), None) | (None, Some(_)) => Ok(false),
        (Some(an), Some(bn)) => {
            if an.meta.kind != bn.meta.kind
                || an.meta.mode != bn.meta.mode
                || an.meta.uid != bn.meta.uid
                || an.meta.gid != bn.meta.gid
                || an.meta.xattrs != bn.meta.xattrs
                || an.meta.symlink_target != bn.meta.symlink_target
                || an.hardlink_peers != bn.hardlink_peers
            {
                return Ok(false);
            }
            if an.meta.kind == NodeKind::File {
                return crate::diff::file_content_equal(meta, blob, &an.meta, &bn.meta);
            }
            Ok(true)
        }
    }
}

fn merge_metadata_three_way(
    base: Option<&InodeMeta>,
    target: &InodeMeta,
    source: &InodeMeta,
) -> Option<InodeMeta> {
    let mut merged = target.clone();
    if let Some(b) = base {
        if target.mode != source.mode {
            if b.mode == target.mode {
                merged.mode = source.mode;
            } else if b.mode != source.mode {
                return None;
            }
        }
        if target.uid != source.uid {
            if b.uid == target.uid {
                merged.uid = source.uid;
            } else if b.uid != source.uid {
                return None;
            }
        }
        if target.gid != source.gid {
            if b.gid == target.gid {
                merged.gid = source.gid;
            } else if b.gid != source.gid {
                return None;
            }
        }
        if target.xattrs != source.xattrs {
            let mut keys: BTreeSet<&str> = BTreeSet::new();
            keys.extend(b.xattrs.keys().map(String::as_str));
            keys.extend(target.xattrs.keys().map(String::as_str));
            keys.extend(source.xattrs.keys().map(String::as_str));
            let mut out_xattrs = BTreeMap::new();
            for k in keys {
                let bv = b.xattrs.get(k);
                let tv = target.xattrs.get(k);
                let sv = source.xattrs.get(k);
                let chosen = if tv == sv {
                    tv
                } else if bv == tv {
                    sv
                } else if bv == sv {
                    tv
                } else {
                    return None;
                };
                if let Some(v) = chosen {
                    out_xattrs.insert(k.to_string(), v.clone());
                }
            }
            merged.xattrs = out_xattrs;
        }
    } else if target.mode != source.mode
        || target.uid != source.uid
        || target.gid != source.gid
        || target.xattrs != source.xattrs
    {
        return None;
    }
    Some(merged)
}

fn is_binary_bytes(bytes: &[u8]) -> bool {
    bytes.contains(&0) || std::str::from_utf8(bytes).is_err()
}

#[derive(Debug, Clone)]
struct DiffHunk<'a> {
    base_start: usize,
    base_end: usize,
    replacement: Vec<&'a str>,
}

fn split_lines_keep_newline(s: &str) -> Vec<&str> {
    if s.is_empty() {
        return Vec::new();
    }
    s.split_inclusive('\n').collect()
}

fn compute_diff_hunks<'a>(base: &[&'a str], side: &[&'a str]) -> Vec<DiffHunk<'a>> {
    let n = base.len();
    let m = side.len();
    let mut dp = vec![vec![0usize; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            dp[i][j] = if base[i] == side[j] {
                dp[i + 1][j + 1] + 1
            } else {
                dp[i + 1][j].max(dp[i][j + 1])
            };
        }
    }

    let mut matches: Vec<(usize, usize)> = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < n && j < m {
        if base[i] == side[j] {
            matches.push((i, j));
            i += 1;
            j += 1;
        } else if dp[i + 1][j] >= dp[i][j + 1] {
            i += 1;
        } else {
            j += 1;
        }
    }

    let mut hunks = Vec::new();
    let (mut bi, mut sj) = (0usize, 0usize);
    for (mi, mj) in matches {
        if bi < mi || sj < mj {
            hunks.push(DiffHunk {
                base_start: bi,
                base_end: mi,
                replacement: side[sj..mj].to_vec(),
            });
        }
        bi = mi + 1;
        sj = mj + 1;
    }
    if bi < n || sj < m {
        hunks.push(DiffHunk {
            base_start: bi,
            base_end: n,
            replacement: side[sj..m].to_vec(),
        });
    }
    hunks
}

fn hunks_overlap(a: &DiffHunk<'_>, b: &DiffHunk<'_>) -> bool {
    let a_ins = a.base_start == a.base_end;
    let b_ins = b.base_start == b.base_end;
    if a_ins && b_ins {
        return a.base_start == b.base_start;
    }
    if a_ins {
        return b.base_start <= a.base_start && a.base_start < b.base_end;
    }
    if b_ins {
        return a.base_start <= b.base_start && b.base_start < a.base_end;
    }
    a.base_start.max(b.base_start) < a.base_end.min(b.base_end)
}

fn render_hunk_slice<'a>(
    base: &[&'a str],
    hunks: &[DiffHunk<'a>],
    start: usize,
    end: usize,
) -> Vec<&'a str> {
    let mut out = Vec::new();
    let mut pos = start;
    for h in hunks {
        if h.base_end < start {
            continue;
        }
        if h.base_start > end {
            break;
        }
        if h.base_start == h.base_end && (h.base_start < start || h.base_start > end) {
            continue;
        }
        while pos < h.base_start {
            out.push(base[pos]);
            pos += 1;
        }
        out.extend_from_slice(&h.replacement);
        pos = h.base_end;
    }
    while pos < end {
        out.push(base[pos]);
        pos += 1;
    }
    out
}

fn three_way_line_merge(base_s: &str, target_s: &str, source_s: &str) -> MergeDriverOutcome {
    let base = split_lines_keep_newline(base_s);
    let target = split_lines_keep_newline(target_s);
    let source = split_lines_keep_newline(source_s);

    let hunks_t = compute_diff_hunks(&base, &target);
    let hunks_s = compute_diff_hunks(&base, &source);

    let mut out = String::new();
    let mut has_conflict = false;
    let mut base_pos = 0usize;
    let mut ti = 0usize;
    let mut si = 0usize;

    while ti < hunks_t.len() || si < hunks_s.len() {
        let take_t_only = match (hunks_t.get(ti), hunks_s.get(si)) {
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some(ht), Some(hs)) => !hunks_overlap(ht, hs) && ht.base_start < hs.base_start,
            (None, None) => break,
        };
        let take_s_only = match (hunks_t.get(ti), hunks_s.get(si)) {
            (None, Some(_)) => true,
            (Some(_), None) => false,
            (Some(ht), Some(hs)) => !hunks_overlap(ht, hs) && hs.base_start < ht.base_start,
            (None, None) => false,
        };

        if take_t_only {
            let ht = &hunks_t[ti];
            while base_pos < ht.base_start {
                out.push_str(base[base_pos]);
                base_pos += 1;
            }
            for line in &ht.replacement {
                out.push_str(line);
            }
            base_pos = ht.base_end;
            ti += 1;
        } else if take_s_only {
            let hs = &hunks_s[si];
            while base_pos < hs.base_start {
                out.push_str(base[base_pos]);
                base_pos += 1;
            }
            for line in &hs.replacement {
                out.push_str(line);
            }
            base_pos = hs.base_end;
            si += 1;
        } else {
            // Overlapping cluster
            let t_start_idx = ti;
            let s_start_idx = si;
            let mut cluster_start = hunks_t[ti].base_start.min(hunks_s[si].base_start);
            let mut cluster_end = hunks_t[ti].base_end.max(hunks_s[si].base_end);
            ti += 1;
            si += 1;

            loop {
                let mut expanded = false;
                if let Some(ht) = hunks_t.get(ti) {
                    if ht.base_start < cluster_end
                        || (ht.base_start == ht.base_end && ht.base_start <= cluster_end)
                    {
                        cluster_start = cluster_start.min(ht.base_start);
                        cluster_end = cluster_end.max(ht.base_end);
                        ti += 1;
                        expanded = true;
                    }
                }
                if let Some(hs) = hunks_s.get(si) {
                    if hs.base_start < cluster_end
                        || (hs.base_start == hs.base_end && hs.base_start <= cluster_end)
                    {
                        cluster_start = cluster_start.min(hs.base_start);
                        cluster_end = cluster_end.max(hs.base_end);
                        si += 1;
                        expanded = true;
                    }
                }
                if !expanded {
                    break;
                }
            }

            while base_pos < cluster_start {
                out.push_str(base[base_pos]);
                base_pos += 1;
            }

            let t_lines = render_hunk_slice(
                &base,
                &hunks_t[t_start_idx..ti],
                cluster_start,
                cluster_end,
            );
            let s_lines = render_hunk_slice(
                &base,
                &hunks_s[s_start_idx..si],
                cluster_start,
                cluster_end,
            );

            if t_lines == s_lines {
                for line in t_lines {
                    out.push_str(line);
                }
            } else {
                has_conflict = true;
                out.push_str("<<<<<<< target\n");
                for line in t_lines {
                    out.push_str(line);
                    if !line.ends_with('\n') {
                        out.push('\n');
                    }
                }
                out.push_str("=======\n");
                for line in s_lines {
                    out.push_str(line);
                    if !line.ends_with('\n') {
                        out.push('\n');
                    }
                }
                out.push_str(">>>>>>> source\n");
            }
            base_pos = cluster_end;
        }
    }

    while base_pos < base.len() {
        out.push_str(base[base_pos]);
        base_pos += 1;
    }

    if has_conflict {
        MergeDriverOutcome::Conflict {
            marker_preview: Some(out.into_bytes()),
        }
    } else {
        MergeDriverOutcome::Merged(out.into_bytes())
    }
}
