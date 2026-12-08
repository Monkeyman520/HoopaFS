use std::collections::{BTreeMap, BTreeSet, HashMap};

use fs_core::{
    BlobStore, BranchId, CommitId, ContentRevision, FsError, FsResult, InodeId, InodeMeta,
    MetadataStore, NodeKind, ROOT_INODE_ID,
};
use serde::{Deserialize, Serialize};

/// Classification of a single path-level difference between two trees (`VER-008`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DiffEntryKind {
    Added,
    Removed,
    Modified,
    TypeChanged,
    MetadataChanged,
}

/// Detailed path difference entry produced by `compute_commit_diff` / `compute_branch_diff`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffEntry {
    pub path: String,
    pub kind: DiffEntryKind,
    pub base_node_kind: Option<NodeKind>,
    pub target_node_kind: Option<NodeKind>,
    pub base_inode: Option<InodeId>,
    pub target_inode: Option<InodeId>,
    pub base_size: Option<u64>,
    pub target_size: Option<u64>,
    pub base_content_rev: Option<ContentRevision>,
    pub target_content_rev: Option<ContentRevision>,
    pub base_mode: Option<u32>,
    pub target_mode: Option<u32>,
    pub base_symlink_target: Option<String>,
    pub target_symlink_target: Option<String>,
    pub base_hardlink_targets: Vec<String>,
    pub target_hardlink_targets: Vec<String>,
    pub base_xattrs: Option<BTreeMap<String, Vec<u8>>>,
    pub target_xattrs: Option<BTreeMap<String, Vec<u8>>>,
    pub metadata_changes: Vec<String>,
    pub renamed_from: Option<String>,
    pub renamed_to: Option<String>,
}

/// Structured diff report comparing two commits or branches (`VER-008`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffReport {
    pub base_commit: Option<CommitId>,
    pub target_commit: Option<CommitId>,
    pub base_branch: Option<BranchId>,
    pub target_branch: Option<BranchId>,
    pub entries: Vec<DiffEntry>,
    pub renames: Vec<(String, String)>,
}

impl DiffReport {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn get(&self, path: &str) -> Option<&DiffEntry> {
        self.entries.iter().find(|e| e.path == path)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MaterializedNode {
    pub path: String,
    pub meta: InodeMeta,
    pub hardlink_peers: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct MaterializedTree {
    pub root: InodeMeta,
    pub nodes: BTreeMap<String, MaterializedNode>,
}

pub(crate) fn materialize_commit_tree(
    meta: &dyn MetadataStore,
    commit: CommitId,
) -> FsResult<MaterializedTree> {
    let export = meta.export_commit_tree(commit)?;
    let inode_map: HashMap<u64, InodeMeta> =
        export.inodes.into_iter().map(|m| (m.id.0, m)).collect();
    let root = inode_map
        .get(&ROOT_INODE_ID.0)
        .cloned()
        .ok_or(FsError::NotFound)?;

    let mut children: BTreeMap<u64, BTreeMap<String, u64>> = BTreeMap::new();
    for d in export.dentries {
        children
            .entry(d.parent.0)
            .or_default()
            .insert(d.name, d.target.0);
    }

    let mut raw_nodes: BTreeMap<String, InodeMeta> = BTreeMap::new();
    let mut visited_dirs = BTreeSet::new();
    walk_exported_tree(
        ROOT_INODE_ID.0,
        "",
        &inode_map,
        &children,
        &mut visited_dirs,
        &mut raw_nodes,
    );

    Ok(finalize_materialized_tree(root, raw_nodes))
}

fn walk_exported_tree(
    dir_ino: u64,
    prefix: &str,
    inode_map: &HashMap<u64, InodeMeta>,
    children: &BTreeMap<u64, BTreeMap<String, u64>>,
    visited_dirs: &mut BTreeSet<u64>,
    out: &mut BTreeMap<String, InodeMeta>,
) {
    if !visited_dirs.insert(dir_ino) {
        return;
    }
    let Some(entries) = children.get(&dir_ino) else {
        return;
    };
    for (name, &target_ino) in entries {
        let Some(meta) = inode_map.get(&target_ino) else {
            continue;
        };
        if meta.overlay_whiteout {
            continue;
        }
        let full_path = if prefix.is_empty() {
            format!("/{name}")
        } else {
            format!("{prefix}/{name}")
        };
        let is_dir = meta.kind == NodeKind::Dir;
        out.insert(full_path.clone(), meta.clone());
        if is_dir {
            walk_exported_tree(
                target_ino,
                &full_path,
                inode_map,
                children,
                visited_dirs,
                out,
            );
        }
    }
}

pub(crate) fn materialize_branch_tree(
    meta: &dyn MetadataStore,
    branch: BranchId,
) -> FsResult<MaterializedTree> {
    let root = meta
        .get_inode(branch, ROOT_INODE_ID)?
        .ok_or(FsError::NotFound)?;
    let mut raw_nodes: BTreeMap<String, InodeMeta> = BTreeMap::new();
    let mut visited_dirs = BTreeSet::new();
    walk_branch_tree(meta, branch, ROOT_INODE_ID, "", &mut visited_dirs, &mut raw_nodes)?;
    Ok(finalize_materialized_tree(root, raw_nodes))
}

fn walk_branch_tree(
    meta: &dyn MetadataStore,
    branch: BranchId,
    dir_ino: InodeId,
    prefix: &str,
    visited_dirs: &mut BTreeSet<u64>,
    out: &mut BTreeMap<String, InodeMeta>,
) -> FsResult<()> {
    if !visited_dirs.insert(dir_ino.0) {
        return Ok(());
    }
    let mut cookie = None;
    loop {
        let page = meta.readdir(branch, dir_ino, cookie.as_ref(), 256)?;
        for d in &page.entries {
            let Some(node) = meta.get_inode(branch, d.inode_id)? else {
                continue;
            };
            if node.overlay_whiteout {
                continue;
            }
            let full_path = if prefix.is_empty() {
                format!("/{}", d.name)
            } else {
                format!("{prefix}/{}", d.name)
            };
            let is_dir = node.kind == NodeKind::Dir;
            out.insert(full_path.clone(), node);
            if is_dir {
                walk_branch_tree(meta, branch, d.inode_id, &full_path, visited_dirs, out)?;
            }
        }
        match page.next_cookie {
            Some(c) => cookie = Some(c),
            None => break,
        }
    }
    Ok(())
}

fn finalize_materialized_tree(
    root: InodeMeta,
    raw_nodes: BTreeMap<String, InodeMeta>,
) -> MaterializedTree {
    let mut paths_by_ino: HashMap<u64, Vec<String>> = HashMap::new();
    for (path, meta) in &raw_nodes {
        paths_by_ino
            .entry(meta.id.0)
            .or_default()
            .push(path.clone());
    }
    for paths in paths_by_ino.values_mut() {
        paths.sort();
    }

    let mut nodes = BTreeMap::new();
    for (path, meta) in raw_nodes {
        let hardlink_peers = paths_by_ino
            .get(&meta.id.0)
            .map(|all| {
                all.iter()
                    .filter(|p| *p != &path)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        nodes.insert(
            path.clone(),
            MaterializedNode {
                path,
                meta,
                hardlink_peers,
            },
        );
    }

    MaterializedTree { root, nodes }
}

pub(crate) fn read_inode_bytes(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    inode: &InodeMeta,
) -> FsResult<Vec<u8>> {
    if inode.kind != NodeKind::File {
        return Ok(Vec::new());
    }
    let total = usize::try_from(inode.size)
        .map_err(|_| FsError::InvalidArgument("file size exceeds addressable usize".into()))?;
    let mut out = vec![0u8; total];
    if let Some(ref inline) = inode.inline_data {
        let copy_len = total.min(inline.len());
        out[..copy_len].copy_from_slice(&inline[..copy_len]);
        return Ok(out);
    }
    for ext in &inode.extents {
        if ext.len == 0 || ext.logical_offset >= inode.size {
            continue;
        }
        let avail = (inode.size - ext.logical_offset).min(ext.len) as usize;
        let obj = meta
            .get_object(ext.blob_id)?
            .ok_or_else(|| FsError::CorruptionDetected("dangling extent blob_id".into()))?;
        let slice = blob.read_blob_range(&obj.location, ext.blob_offset, avail)?;
        let dst = ext.logical_offset as usize;
        let copy_len = slice.len().min(avail);
        out[dst..dst + copy_len].copy_from_slice(&slice[..copy_len]);
    }
    Ok(out)
}

pub(crate) fn file_content_equal(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    a: &InodeMeta,
    b: &InodeMeta,
) -> FsResult<bool> {
    if a.size != b.size {
        return Ok(false);
    }
    if a.size == 0 {
        return Ok(true);
    }
    if a.id == b.id
        && a.content_rev == b.content_rev
        && a.inline_data == b.inline_data
        && a.extents == b.extents
    {
        return Ok(true);
    }
    let bytes_a = read_inode_bytes(meta, blob, a)?;
    let bytes_b = read_inode_bytes(meta, blob, b)?;
    Ok(bytes_a == bytes_b)
}

/// Computes a structured diff between two commits (`VER-008`).
pub fn compute_commit_diff(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    base_commit: CommitId,
    target_commit: CommitId,
) -> FsResult<DiffReport> {
    let base_tree = materialize_commit_tree(meta, base_commit)?;
    let target_tree = materialize_commit_tree(meta, target_commit)?;
    compute_tree_diff(
        meta,
        blob,
        &base_tree,
        &target_tree,
        Some(base_commit),
        Some(target_commit),
        None,
        None,
    )
}

/// Computes a structured diff between two branches' active trees (`VER-008`).
pub fn compute_branch_diff(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    base_branch: BranchId,
    target_branch: BranchId,
) -> FsResult<DiffReport> {
    let base_meta = meta.get_branch(base_branch)?.ok_or(FsError::NotFound)?;
    let target_meta = meta.get_branch(target_branch)?.ok_or(FsError::NotFound)?;
    let base_tree = materialize_branch_tree(meta, base_branch)?;
    let target_tree = materialize_branch_tree(meta, target_branch)?;
    compute_tree_diff(
        meta,
        blob,
        &base_tree,
        &target_tree,
        Some(base_meta.head_commit),
        Some(target_meta.head_commit),
        Some(base_branch),
        Some(target_branch),
    )
}

#[allow(clippy::too_many_arguments)]
fn compute_tree_diff(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    base_tree: &MaterializedTree,
    target_tree: &MaterializedTree,
    base_commit: Option<CommitId>,
    target_commit: Option<CommitId>,
    base_branch: Option<BranchId>,
    target_branch: Option<BranchId>,
) -> FsResult<DiffReport> {
    let mut entries = Vec::new();

    // Check root metadata changes if root attributes/xattrs differ
    let root_meta_changes = collect_metadata_changes(&base_tree.root, &target_tree.root, &[], &[]);
    if !root_meta_changes.is_empty() {
        entries.push(DiffEntry {
            path: "/".to_string(),
            kind: DiffEntryKind::MetadataChanged,
            base_node_kind: Some(base_tree.root.kind),
            target_node_kind: Some(target_tree.root.kind),
            base_inode: Some(base_tree.root.id),
            target_inode: Some(target_tree.root.id),
            base_size: Some(base_tree.root.size),
            target_size: Some(target_tree.root.size),
            base_content_rev: Some(base_tree.root.content_rev),
            target_content_rev: Some(target_tree.root.content_rev),
            base_mode: Some(base_tree.root.mode),
            target_mode: Some(target_tree.root.mode),
            base_symlink_target: None,
            target_symlink_target: None,
            base_hardlink_targets: Vec::new(),
            target_hardlink_targets: Vec::new(),
            base_xattrs: Some(base_tree.root.xattrs.clone()),
            target_xattrs: Some(target_tree.root.xattrs.clone()),
            metadata_changes: root_meta_changes,
            renamed_from: None,
            renamed_to: None,
        });
    }

    let mut all_paths: BTreeSet<&str> = BTreeSet::new();
    for p in base_tree.nodes.keys() {
        all_paths.insert(p.as_str());
    }
    for p in target_tree.nodes.keys() {
        all_paths.insert(p.as_str());
    }

    for path in all_paths {
        match (base_tree.nodes.get(path), target_tree.nodes.get(path)) {
            (None, Some(t)) => {
                entries.push(DiffEntry {
                    path: path.to_string(),
                    kind: DiffEntryKind::Added,
                    base_node_kind: None,
                    target_node_kind: Some(t.meta.kind),
                    base_inode: None,
                    target_inode: Some(t.meta.id),
                    base_size: None,
                    target_size: Some(t.meta.size),
                    base_content_rev: None,
                    target_content_rev: Some(t.meta.content_rev),
                    base_mode: None,
                    target_mode: Some(t.meta.mode),
                    base_symlink_target: None,
                    target_symlink_target: t.meta.symlink_target.clone(),
                    base_hardlink_targets: Vec::new(),
                    target_hardlink_targets: t.hardlink_peers.clone(),
                    base_xattrs: None,
                    target_xattrs: Some(t.meta.xattrs.clone()),
                    metadata_changes: Vec::new(),
                    renamed_from: None,
                    renamed_to: None,
                });
            }
            (Some(b), None) => {
                entries.push(DiffEntry {
                    path: path.to_string(),
                    kind: DiffEntryKind::Removed,
                    base_node_kind: Some(b.meta.kind),
                    target_node_kind: None,
                    base_inode: Some(b.meta.id),
                    target_inode: None,
                    base_size: Some(b.meta.size),
                    target_size: None,
                    base_content_rev: Some(b.meta.content_rev),
                    target_content_rev: None,
                    base_mode: Some(b.meta.mode),
                    target_mode: None,
                    base_symlink_target: b.meta.symlink_target.clone(),
                    target_symlink_target: None,
                    base_hardlink_targets: b.hardlink_peers.clone(),
                    target_hardlink_targets: Vec::new(),
                    base_xattrs: Some(b.meta.xattrs.clone()),
                    target_xattrs: None,
                    metadata_changes: Vec::new(),
                    renamed_from: None,
                    renamed_to: None,
                });
            }
            (Some(b), Some(t)) => {
                if b.meta.kind != t.meta.kind {
                    entries.push(DiffEntry {
                        path: path.to_string(),
                        kind: DiffEntryKind::TypeChanged,
                        base_node_kind: Some(b.meta.kind),
                        target_node_kind: Some(t.meta.kind),
                        base_inode: Some(b.meta.id),
                        target_inode: Some(t.meta.id),
                        base_size: Some(b.meta.size),
                        target_size: Some(t.meta.size),
                        base_content_rev: Some(b.meta.content_rev),
                        target_content_rev: Some(t.meta.content_rev),
                        base_mode: Some(b.meta.mode),
                        target_mode: Some(t.meta.mode),
                        base_symlink_target: b.meta.symlink_target.clone(),
                        target_symlink_target: t.meta.symlink_target.clone(),
                        base_hardlink_targets: b.hardlink_peers.clone(),
                        target_hardlink_targets: t.hardlink_peers.clone(),
                        base_xattrs: Some(b.meta.xattrs.clone()),
                        target_xattrs: Some(t.meta.xattrs.clone()),
                        metadata_changes: collect_metadata_changes(
                            &b.meta,
                            &t.meta,
                            &b.hardlink_peers,
                            &t.hardlink_peers,
                        ),
                        renamed_from: None,
                        renamed_to: None,
                    });
                    continue;
                }

                let mut metadata_changes = collect_metadata_changes(
                    &b.meta,
                    &t.meta,
                    &b.hardlink_peers,
                    &t.hardlink_peers,
                );
                let content_changed = match b.meta.kind {
                    NodeKind::File => !file_content_equal(meta, blob, &b.meta, &t.meta)?,
                    NodeKind::Symlink => b.meta.symlink_target != t.meta.symlink_target,
                    NodeKind::Dir => false,
                };
                let rev_changed =
                    b.meta.kind == NodeKind::File && b.meta.content_rev != t.meta.content_rev;

                let kind = if content_changed {
                    Some(DiffEntryKind::Modified)
                } else if !metadata_changes.is_empty() || rev_changed {
                    if rev_changed && !metadata_changes.iter().any(|m| m == "content_rev") {
                        metadata_changes.push("content_rev".to_string());
                    }
                    Some(DiffEntryKind::MetadataChanged)
                } else {
                    None
                };

                if let Some(kind) = kind {
                    entries.push(DiffEntry {
                        path: path.to_string(),
                        kind,
                        base_node_kind: Some(b.meta.kind),
                        target_node_kind: Some(t.meta.kind),
                        base_inode: Some(b.meta.id),
                        target_inode: Some(t.meta.id),
                        base_size: Some(b.meta.size),
                        target_size: Some(t.meta.size),
                        base_content_rev: Some(b.meta.content_rev),
                        target_content_rev: Some(t.meta.content_rev),
                        base_mode: Some(b.meta.mode),
                        target_mode: Some(t.meta.mode),
                        base_symlink_target: b.meta.symlink_target.clone(),
                        target_symlink_target: t.meta.symlink_target.clone(),
                        base_hardlink_targets: b.hardlink_peers.clone(),
                        target_hardlink_targets: t.hardlink_peers.clone(),
                        base_xattrs: Some(b.meta.xattrs.clone()),
                        target_xattrs: Some(t.meta.xattrs.clone()),
                        metadata_changes,
                        renamed_from: None,
                        renamed_to: None,
                    });
                }
            }
            (None, None) => {}
        }
    }

    let renames = annotate_renames(&mut entries);

    Ok(DiffReport {
        base_commit,
        target_commit,
        base_branch,
        target_branch,
        entries,
        renames,
    })
}

fn collect_metadata_changes(
    base: &InodeMeta,
    target: &InodeMeta,
    base_peers: &[String],
    target_peers: &[String],
) -> Vec<String> {
    let mut changes = Vec::new();
    if base.mode != target.mode {
        changes.push("mode".to_string());
    }
    if base.uid != target.uid {
        changes.push("uid".to_string());
    }
    if base.gid != target.gid {
        changes.push("gid".to_string());
    }
    if base.xattrs != target.xattrs {
        changes.push("xattrs".to_string());
    }
    if base_peers != target_peers {
        changes.push("hardlink_targets".to_string());
    }
    changes
}

fn annotate_renames(entries: &mut [DiffEntry]) -> Vec<(String, String)> {
    let mut removed_by_ino: HashMap<(u64, NodeKind), Vec<usize>> = HashMap::new();
    for (idx, e) in entries.iter().enumerate() {
        if e.kind == DiffEntryKind::Removed {
            if let (Some(ino), Some(nk)) = (e.base_inode, e.base_node_kind) {
                removed_by_ino.entry((ino.0, nk)).or_default().push(idx);
            }
        }
    }

    let mut pairs: Vec<(usize, usize)> = Vec::new();
    for (add_idx, e) in entries.iter().enumerate() {
        if e.kind == DiffEntryKind::Added {
            if let (Some(ino), Some(nk)) = (e.target_inode, e.target_node_kind) {
                if let Some(rem_list) = removed_by_ino.get_mut(&(ino.0, nk)) {
                    if let Some(rem_idx) = rem_list.pop() {
                        pairs.push((rem_idx, add_idx));
                    }
                }
            }
        }
    }

    let mut renames = Vec::with_capacity(pairs.len());
    for (rem_idx, add_idx) in pairs {
        let old_path = entries[rem_idx].path.clone();
        let new_path = entries[add_idx].path.clone();
        entries[rem_idx].renamed_to = Some(new_path.clone());
        entries[add_idx].renamed_from = Some(old_path.clone());
        renames.push((old_path, new_path));
    }
    renames.sort();
    renames
}
