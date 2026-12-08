use fs_core::{
    AuditAction, AuditOutcome, BranchId, CommitId, CompressionPolicy, EncryptionPolicy,
    FilesystemProvider, FsError, FsResult, HoopaCore, InodeId, InodeMeta, KeyProvider, KeySlotId,
    KeySlotMeta, NodeKind, PortabilityProfile, ROOT_INODE_ID, Session, SharedAuditSink,
    SharedKeyProvider, SnapshotId, VolumeId, Workspace, now_unix_ns,
};
use fs_crypto::{KeySlotTable, MasterKey, PassphraseKeyProvider};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use zeroize::Zeroize;

use crate::crypto::{
    PfsCryptoBootstrap, emit_pfs_audit, read_pfs_header_and_bootstrap,
    rewrite_pfs_bootstrap_atomic, write_pfs_encrypted_with_compression_atomic,
};
use crate::format::{
    ImageScope, ImageViewSummary, PfsBranchRecord, PfsCommitRecord, PfsEntry, PfsEntryKind,
    PfsExtentSlice, PfsHeader, PfsManifest, PfsMetadata, PfsSnapshotRecord, PfsTree,
    PfsVolumeRecord, write_pfs_atomic, write_pfs_compressed_atomic,
};
use crate::git_diag::{enforce_git_policy, inspect_git_tree};
use crate::portability::{TargetHostPlatform, ensure_tree_portable, validate_tree_portability};

#[derive(Clone)]
pub struct ExportOptions {
    pub portability: PortabilityProfile,
    pub strict_git: bool,
    pub now_ns: u64,
    pub encryption: Option<EncryptionPolicy>,
    pub key_providers: Vec<SharedKeyProvider>,
    pub audit: Option<SharedAuditSink>,
    pub passphrase: Option<String>,
    pub slot_label: Option<String>,
    pub compression: Option<CompressionPolicy>,
}

impl fmt::Debug for ExportOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExportOptions")
            .field("portability", &self.portability)
            .field("strict_git", &self.strict_git)
            .field("now_ns", &self.now_ns)
            .field("encryption", &self.encryption)
            .field("key_providers_count", &self.key_providers.len())
            .field("has_audit", &self.audit.is_some())
            .field("has_passphrase", &self.passphrase.is_some())
            .field("slot_label", &self.slot_label)
            .field("compression", &self.compression)
            .finish()
    }
}

impl Default for ExportOptions {
    fn default() -> Self {
        Self {
            portability: PortabilityProfile::Portable,
            strict_git: false,
            now_ns: now_unix_ns(),
            encryption: None,
            key_providers: Vec::new(),
            audit: None,
            passphrase: None,
            slot_label: None,
            compression: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportResult {
    pub header: PfsHeader,
    pub manifest: PfsManifest,
    pub image_digest: [u8; 32],
}

/// Content-addressed data segment builder deduplicating identical file payloads by `(blake3, len)`.
struct DataSegmentBuilder {
    buf: Vec<u8>,
    dedup: HashMap<([u8; 32], u64), (u64, u64)>,
}

impl DataSegmentBuilder {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            dedup: HashMap::new(),
        }
    }

    fn add_bytes(&mut self, bytes: &[u8]) -> Vec<PfsExtentSlice> {
        if bytes.is_empty() {
            return Vec::new();
        }
        let len = bytes.len() as u64;
        let hash = *blake3::hash(bytes).as_bytes();
        let (data_offset, stored_len) = *self.dedup.entry((hash, len)).or_insert_with(|| {
            let off = self.buf.len() as u64;
            self.buf.extend_from_slice(bytes);
            (off, len)
        });
        vec![PfsExtentSlice {
            logical_offset: 0,
            data_offset,
            len: stored_len,
        }]
    }

    fn read_entry_bytes(&self, entry: &PfsEntry) -> Vec<u8> {
        if entry.size == 0 || entry.extents.is_empty() {
            return Vec::new();
        }
        let mut out = vec![0u8; entry.size as usize];
        for ext in &entry.extents {
            let src_start = ext.data_offset as usize;
            let src_end = src_start + ext.len as usize;
            let dst_start = ext.logical_offset as usize;
            let dst_end = dst_start + ext.len as usize;
            if src_end <= self.buf.len() && dst_end <= out.len() {
                out[dst_start..dst_end].copy_from_slice(&self.buf[src_start..src_end]);
            }
        }
        out
    }
}

fn read_commit_inode_bytes(core: &HoopaCore, inode: &InodeMeta) -> FsResult<Vec<u8>> {
    if inode.size == 0 {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(inode.size as usize);
    let mut off = 0u64;
    while off < inode.size {
        let chunk = (inode.size - off).min(1024 * 1024) as usize;
        let bytes = core.layout().read_committed_range(inode, off, chunk)?;
        if bytes.is_empty() {
            break;
        }
        off += bytes.len() as u64;
        out.extend_from_slice(&bytes);
    }
    Ok(out)
}

fn read_branch_inode_bytes(
    core: &HoopaCore,
    branch_id: BranchId,
    inode: &InodeMeta,
) -> FsResult<Vec<u8>> {
    let Some(dirty) = core.dirty().get_state(branch_id, inode.id) else {
        return read_commit_inode_bytes(core, inode);
    };
    let eff_size = dirty.effective_size(inode.size);
    if eff_size == 0 {
        return Ok(Vec::new());
    }
    let base_limit = dirty.truncate_floor.unwrap_or(inode.size).min(eff_size);
    let mut out = vec![0u8; eff_size as usize];
    if base_limit > 0 {
        let mut off = 0u64;
        while off < base_limit {
            let chunk = (base_limit - off).min(1024 * 1024) as usize;
            let bytes = core.layout().read_committed_range(inode, off, chunk)?;
            if bytes.is_empty() {
                break;
            }
            let start = off as usize;
            let end = (start + bytes.len()).min(base_limit as usize);
            out[start..end].copy_from_slice(&bytes[..(end - start)]);
            off += (end - start) as u64;
        }
    }
    for (w_off, w_bytes) in dirty.writes {
        if w_off >= eff_size {
            continue;
        }
        let start = w_off as usize;
        let max_copy = (eff_size as usize).saturating_sub(start).min(w_bytes.len());
        out[start..start + max_copy].copy_from_slice(&w_bytes[..max_copy]);
    }
    Ok(out)
}

fn entry_from_inode_meta(
    rel_path: String,
    meta: &InodeMeta,
    bytes: Option<&[u8]>,
    data: &mut DataSegmentBuilder,
) -> PfsEntry {
    match meta.kind {
        NodeKind::Dir => PfsEntry {
            path: rel_path,
            kind: PfsEntryKind::Dir,
            mode: meta.mode,
            uid: meta.uid,
            gid: meta.gid,
            size: 0,
            atime_ns: meta.atime_ns,
            mtime_ns: meta.mtime_ns,
            ctime_ns: meta.ctime_ns,
            extents: Vec::new(),
            symlink_target: None,
            nlink: 1,
            canonical_inode_id: None,
            xattrs: meta.xattrs.clone(),
        },
        NodeKind::Symlink => PfsEntry {
            path: rel_path,
            kind: PfsEntryKind::Symlink,
            mode: meta.mode,
            uid: meta.uid,
            gid: meta.gid,
            size: meta.symlink_target.as_ref().map(|s| s.len() as u64).unwrap_or(0),
            atime_ns: meta.atime_ns,
            mtime_ns: meta.mtime_ns,
            ctime_ns: meta.ctime_ns,
            extents: Vec::new(),
            symlink_target: meta.symlink_target.clone(),
            nlink: meta.nlink,
            canonical_inode_id: Some(meta.id.0),
            xattrs: meta.xattrs.clone(),
        },
        NodeKind::File => {
            let payload = bytes.unwrap_or(&[]);
            let extents = data.add_bytes(payload);
            PfsEntry {
                path: rel_path,
                kind: PfsEntryKind::File,
                mode: meta.mode,
                uid: meta.uid,
                gid: meta.gid,
                size: payload.len() as u64,
                atime_ns: meta.atime_ns,
                mtime_ns: meta.mtime_ns,
                ctime_ns: meta.ctime_ns,
                extents,
                symlink_target: None,
                nlink: meta.nlink,
                canonical_inode_id: Some(meta.id.0),
                xattrs: meta.xattrs.clone(),
            }
        }
    }
}

fn collect_commit_entries(
    core: &HoopaCore,
    commit_id: CommitId,
    data: &mut DataSegmentBuilder,
) -> FsResult<Vec<PfsEntry>> {
    let mut entries = Vec::new();
    let mut seen_inodes: HashMap<InodeId, (u64, Vec<PfsExtentSlice>)> = HashMap::new();
    collect_commit_dir_rec(core, commit_id, ROOT_INODE_ID, "", &mut entries, data, &mut seen_inodes)?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(entries)
}

fn collect_commit_dir_rec(
    core: &HoopaCore,
    commit_id: CommitId,
    dir_ino: InodeId,
    prefix: &str,
    out: &mut Vec<PfsEntry>,
    data: &mut DataSegmentBuilder,
    seen_inodes: &mut HashMap<InodeId, (u64, Vec<PfsExtentSlice>)>,
) -> FsResult<()> {
    let mut children = Vec::new();
    let mut cookie = None;
    loop {
        let page = core
            .meta()
            .readdir_at_commit(commit_id, dir_ino, cookie.as_ref(), 1024)?;
        children.extend(page.entries);
        match page.next_cookie {
            Some(c) => cookie = Some(c),
            None => break,
        }
    }
    children.sort_by(|a, b| a.name.cmp(&b.name));

    for d in children {
        let Some(meta) = core.meta().get_inode_at_commit(commit_id, d.inode_id)? else {
            continue;
        };
        if meta.overlay_whiteout {
            continue;
        }
        let rel = if prefix.is_empty() {
            d.name.clone()
        } else {
            format!("{prefix}/{}", d.name)
        };
        match meta.kind {
            NodeKind::Dir => {
                out.push(entry_from_inode_meta(rel.clone(), &meta, None, data));
                collect_commit_dir_rec(core, commit_id, d.inode_id, &rel, out, data, seen_inodes)?;
            }
            NodeKind::Symlink => {
                out.push(entry_from_inode_meta(rel, &meta, None, data));
            }
            NodeKind::File => {
                if let Some((sz, exts)) = seen_inodes.get(&meta.id) {
                    out.push(PfsEntry {
                        path: rel,
                        kind: PfsEntryKind::File,
                        mode: meta.mode,
                        uid: meta.uid,
                        gid: meta.gid,
                        size: *sz,
                        atime_ns: meta.atime_ns,
                        mtime_ns: meta.mtime_ns,
                        ctime_ns: meta.ctime_ns,
                        extents: exts.clone(),
                        symlink_target: None,
                        nlink: meta.nlink,
                        canonical_inode_id: Some(meta.id.0),
                        xattrs: meta.xattrs.clone(),
                    });
                } else {
                    let bytes = read_commit_inode_bytes(core, &meta)?;
                    let entry = entry_from_inode_meta(rel, &meta, Some(&bytes), data);
                    seen_inodes.insert(meta.id, (entry.size, entry.extents.clone()));
                    out.push(entry);
                }
            }
        }
    }
    Ok(())
}

fn collect_branch_entries(
    core: &HoopaCore,
    branch_id: BranchId,
    data: &mut DataSegmentBuilder,
) -> FsResult<Vec<PfsEntry>> {
    let mut entries = Vec::new();
    let mut seen_inodes: HashMap<InodeId, (u64, Vec<PfsExtentSlice>)> = HashMap::new();
    collect_branch_dir_rec(core, branch_id, ROOT_INODE_ID, "", &mut entries, data, &mut seen_inodes)?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(entries)
}

fn collect_branch_dir_rec(
    core: &HoopaCore,
    branch_id: BranchId,
    dir_ino: InodeId,
    prefix: &str,
    out: &mut Vec<PfsEntry>,
    data: &mut DataSegmentBuilder,
    seen_inodes: &mut HashMap<InodeId, (u64, Vec<PfsExtentSlice>)>,
) -> FsResult<()> {
    let mut children = Vec::new();
    let mut cookie = None;
    loop {
        let page = core
            .meta()
            .readdir(branch_id, dir_ino, cookie.as_ref(), 1024)?;
        children.extend(page.entries);
        match page.next_cookie {
            Some(c) => cookie = Some(c),
            None => break,
        }
    }
    children.sort_by(|a, b| a.name.cmp(&b.name));

    for d in children {
        let Some(meta) = core.meta().get_inode(branch_id, d.inode_id)? else {
            continue;
        };
        if meta.overlay_whiteout {
            continue;
        }
        let rel = if prefix.is_empty() {
            d.name.clone()
        } else {
            format!("{prefix}/{}", d.name)
        };
        match meta.kind {
            NodeKind::Dir => {
                out.push(entry_from_inode_meta(rel.clone(), &meta, None, data));
                collect_branch_dir_rec(core, branch_id, d.inode_id, &rel, out, data, seen_inodes)?;
            }
            NodeKind::Symlink => {
                out.push(entry_from_inode_meta(rel, &meta, None, data));
            }
            NodeKind::File => {
                if let Some((sz, exts)) = seen_inodes.get(&meta.id) {
                    out.push(PfsEntry {
                        path: rel,
                        kind: PfsEntryKind::File,
                        mode: meta.mode,
                        uid: meta.uid,
                        gid: meta.gid,
                        size: *sz,
                        atime_ns: meta.atime_ns,
                        mtime_ns: meta.mtime_ns,
                        ctime_ns: meta.ctime_ns,
                        extents: exts.clone(),
                        symlink_target: None,
                        nlink: meta.nlink,
                        canonical_inode_id: Some(meta.id.0),
                        xattrs: meta.xattrs.clone(),
                    });
                } else {
                    let bytes = read_branch_inode_bytes(core, branch_id, &meta)?;
                    let entry = entry_from_inode_meta(rel, &meta, Some(&bytes), data);
                    seen_inodes.insert(meta.id, (entry.size, entry.extents.clone()));
                    out.push(entry);
                }
            }
        }
    }
    Ok(())
}

fn collect_workspace_entries_rec(
    provider: &dyn FilesystemProvider,
    ws: &Workspace,
    sess: &Session,
    rel_dir: &str,
    out: &mut Vec<PfsEntry>,
    data: &mut DataSegmentBuilder,
) -> FsResult<()> {
    let query_path = if rel_dir.is_empty() { "/" } else { rel_dir };
    let mut children = Vec::new();
    let mut cookie = None;
    loop {
        let page = provider.readdir(ws, sess, query_path, cookie.as_ref(), 1024)?;
        children.extend(page.entries);
        match page.next_cookie {
            Some(c) => cookie = Some(c),
            None => break,
        }
    }
    children.sort_by(|a, b| a.name.cmp(&b.name));

    for d in children {
        let child_rel = if rel_dir.is_empty() {
            d.name.clone()
        } else {
            format!("{rel_dir}/{}", d.name)
        };
        let abs_path = format!("/{child_rel}");
        let st = provider.lstat(ws, sess, &abs_path)?;
        match st.kind {
            NodeKind::Dir => {
                out.push(PfsEntry {
                    path: child_rel.clone(),
                    kind: PfsEntryKind::Dir,
                    mode: st.mode,
                    uid: st.uid,
                    gid: st.gid,
                    size: 0,
                    atime_ns: st.atime_ns,
                    mtime_ns: st.mtime_ns,
                    ctime_ns: st.ctime_ns,
                    extents: Vec::new(),
                    symlink_target: None,
                    nlink: 1,
                    canonical_inode_id: None,
                    xattrs: collect_provider_xattrs(provider, ws, sess, &abs_path),
                });
                collect_workspace_entries_rec(provider, ws, sess, &child_rel, out, data)?;
            }
            NodeKind::Symlink => {
                let target = provider.readlink(ws, sess, &abs_path)?;
                out.push(PfsEntry {
                    path: child_rel,
                    kind: PfsEntryKind::Symlink,
                    mode: st.mode,
                    uid: st.uid,
                    gid: st.gid,
                    size: target.len() as u64,
                    atime_ns: st.atime_ns,
                    mtime_ns: st.mtime_ns,
                    ctime_ns: st.ctime_ns,
                    extents: Vec::new(),
                    symlink_target: Some(target),
                    nlink: st.nlink,
                    canonical_inode_id: Some(st.id.0),
                    xattrs: collect_provider_xattrs(provider, ws, sess, &abs_path),
                });
            }
            NodeKind::File => {
                let bytes = provider.read_file(ws, sess, &abs_path)?;
                let extents = data.add_bytes(&bytes);
                out.push(PfsEntry {
                    path: child_rel,
                    kind: PfsEntryKind::File,
                    mode: st.mode,
                    uid: st.uid,
                    gid: st.gid,
                    size: bytes.len() as u64,
                    atime_ns: st.atime_ns,
                    mtime_ns: st.mtime_ns,
                    ctime_ns: st.ctime_ns,
                    extents,
                    symlink_target: None,
                    nlink: st.nlink,
                    canonical_inode_id: Some(st.id.0),
                    xattrs: collect_provider_xattrs(provider, ws, sess, &abs_path),
                });
            }
        }
    }
    Ok(())
}

fn collect_host_dir_rec(
    root: &Path,
    cur: &Path,
    out: &mut Vec<PfsEntry>,
    data: &mut DataSegmentBuilder,
) -> FsResult<()> {
    let mut children = Vec::new();
    for entry in fs::read_dir(cur).map_err(|e| FsError::Io(e.to_string()))? {
        let entry = entry.map_err(|e| FsError::Io(e.to_string()))?;
        children.push(entry.path());
    }
    children.sort();

    for path in children {
        let rel = path
            .strip_prefix(root)
            .map_err(|e| FsError::Io(e.to_string()))?
            .to_string_lossy()
            .replace('\\', "/");
        let meta = fs::symlink_metadata(&path).map_err(|e| FsError::Io(e.to_string()))?;

        #[cfg(unix)]
        let (mode, uid, gid, atime_ns, mtime_ns, ctime_ns) = {
            use std::os::unix::fs::MetadataExt;
            (
                meta.mode() & 0o7777,
                meta.uid(),
                meta.gid(),
                (meta.atime().max(0) as u64) * 1_000_000_000 + meta.atime_nsec().max(0) as u64,
                (meta.mtime().max(0) as u64) * 1_000_000_000 + meta.mtime_nsec().max(0) as u64,
                (meta.ctime().max(0) as u64) * 1_000_000_000 + meta.ctime_nsec().max(0) as u64,
            )
        };
        #[cfg(not(unix))]
        let (mode, uid, gid, atime_ns, mtime_ns, ctime_ns) = {
            let m = if meta.file_type().is_symlink() {
                0o777
            } else if meta.is_dir() {
                0o755
            } else {
                0o644
            };
            let ts = now_unix_ns();
            (m, 0u32, 0u32, ts, ts, ts)
        };

        if meta.file_type().is_symlink() {
            let target = fs::read_link(&path)
                .map_err(|e| FsError::Io(e.to_string()))?
                .to_string_lossy()
                .replace('\\', "/");
            out.push(PfsEntry {
                path: rel,
                kind: PfsEntryKind::Symlink,
                mode,
                uid,
                gid,
                size: target.len() as u64,
                atime_ns,
                mtime_ns,
                ctime_ns,
                extents: Vec::new(),
                symlink_target: Some(target),
                nlink: 1,
                canonical_inode_id: None,
                xattrs: BTreeMap::new(),
            });
        } else if meta.is_dir() {
            out.push(PfsEntry {
                path: rel,
                kind: PfsEntryKind::Dir,
                mode,
                uid,
                gid,
                size: 0,
                atime_ns,
                mtime_ns,
                ctime_ns,
                extents: Vec::new(),
                symlink_target: None,
                nlink: 1,
                canonical_inode_id: None,
                xattrs: BTreeMap::new(),
            });
            collect_host_dir_rec(root, &path, out, data)?;
        } else if meta.is_file() {
            let bytes = fs::read(&path).map_err(|e| FsError::Io(e.to_string()))?;
            let extents = data.add_bytes(&bytes);
            out.push(PfsEntry {
                path: rel,
                kind: PfsEntryKind::File,
                mode,
                uid,
                gid,
                size: bytes.len() as u64,
                atime_ns,
                mtime_ns,
                ctime_ns,
                extents,
                symlink_target: None,
                nlink: host_nlink(&meta),
                canonical_inode_id: host_canonical_ino(&meta),
                xattrs: BTreeMap::new(),
            });
        }
    }
    Ok(())
}

fn collect_provider_xattrs(
    provider: &dyn FilesystemProvider,
    ws: &Workspace,
    sess: &Session,
    abs_path: &str,
) -> BTreeMap<String, Vec<u8>> {
    let mut map = BTreeMap::new();
    if let Ok(keys) = provider.listxattr(ws, sess, abs_path) {
        for k in keys {
            if let Ok(v) = provider.getxattr(ws, sess, abs_path, &k) {
                map.insert(k, v);
            }
        }
    }
    map
}

fn host_nlink(meta: &fs::Metadata) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (meta.nlink() as u32).max(1)
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        1
    }
}

fn host_canonical_ino(meta: &fs::Metadata) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() > 1 {
            // Mix dev & ino into a non-zero 64-bit canonical id for hardlink grouping.
            Some(meta.ino() ^ (meta.dev().rotate_left(32)))
        } else {
            None
        }
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        None
    }
}

fn finalize_export(
    out_pfs: &Path,
    scope: ImageScope,
    trees: Vec<PfsTree>,
    volumes: Vec<PfsVolumeRecord>,
    mut data: DataSegmentBuilder,
    opts: &ExportOptions,
) -> FsResult<ExportResult> {
    let mut all_portability_diags = Vec::new();
    let mut all_repos = Vec::new();
    let mut all_git_diags = Vec::new();

    for tree in &trees {
        if opts.portability == PortabilityProfile::Portable {
            ensure_tree_portable(
                &tree.entries,
                PortabilityProfile::Portable,
                TargetHostPlatform::PortableAll,
                false,
            )?;
        } else {
            let diags = validate_tree_portability(
                &tree.entries,
                opts.portability,
                TargetHostPlatform::current(),
                false,
            )?;
            all_portability_diags.extend(diags);
        }

        let report = inspect_git_tree(&tree.entries, |entry| Ok(data.read_entry_bytes(entry)))?;
        enforce_git_policy(&report, opts.strict_git)?;
        all_repos.extend(report.repositories);
        all_git_diags.extend(report.diagnostics);
    }

    all_repos.sort();
    all_repos.dedup();
    let git_report = crate::format::GitWorkspaceReport {
        repositories: all_repos,
        diagnostics: all_git_diags,
    };

    let views: Vec<ImageViewSummary> = trees
        .iter()
        .map(|t| ImageViewSummary {
            tree_id: t.tree_id,
            volume_id: t.volume_id,
            branch_id: t.branch_id,
            branch_name: t.branch_name.clone(),
            snapshot_id: t.snapshot_id,
            snapshot_name: t.snapshot_name.clone(),
            commit_id: t.commit_id,
            entry_count: t.entries.len(),
            total_logical_bytes: t
                .entries
                .iter()
                .filter(|e| e.kind == PfsEntryKind::File)
                .map(|e| e.size)
                .sum(),
        })
        .collect();

    let total_logical_bytes: u64 = views.iter().map(|v| v.total_logical_bytes).sum();
    let mut manifest = PfsManifest {
        scope,
        portability: opts.portability,
        created_ns: opts.now_ns,
        total_logical_bytes,
        total_unique_data_bytes: data.buf.len() as u64,
        views,
        portability_diagnostics: all_portability_diags,
        git_report,
        compressed_blocks: Vec::new(),
    };
    let metadata = PfsMetadata { trees, volumes };
    let header = match opts.encryption.as_ref().filter(|p| p.is_encrypted()) {
        Some(policy) => {
            let mut providers: Vec<SharedKeyProvider> = Vec::new();
            let mut labels: Vec<String> = Vec::new();
            if let Some(ref pass) = opts.passphrase {
                providers.push(Arc::new(PassphraseKeyProvider::with_kdf(
                    pass.as_bytes(),
                    policy.kdf,
                )));
                labels.push(
                    opts.slot_label
                        .clone()
                        .unwrap_or_else(|| "passphrase".to_string()),
                );
            }
            for (idx, p) in opts.key_providers.iter().enumerate() {
                let lbl = if opts.passphrase.is_none() && opts.key_providers.len() == 1 {
                    opts.slot_label
                        .clone()
                        .unwrap_or_else(|| p.provider_name().to_string())
                } else {
                    match &opts.slot_label {
                        Some(base) => format!("{base}-{}", idx + 1),
                        None => format!("{}-{}", p.provider_name(), idx + 1),
                    }
                };
                providers.push(p.clone());
                labels.push(lbl);
            }
            let res = write_pfs_encrypted_with_compression_atomic(
                out_pfs,
                &manifest,
                &metadata,
                &data.buf,
                policy,
                opts.compression.as_ref(),
                &providers,
                &labels,
                opts.audit.as_ref(),
            );
            data.buf.zeroize();
            let (hdr, final_manifest) = res?;
            manifest = final_manifest;
            hdr
        }
        None => {
            if let Some(comp) = opts.compression.as_ref().filter(|c| c.is_enabled()) {
                let (hdr, final_manifest) = write_pfs_compressed_atomic(
                    out_pfs,
                    &manifest,
                    &metadata,
                    &data.buf,
                    comp,
                )?;
                manifest = final_manifest;
                hdr
            } else {
                write_pfs_atomic(out_pfs, &manifest, &metadata, &data.buf)?
            }
        }
    };

    let mut d = blake3::Hasher::new();
    d.update(&header.root_hash);
    d.update(&header.metadata_hash);
    let image_digest = *d.finalize().as_bytes();

    Ok(ExportResult {
        header,
        manifest,
        image_digest,
    })
}

/// Exports an immutable `Snapshot` (`IMG-006`).
pub fn export_snapshot(
    core: &HoopaCore,
    volume_id: VolumeId,
    snapshot_id: SnapshotId,
    out_pfs: &Path,
    opts: &ExportOptions,
) -> FsResult<ExportResult> {
    let snap = core
        .meta()
        .get_snapshot(snapshot_id)?
        .ok_or(FsError::NotFound)?;
    if snap.volume_id != volume_id {
        return Err(FsError::InvalidArgument(
            "snapshot belongs to a different volume".into(),
        ));
    }
    let mut data = DataSegmentBuilder::new();
    let entries = collect_commit_entries(core, snap.commit_id, &mut data)?;
    let tree = PfsTree {
        tree_id: 1,
        volume_id: Some(volume_id),
        branch_id: Some(snap.origin_branch),
        branch_name: None,
        snapshot_id: Some(snapshot_id),
        snapshot_name: Some(snap.name),
        commit_id: Some(snap.commit_id),
        entries,
    };
    finalize_export(
        out_pfs,
        ImageScope::Snapshot {
            volume_id,
            snapshot_id,
        },
        vec![tree],
        Vec::new(),
        data,
        opts,
    )
}

/// Exports a `Branch`'s active state (`IMG-006`).
pub fn export_branch(
    core: &HoopaCore,
    volume_id: VolumeId,
    branch_id: BranchId,
    out_pfs: &Path,
    opts: &ExportOptions,
) -> FsResult<ExportResult> {
    let branch = core
        .meta()
        .get_branch(branch_id)?
        .ok_or(FsError::NotFound)?;
    if branch.volume_id != volume_id {
        return Err(FsError::InvalidArgument(
            "branch belongs to a different volume".into(),
        ));
    }
    let mut data = DataSegmentBuilder::new();
    let entries = collect_branch_entries(core, branch_id, &mut data)?;
    let tree = PfsTree {
        tree_id: 1,
        volume_id: Some(volume_id),
        branch_id: Some(branch_id),
        branch_name: Some(branch.name),
        snapshot_id: None,
        snapshot_name: None,
        commit_id: Some(branch.head_commit),
        entries,
    };
    finalize_export(
        out_pfs,
        ImageScope::Branch {
            volume_id,
            branch_id,
        },
        vec![tree],
        Vec::new(),
        data,
        opts,
    )
}

/// Exports a `Workspace`'s logical `Namespace` view (`IMG-008`, `ManagedProvider` or `OverlayProvider`).
pub fn export_workspace(
    provider: &dyn FilesystemProvider,
    ws: &Workspace,
    sess: &Session,
    out_pfs: &Path,
    opts: &ExportOptions,
) -> FsResult<ExportResult> {
    let mut data = DataSegmentBuilder::new();
    let mut entries = Vec::new();
    collect_workspace_entries_rec(provider, ws, sess, "", &mut entries, &mut data)?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    let tree = PfsTree {
        tree_id: 1,
        volume_id: Some(ws.volume_id),
        branch_id: Some(ws.branch_id),
        branch_name: None,
        snapshot_id: None,
        snapshot_name: None,
        commit_id: None,
        entries,
    };
    finalize_export(
        out_pfs,
        ImageScope::Workspace {
            workspace_id: ws.id,
            volume_id: ws.volume_id,
            branch_id: ws.branch_id,
        },
        vec![tree],
        Vec::new(),
        data,
        opts,
    )
}

/// Exports a host OS directory tree directly into `.pfs` (`IMG-008`, multi-Git workspace support).
pub fn export_directory(
    src_dir: &Path,
    out_pfs: &Path,
    opts: &ExportOptions,
) -> FsResult<ExportResult> {
    if !src_dir.exists() {
        return Err(FsError::NotFound);
    }
    if !src_dir.is_dir() {
        return Err(FsError::NotADirectory);
    }
    let mut data = DataSegmentBuilder::new();
    let mut entries = Vec::new();
    collect_host_dir_rec(src_dir, src_dir, &mut entries, &mut data)?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    let label = src_dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("directory")
        .to_string();
    let tree = PfsTree {
        tree_id: 1,
        volume_id: None,
        branch_id: None,
        branch_name: None,
        snapshot_id: None,
        snapshot_name: None,
        commit_id: None,
        entries,
    };
    finalize_export(
        out_pfs,
        ImageScope::Directory {
            source_label: label,
        },
        vec![tree],
        Vec::new(),
        data,
        opts,
    )
}

fn collect_volume_record(
    core: &HoopaCore,
    volume_id: VolumeId,
    next_tree_id: &mut u64,
    trees: &mut Vec<PfsTree>,
    data: &mut DataSegmentBuilder,
) -> FsResult<PfsVolumeRecord> {
    let mut commits = core.meta().list_commits(volume_id)?;
    let mut branches = core.meta().list_branches(volume_id)?;
    let mut snapshots = core.meta().list_snapshots(volume_id)?;
    let sync_anchors = core.meta().list_sync_anchors(volume_id)?;

    commits.sort_by_key(|c| c.id.0);
    branches.sort_by_key(|b| b.id.0);
    snapshots.sort_by_key(|s| s.id.0);

    if commits.is_empty() && branches.is_empty() {
        return Err(FsError::NotFound);
    }

    let root_commit = commits
        .iter()
        .find(|c| c.parents.is_empty())
        .map(|c| c.id)
        .or_else(|| commits.first().map(|c| c.id))
        .unwrap_or(CommitId(0));

    let mut commit_tree_map: BTreeMap<CommitId, u64> = BTreeMap::new();
    let mut commit_recs = Vec::with_capacity(commits.len());
    for c in commits {
        let tid = *next_tree_id;
        *next_tree_id += 1;
        let entries = collect_commit_entries(core, c.id, data)?;
        trees.push(PfsTree {
            tree_id: tid,
            volume_id: Some(volume_id),
            branch_id: Some(c.branch_id),
            branch_name: None,
            snapshot_id: None,
            snapshot_name: None,
            commit_id: Some(c.id),
            entries,
        });
        commit_tree_map.insert(c.id, tid);
        commit_recs.push(PfsCommitRecord {
            node: c,
            tree_id: tid,
        });
    }

    let mut branch_recs = Vec::with_capacity(branches.len());
    for b in branches {
        let tid = *next_tree_id;
        *next_tree_id += 1;
        let entries = collect_branch_entries(core, b.id, data)?;
        trees.push(PfsTree {
            tree_id: tid,
            volume_id: Some(volume_id),
            branch_id: Some(b.id),
            branch_name: Some(b.name.clone()),
            snapshot_id: None,
            snapshot_name: None,
            commit_id: Some(b.head_commit),
            entries,
        });
        branch_recs.push(PfsBranchRecord {
            meta: b,
            head_tree_id: tid,
        });
    }

    let mut snap_recs = Vec::with_capacity(snapshots.len());
    for s in snapshots {
        let tid = if let Some(&existing) = commit_tree_map.get(&s.commit_id) {
            // Also ensure a tree entry carries snapshot metadata if needed via snap_recs;
            // keep existing commit tree id for shared storage and create alias tree only if absent.
            existing
        } else {
            let tid = *next_tree_id;
            *next_tree_id += 1;
            let entries = collect_commit_entries(core, s.commit_id, data)?;
            trees.push(PfsTree {
                tree_id: tid,
                volume_id: Some(volume_id),
                branch_id: Some(s.origin_branch),
                branch_name: None,
                snapshot_id: Some(s.id),
                snapshot_name: Some(s.name.clone()),
                commit_id: Some(s.commit_id),
                entries,
            });
            tid
        };
        snap_recs.push(PfsSnapshotRecord {
            meta: s,
            tree_id: tid,
        });
    }

    Ok(PfsVolumeRecord {
        volume_id,
        root_commit,
        branches: branch_recs,
        snapshots: snap_recs,
        commits: commit_recs,
        sync_anchors,
    })
}

/// Exports an entire `Volume` including all `Branch`es, `Snapshot`s, `Commit` DAG, and `SyncAnchor`s (`IMG-006`).
pub fn export_volume(
    core: &HoopaCore,
    volume_id: VolumeId,
    out_pfs: &Path,
    opts: &ExportOptions,
) -> FsResult<ExportResult> {
    let mut data = DataSegmentBuilder::new();
    let mut trees = Vec::new();
    let mut next_tree_id = 1u64;
    let vol_rec = collect_volume_record(core, volume_id, &mut next_tree_id, &mut trees, &mut data)?;
    finalize_export(
        out_pfs,
        ImageScope::Volume { volume_id },
        trees,
        vec![vol_rec],
        data,
        opts,
    )
}

/// Exports an entire `StoragePool` (all `Volume`s, `Branch`es, `Snapshot`s, `Commit` DAGs, and `SyncAnchor`s, `IMG-007`).
pub fn export_pool(
    core: &HoopaCore,
    out_pfs: &Path,
    opts: &ExportOptions,
) -> FsResult<ExportResult> {
    let volumes = core.meta().list_volumes()?;
    if volumes.is_empty() {
        return Err(FsError::NotFound);
    }
    let mut data = DataSegmentBuilder::new();
    let mut trees = Vec::new();
    let mut next_tree_id = 1u64;
    let mut vol_recs = Vec::with_capacity(volumes.len());
    for vid in volumes {
        vol_recs.push(collect_volume_record(
            core,
            vid,
            &mut next_tree_id,
            &mut trees,
            &mut data,
        )?);
    }
    finalize_export(
        out_pfs,
        ImageScope::Pool {
            pool_id: core.meta().pool_id(),
        },
        trees,
        vol_recs,
        data,
        opts,
    )
}

fn unlock_slot_with_provider(
    bootstrap: &PfsCryptoBootstrap,
    provider: &dyn KeyProvider,
    audit: Option<&SharedAuditSink>,
    actor: &str,
) -> FsResult<(KeySlotTable, KeySlotId, MasterKey)> {
    let table = KeySlotTable::from_slots(bootstrap.slots.clone())?;
    table.verify_not_empty()?;
    if !provider.is_available() {
        let err = FsError::CapabilityUnsupported(format!(
            "key provider '{}' is unavailable in the current environment",
            provider.provider_name()
        ));
        emit_pfs_audit(
            audit,
            AuditAction::KeyUnlock,
            AuditOutcome::Failed,
            actor,
            format!("key slot mutation unlock failed: {err}"),
        );
        return Err(err);
    }

    let mut last_err: Option<FsError> = None;
    let mut matched: Option<(KeySlotId, MasterKey)> = None;
    for slot in table.active_slots() {
        if slot.kind != provider.kind() {
            continue;
        }
        match provider.unwrap_slot(slot) {
            Ok(mut raw_key) => {
                let mk = MasterKey::from_bytes(raw_key);
                raw_key.zeroize();
                matched = Some((slot.slot_id, mk));
                break;
            }
            Err(err) => {
                last_err = Some(err);
            }
        }
    }
    if let Some((slot_id, mk)) = matched {
        return Ok((table, slot_id, mk));
    }

    let err = last_err.unwrap_or_else(|| {
        FsError::KeyLocked("no matching active key slot for supplied provider".into())
    });
    let outcome = match &err {
        FsError::PermissionDenied(_) | FsError::KeyLocked(_) | FsError::DecryptionFailed(_) => {
            AuditOutcome::Denied
        }
        _ => AuditOutcome::Failed,
    };
    emit_pfs_audit(
        audit,
        AuditAction::KeyUnlock,
        outcome,
        actor,
        format!("key slot unlock failed: {err}"),
    );
    Err(err)
}

/// Rotates an encrypted `.pfs` image's matching `KeySlot` to `new_provider` and revokes the
/// old slot without decrypting or re-encrypting manifest, metadata, or `64 KiB` data blocks.
pub fn rotate_pfs_key_slots(
    pfs_path: &Path,
    old_provider: &dyn KeyProvider,
    new_provider: &dyn KeyProvider,
    new_label: impl Into<String>,
    audit: Option<SharedAuditSink>,
) -> FsResult<Vec<KeySlotMeta>> {
    let (_file, _len, header, mut bootstrap) = read_pfs_header_and_bootstrap(pfs_path)?;
    let (mut table, old_slot_id, master_key) =
        unlock_slot_with_provider(&bootstrap, old_provider, audit.as_ref(), "pfs-key-rotate")?;

    let new_label_str = new_label.into();
    let new_slot = match table.rotate_slot(
        old_slot_id,
        new_provider,
        new_label_str.clone(),
        bootstrap.key_epoch,
        &master_key,
        now_unix_ns(),
    ) {
        Ok(s) => s,
        Err(e) => {
            emit_pfs_audit(
                audit.as_ref(),
                AuditAction::KeyRotate,
                AuditOutcome::Failed,
                "pfs-key-rotate",
                format!("failed rotating slot {old_slot_id}: {e}"),
            );
            return Err(e);
        }
    };

    bootstrap.slots = table.slots().to_vec();
    rewrite_pfs_bootstrap_atomic(pfs_path, &header, &bootstrap)?;

    emit_pfs_audit(
        audit.as_ref(),
        AuditAction::KeyRotate,
        AuditOutcome::Success,
        "pfs-key-rotate",
        format!(
            "rotated slot {} -> slot {} ('{}') without bulk re-encryption",
            old_slot_id, new_slot.slot_id, new_label_str
        ),
    );
    Ok(bootstrap.slots)
}

/// Adds a new `KeySlot` wrapping the existing `.pfs` Master Key using `auth_provider` without bulk re-encryption.
pub fn add_pfs_key_slot(
    pfs_path: &Path,
    auth_provider: &dyn KeyProvider,
    new_provider: &dyn KeyProvider,
    new_label: impl Into<String>,
    audit: Option<SharedAuditSink>,
) -> FsResult<Vec<KeySlotMeta>> {
    let (_file, _len, header, mut bootstrap) = read_pfs_header_and_bootstrap(pfs_path)?;
    let (mut table, auth_slot_id, master_key) =
        unlock_slot_with_provider(&bootstrap, auth_provider, audit.as_ref(), "pfs-key-add")?;

    let new_label_str = new_label.into();
    let new_slot = table.add_slot(
        new_provider,
        new_label_str.clone(),
        bootstrap.key_epoch,
        &master_key,
        now_unix_ns(),
    )?;
    bootstrap.slots = table.slots().to_vec();
    rewrite_pfs_bootstrap_atomic(pfs_path, &header, &bootstrap)?;

    emit_pfs_audit(
        audit.as_ref(),
        AuditAction::KeyRotate,
        AuditOutcome::Success,
        "pfs-key-add",
        format!(
            "added slot {} ('{}') authorized by slot {}",
            new_slot.slot_id, new_label_str, auth_slot_id
        ),
    );
    Ok(bootstrap.slots)
}

/// Revokes `revoke_slot_id` in an encrypted `.pfs` image after authenticating via `auth_provider`.
/// Refuses to revoke the last remaining active slot.
pub fn revoke_pfs_key_slot(
    pfs_path: &Path,
    auth_provider: &dyn KeyProvider,
    revoke_slot_id: KeySlotId,
    audit: Option<SharedAuditSink>,
) -> FsResult<Vec<KeySlotMeta>> {
    let (_file, _len, header, mut bootstrap) = read_pfs_header_and_bootstrap(pfs_path)?;
    let (mut table, _auth_slot_id, _master_key) =
        unlock_slot_with_provider(&bootstrap, auth_provider, audit.as_ref(), "pfs-key-revoke")?;

    let remaining_active = table
        .active_slots()
        .into_iter()
        .filter(|s| s.slot_id != revoke_slot_id)
        .count();
    if remaining_active == 0 {
        emit_pfs_audit(
            audit.as_ref(),
            AuditAction::KeyRevoke,
            AuditOutcome::Denied,
            "pfs-key-revoke",
            format!("refused to revoke last active key slot {revoke_slot_id}"),
        );
        return Err(FsError::InvalidArgument(
            "cannot revoke the last active key slot on an encrypted .pfs image".into(),
        ));
    }

    table.revoke_slot(revoke_slot_id)?;
    bootstrap.slots = table.slots().to_vec();
    rewrite_pfs_bootstrap_atomic(pfs_path, &header, &bootstrap)?;

    emit_pfs_audit(
        audit.as_ref(),
        AuditAction::KeyRevoke,
        AuditOutcome::Success,
        "pfs-key-revoke",
        format!("revoked key slot {revoke_slot_id}"),
    );
    Ok(bootstrap.slots)
}
