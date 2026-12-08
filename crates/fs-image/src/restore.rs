use fs_core::{
    AuditAction, AuditOutcome, BranchId, CapabilitySet, CommitId, CommitOutcome, DurabilityMode,
    FilesystemProvider, FsError, FsResult, HoopaCore, MetaOp, MutationPlan, OperationId,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId, SetAttr, SharedAuditSink,
    SharedKeyProvider, SyncAnchor, VolumeId, WorkspaceId, XattrSetFlags, now_unix_ns,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use zeroize::Zeroizing;

use crate::crypto::{PfsCryptoBootstrap, emit_pfs_audit};
use crate::format::{
    ImageScope, ImageViewSelector, PFS_BLOCK_SIZE, PFS_ENCRYPTED_BLOCK_STRIDE, PfsEntry,
    PfsEntryKind, PfsHeader, PfsManifest, PfsMetadata, PfsTree, PfsVolumeRecord,
    decompress_pfs_block,
};
use crate::git_diag::enforce_git_policy;
use crate::lazy_mount::{open_and_validate_envelope_with_options, resolve_selected_tree};
use crate::merkle::MerkleTree;
use crate::portability::{TargetHostPlatform, ensure_tree_portable};

static RESTORE_OP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageInspectReport {
    pub header: PfsHeader,
    pub manifest: PfsManifest,
    pub tree_count: usize,
    pub volume_count: usize,
    #[serde(default)]
    pub encrypted: bool,
    #[serde(default)]
    pub unlocked: bool,
    #[serde(default)]
    pub crypto_bootstrap: Option<PfsCryptoBootstrap>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageVerifyReport {
    pub header: PfsHeader,
    pub manifest: PfsManifest,
    pub blocks_verified: usize,
    pub verified_data_bytes: u64,
    #[serde(default)]
    pub encrypted: bool,
    #[serde(default)]
    pub decrypted_verified: bool,
    #[serde(default)]
    pub crypto_bootstrap: Option<PfsCryptoBootstrap>,
}

#[derive(Clone)]
pub struct RestoreOptions {
    pub portability: PortabilityProfile,
    pub strict_git: bool,
    pub selector: ImageViewSelector,
    pub target_platform: Option<TargetHostPlatform>,
    pub overwrite: bool,
    pub target_volume_id: Option<VolumeId>,
    pub target_branch: Option<String>,
    pub key_providers: Vec<SharedKeyProvider>,
    pub audit: Option<SharedAuditSink>,
}

impl fmt::Debug for RestoreOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestoreOptions")
            .field("portability", &self.portability)
            .field("strict_git", &self.strict_git)
            .field("selector", &self.selector)
            .field("target_platform", &self.target_platform)
            .field("overwrite", &self.overwrite)
            .field("target_volume_id", &self.target_volume_id)
            .field("target_branch", &self.target_branch)
            .field("key_providers_count", &self.key_providers.len())
            .field("has_audit", &self.audit.is_some())
            .finish()
    }
}

impl Default for RestoreOptions {
    fn default() -> Self {
        Self {
            portability: PortabilityProfile::Native,
            strict_git: false,
            selector: ImageViewSelector::Default,
            target_platform: None,
            overwrite: false,
            target_volume_id: None,
            target_branch: None,
            key_providers: Vec::new(),
            audit: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolRestoreReport {
    pub scope: ImageScope,
    pub restored_volumes: Vec<VolumeId>,
    pub restored_branches: usize,
    pub restored_commits: usize,
    pub restored_snapshots: usize,
    pub restored_sync_anchors: usize,
    pub entries_materialized: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirRestoreReport {
    pub entries_restored: usize,
    pub bytes_restored: u64,
}

/// Inspects `.pfs` header and manifest metadata without scanning data segments (`INV-026`).
/// For encrypted `.pfs` images without keys, returns `encrypted: true, unlocked: false` and the
/// public `PfsCryptoBootstrap` metadata; use [`inspect_image_with_keys`] to unlock and inspect trees.
pub fn inspect_image(pfs_path: &Path) -> FsResult<ImageInspectReport> {
    let env = open_and_validate_envelope_with_options(pfs_path, &[], None, true, "pfs-inspect")?;
    Ok(ImageInspectReport {
        encrypted: env.header.is_encrypted(),
        unlocked: env.unlocked,
        crypto_bootstrap: env.bootstrap,
        header: env.header,
        manifest: env.manifest,
        tree_count: env.metadata.trees.len(),
        volume_count: env.metadata.volumes.len(),
    })
}

/// Inspects an encrypted (or unencrypted) `.pfs` image using `key_providers` to unlock manifest & metadata.
pub fn inspect_image_with_keys(
    pfs_path: &Path,
    key_providers: &[SharedKeyProvider],
    audit: Option<SharedAuditSink>,
) -> FsResult<ImageInspectReport> {
    let env = open_and_validate_envelope_with_options(
        pfs_path,
        key_providers,
        audit.as_ref(),
        false,
        "pfs-inspect",
    )?;
    Ok(ImageInspectReport {
        encrypted: env.header.is_encrypted(),
        unlocked: env.unlocked,
        crypto_bootstrap: env.bootstrap,
        header: env.header,
        manifest: env.manifest,
        tree_count: env.metadata.trees.len(),
        volume_count: env.metadata.volumes.len(),
    })
}

/// Performs full integrity verification of header, footer, `PfsCryptoBootstrap` (if encrypted),
/// `metadata_hash`, and every `64 KiB` BLAKE3 Merkle block in `Data Segments` (`IMG-010`, `INV-026`, `INV-031`).
/// Works without keys on encrypted `.pfs` images by verifying Merkle proofs over ciphertext blocks.
pub fn verify_image(pfs_path: &Path) -> FsResult<ImageVerifyReport> {
    let (report, _) =
        verify_and_load_data_with_options(pfs_path, false, &[], None, true, "pfs-verify")?;
    Ok(report)
}

/// Unlocks and verifies an encrypted (or unencrypted) `.pfs` image end-to-end: header, footer,
/// key slot unlock, `metadata_hash`, AEAD manifest/metadata, ciphertext Merkle proofs (`INV-031`),
/// and AEAD decryption of every `64 KiB` data block.
pub fn verify_image_with_keys(
    pfs_path: &Path,
    key_providers: &[SharedKeyProvider],
    audit: Option<SharedAuditSink>,
) -> FsResult<ImageVerifyReport> {
    let (report, _) = verify_and_load_data_with_options(
        pfs_path,
        false,
        key_providers,
        audit.as_ref(),
        false,
        "pfs-verify",
    )?;
    Ok(report)
}

fn verify_and_load_data_with_options(
    pfs_path: &Path,
    retain_data: bool,
    key_providers: &[SharedKeyProvider],
    audit: Option<&SharedAuditSink>,
    allow_locked_encrypted: bool,
    actor: &str,
) -> FsResult<(ImageVerifyReport, Option<(PfsMetadata, Zeroizing<Vec<u8>>)>)> {
    let env = open_and_validate_envelope_with_options(
        pfs_path,
        key_providers,
        audit,
        allow_locked_encrypted,
        actor,
    )?;
    let is_encrypted = env.header.is_encrypted();
    let is_compressed = env.header.is_compressed();
    let expected_blocks = env.header.expected_block_count_with_plaintext(
        env.bootstrap
            .as_ref()
            .map(|b| b.plaintext_data_len)
            .or_else(|| {
                if is_compressed {
                    Some(env.manifest.total_unique_data_bytes)
                } else {
                    None
                }
            }),
    );

    if is_compressed && is_encrypted && !env.unlocked {
        return Err(FsError::KeyLocked(
            "compressed + encrypted .pfs requires keys to verify variable-length blocks".into(),
        ));
    }

    let mut data_buf = if retain_data {
        let cap = if is_compressed {
            env.manifest.total_unique_data_bytes as usize
        } else {
            env.bootstrap
                .as_ref()
                .map(|b| b.plaintext_data_len as usize)
                .unwrap_or(env.header.data_len as usize)
        };
        Zeroizing::new(Vec::with_capacity(cap))
    } else {
        Zeroizing::new(Vec::new())
    };

    if is_compressed {
        for (blk_idx, entry) in env.manifest.compressed_blocks.iter().enumerate() {
            let raw_off = env.header.data_offset + entry.offset_in_data;
            let stored = env.source.read_exact_at(raw_off, entry.stored_len as usize)?;
            let proof = env.merkle.proof_for_block(blk_idx)?;
            if let Err(e) = MerkleTree::verify_block(&stored, &proof, &env.header.root_hash) {
                emit_pfs_audit(
                    audit,
                    AuditAction::IntegrityTamper,
                    AuditOutcome::Failed,
                    actor,
                    format!("compressed block {blk_idx} merkle verification failed: {e}"),
                );
                return Err(e);
            }
            let decrypted = if let Some(ref crypto) = env.block_crypto {
                match crypto.decrypt_block(&env.header, blk_idx, &stored) {
                    Ok(pt) => Zeroizing::new(pt),
                    Err(e) => {
                        emit_pfs_audit(
                            audit,
                            AuditAction::DecryptionError,
                            AuditOutcome::Failed,
                            actor,
                            format!("compressed block {blk_idx} AEAD decryption failed: {e}"),
                        );
                        return Err(e);
                    }
                }
            } else {
                Zeroizing::new(stored)
            };
            let mut dec_entry = *entry;
            dec_entry.stored_len = decrypted.len() as u32;
            let plain = Zeroizing::new(decompress_pfs_block(&dec_entry, &decrypted)?);
            if retain_data {
                data_buf.extend_from_slice(&plain);
            }
        }
    } else if is_encrypted {
        let stride = PFS_ENCRYPTED_BLOCK_STRIDE as u64;
        for blk_idx in 0..expected_blocks {
            let blk_off = (blk_idx as u64) * stride;
            let blk_len = (env.header.data_len - blk_off).min(stride) as usize;
            let raw_off = env.header.data_offset + blk_off;
            let ct_bytes = env.source.read_exact_at(raw_off, blk_len)?;
            let proof = env.merkle.proof_for_block(blk_idx)?;
            if let Err(e) = MerkleTree::verify_block(&ct_bytes, &proof, &env.header.root_hash) {
                emit_pfs_audit(
                    audit,
                    AuditAction::IntegrityTamper,
                    AuditOutcome::Failed,
                    actor,
                    format!("ciphertext merkle verification failed at block {blk_idx}: {e}"),
                );
                return Err(e);
            }
            if let Some(ref crypto) = env.block_crypto {
                let pt = match crypto.decrypt_block(&env.header, blk_idx, &ct_bytes) {
                    Ok(pt) => Zeroizing::new(pt),
                    Err(e) => {
                        emit_pfs_audit(
                            audit,
                            AuditAction::DecryptionError,
                            AuditOutcome::Failed,
                            actor,
                            format!("block {blk_idx} AEAD decryption failed: {e}"),
                        );
                        return Err(e);
                    }
                };
                if retain_data {
                    data_buf.extend_from_slice(&pt);
                }
            }
        }
    } else if env.header.data_len == 0 {
        let proof = env.merkle.proof_for_block(0)?;
        if let Err(e) = MerkleTree::verify_block(b"", &proof, &env.header.root_hash) {
            emit_pfs_audit(
                audit,
                AuditAction::IntegrityTamper,
                AuditOutcome::Failed,
                actor,
                format!("merkle verification failed at block 0: {e}"),
            );
            return Err(e);
        }
    } else {
        for blk_idx in 0..expected_blocks {
            let blk_off = (blk_idx as u64) * (PFS_BLOCK_SIZE as u64);
            let blk_len = (env.header.data_len - blk_off).min(PFS_BLOCK_SIZE as u64) as usize;
            let raw_off = env.header.data_offset + blk_off;
            let bytes = env.source.read_exact_at(raw_off, blk_len)?;
            let proof = env.merkle.proof_for_block(blk_idx)?;
            if let Err(e) = MerkleTree::verify_block(&bytes, &proof, &env.header.root_hash) {
                emit_pfs_audit(
                    audit,
                    AuditAction::IntegrityTamper,
                    AuditOutcome::Failed,
                    actor,
                    format!("merkle verification failed at block {blk_idx}: {e}"),
                );
                return Err(e);
            }
            if retain_data {
                data_buf.extend_from_slice(&bytes);
            }
        }
    }

    let verified_data_bytes = if is_compressed {
        env.manifest.total_unique_data_bytes
    } else if env.unlocked {
        env.bootstrap
            .as_ref()
            .map(|b| b.plaintext_data_len)
            .unwrap_or(env.header.data_len)
    } else {
        env.header.data_len
    };
    let report = ImageVerifyReport {
        header: env.header,
        manifest: env.manifest,
        blocks_verified: expected_blocks,
        verified_data_bytes,
        encrypted: is_encrypted,
        decrypted_verified: env.unlocked,
        crypto_bootstrap: env.bootstrap,
    };
    let payload = if retain_data {
        Some((env.metadata, data_buf))
    } else {
        None
    };
    Ok((report, payload))
}

fn read_entry_payload(entry: &PfsEntry, data_buf: &[u8]) -> FsResult<Vec<u8>> {
    if entry.size == 0 || entry.extents.is_empty() {
        return Ok(vec![0u8; entry.size as usize]);
    }
    let sz = usize::try_from(entry.size)
        .map_err(|_| FsError::CorruptionDetected("entry size overflows usize".into()))?;
    let mut out = vec![0u8; sz];
    for ext in &entry.extents {
        let src_start = ext.data_offset as usize;
        let src_end = src_start
            .checked_add(ext.len as usize)
            .ok_or_else(|| FsError::CorruptionDetected("extent offset overflow".into()))?;
        let dst_start = ext.logical_offset as usize;
        let dst_end = dst_start
            .checked_add(ext.len as usize)
            .ok_or_else(|| FsError::CorruptionDetected("logical offset overflow".into()))?;
        if src_end > data_buf.len() || dst_end > out.len() {
            return Err(FsError::CorruptionDetected(
                "extent slice out of bounds during restore".into(),
            ));
        }
        out[dst_start..dst_end].copy_from_slice(&data_buf[src_start..src_end]);
    }
    Ok(out)
}

fn clear_branch_root(
    core: &HoopaCore,
    ws: &fs_core::Workspace,
    sess: &fs_core::Session,
) -> FsResult<()> {
    let page = core.fs().readdir(ws, sess, "/", None, 0)?;
    for d in page.entries {
        let abs = format!("/{}", d.name);
        let st = core.fs().lstat(ws, sess, &abs)?;
        if st.kind == fs_core::NodeKind::Dir {
            clear_dir_rec(core, ws, sess, &abs)?;
            core.fs().rmdir(ws, sess, &abs)?;
        } else {
            core.fs().unlink(ws, sess, &abs)?;
        }
    }
    Ok(())
}

fn clear_dir_rec(
    core: &HoopaCore,
    ws: &fs_core::Workspace,
    sess: &fs_core::Session,
    abs_dir: &str,
) -> FsResult<()> {
    let page = core.fs().readdir(ws, sess, abs_dir, None, 0)?;
    for d in page.entries {
        let child = format!("{abs_dir}/{}", d.name);
        let st = core.fs().lstat(ws, sess, &child)?;
        if st.kind == fs_core::NodeKind::Dir {
            clear_dir_rec(core, ws, sess, &child)?;
            core.fs().rmdir(ws, sess, &child)?;
        } else {
            core.fs().unlink(ws, sess, &child)?;
        }
    }
    Ok(())
}

fn materialize_tree_into_branch(
    core: &HoopaCore,
    volume_id: VolumeId,
    branch_id: BranchId,
    tree: &PfsTree,
    data_buf: &[u8],
) -> FsResult<usize> {
    let ws_id = WorkspaceId(90_000 + RESTORE_OP_SEQ.fetch_add(1, Ordering::Relaxed));
    let ws = core.open_workspace(
        ws_id,
        volume_id,
        branch_id,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(ws_id.0), ws_id, "pfs-restore");
    clear_branch_root(core, &ws, &sess)?;

    // Ensure sorted parent-first ordering: dirs first (shortest path), then files/symlinks.
    let mut dirs: Vec<&PfsEntry> = tree
        .entries
        .iter()
        .filter(|e| e.kind == PfsEntryKind::Dir)
        .collect();
    dirs.sort_by(|a, b| {
        a.path
            .matches('/')
            .count()
            .cmp(&b.path.matches('/').count())
            .then_with(|| a.path.cmp(&b.path))
    });

    let mut created_dirs = HashSet::new();
    for dir in &dirs {
        ensure_parent_dirs(core, &ws, &sess, &dir.path, true, &mut created_dirs, dir.mode, dir.mtime_ns)?;
        let abs = format!("/{}", dir.path);
        core.fs().set_attr(
            &ws,
            &sess,
            &abs,
            SetAttr {
                mode: Some(dir.mode),
                uid: Some(dir.uid),
                gid: Some(dir.gid),
                atime_ns: Some(dir.atime_ns),
                mtime_ns: Some(dir.mtime_ns),
            },
            dir.ctime_ns.max(1),
        )?;
        for (k, v) in &dir.xattrs {
            core.fs().as_ref().setxattr(
                &ws,
                &sess,
                &abs,
                k,
                v,
                XattrSetFlags::Default,
                dir.ctime_ns.max(1),
            )?;
        }
    }

    let mut restored_inodes: HashMap<u64, String> = HashMap::new();
    for entry in tree.entries.iter().filter(|e| e.kind != PfsEntryKind::Dir) {
        if let Some((parent, _)) = entry.path.rsplit_once('/') {
            ensure_parent_dirs(
                core,
                &ws,
                &sess,
                parent,
                false,
                &mut created_dirs,
                0o755,
                entry.mtime_ns.max(1),
            )?;
        }
        let abs = format!("/{}" , entry.path);
        match entry.kind {
            PfsEntryKind::Dir => {}
            PfsEntryKind::Symlink => {
                if let Some(cid) = entry.canonical_inode_id {
                    if let Some(first_abs) = restored_inodes.get(&cid) {
                        core.fs().as_ref().link(&ws, &sess, first_abs, &abs)?;
                        continue;
                    }
                }
                let target = entry.symlink_target.as_deref().ok_or_else(|| {
                    FsError::CorruptionDetected("missing symlink target".into())
                })?;
                core.fs()
                    .symlink(&ws, &sess, &abs, target, entry.ctime_ns.max(1))?;
                // Update timestamps/uid/gid without failing on symlink mode specifics.
                let branch = core
                    .meta()
                    .get_branch(branch_id)?
                    .ok_or(FsError::NotFound)?;
                let ino = core.fs().lookup(&ws, &sess, &abs).or_else(|_| {
                    // For external/unresolvable targets, lookup_child from parent directly:
                    let (parent_abs, name) = match abs.rsplit_once('/') {
                        Some(("", n)) => ("/", n),
                        Some((p, n)) => (p, n),
                        None => ("/", abs.as_str()),
                    };
                    let p_ino = if parent_abs == "/" {
                        ROOT_INODE_ID
                    } else {
                        core.fs().lookup(&ws, &sess, parent_abs)?
                    };
                    core.fs().lookup_child(&ws, &sess, p_ino, name)
                })?;
                if let Some(mut meta) = core.meta().get_inode(branch_id, ino)? {
                    meta.mode = entry.mode;
                    meta.uid = entry.uid;
                    meta.gid = entry.gid;
                    meta.atime_ns = entry.atime_ns;
                    meta.mtime_ns = entry.mtime_ns;
                    meta.ctime_ns = entry.ctime_ns;
                    meta.xattrs = entry.xattrs.clone();
                    let op_id = OperationId(RESTORE_OP_SEQ.fetch_add(1, Ordering::Relaxed));
                    let ops = vec![MetaOp::PutInode(meta)];
                    let digest = MutationPlan::compute_digest(branch_id, branch.epoch, &[], &ops);
                    let plan = MutationPlan {
                        op_id,
                        payload_digest: digest,
                        branch_id,
                        expected_epoch: branch.epoch,
                        durability: if core.meta().capabilities().durable_persistence {
                            DurabilityMode::Durable
                        } else {
                            DurabilityMode::Volatile
                        },
                        checks: Vec::new(),
                        ops,
                    };
                    if let CommitOutcome::Conflict { reason } | CommitOutcome::Aborted { reason } =
                        core.meta().apply_plan(plan)?
                    {
                        return Err(FsError::Conflict(reason));
                    }
                }
                if let Some(cid) = entry.canonical_inode_id {
                    restored_inodes.insert(cid, abs);
                }
            }
            PfsEntryKind::File => {
                if let Some(cid) = entry.canonical_inode_id {
                    if let Some(first_abs) = restored_inodes.get(&cid) {
                        core.fs().as_ref().link(&ws, &sess, first_abs, &abs)?;
                        continue;
                    }
                }
                let bytes = read_entry_payload(entry, data_buf)?;
                let now = entry.ctime_ns.max(1);
                core.fs()
                    .create_file(&ws, &sess, &abs, entry.mode, now)?;
                if !bytes.is_empty() {
                    core.fs().write_file(&ws, &sess, &abs, &bytes, now)?;
                }
                core.fs().set_attr(
                    &ws,
                    &sess,
                    &abs,
                    SetAttr {
                        mode: Some(entry.mode),
                        uid: Some(entry.uid),
                        gid: Some(entry.gid),
                        atime_ns: Some(entry.atime_ns),
                        mtime_ns: Some(entry.mtime_ns),
                    },
                    now,
                )?;
                for (k, v) in &entry.xattrs {
                    core.fs().as_ref().setxattr(
                        &ws,
                        &sess,
                        &abs,
                        k,
                        v,
                        XattrSetFlags::Default,
                        now,
                    )?;
                }
                if let Some(cid) = entry.canonical_inode_id {
                    restored_inodes.insert(cid, abs);
                }
            }
        }
    }

    Ok(tree.entries.len())
}

#[allow(clippy::too_many_arguments)]
fn ensure_parent_dirs(
    core: &HoopaCore,
    ws: &fs_core::Workspace,
    sess: &fs_core::Session,
    rel_dir: &str,
    exact_leaf: bool,
    created: &mut HashSet<String>,
    mode: u32,
    now_ns: u64,
) -> FsResult<()> {
    let mut cur = String::new();
    let parts: Vec<&str> = rel_dir.split('/').collect();
    for (idx, seg) in parts.iter().enumerate() {
        if !cur.is_empty() {
            cur.push('/');
        }
        cur.push_str(seg);
        if created.insert(cur.clone()) {
            let abs = format!("/{cur}");
            let m = if exact_leaf && idx + 1 == parts.len() {
                mode
            } else {
                0o755
            };
            match core.fs().mkdir(ws, sess, &abs, m, now_ns.max(1)) {
                Ok(_) | Err(FsError::AlreadyExists) => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

fn topologically_sort_commits(vol: &PfsVolumeRecord) -> Vec<&crate::format::PfsCommitRecord> {
    let by_id: HashMap<CommitId, &crate::format::PfsCommitRecord> =
        vol.commits.iter().map(|c| (c.node.id, c)).collect();
    let mut in_deg: BTreeMap<CommitId, usize> = BTreeMap::new();
    let mut dependents: HashMap<CommitId, Vec<CommitId>> = HashMap::new();

    for c in &vol.commits {
        let mut deg = 0usize;
        for &p in &c.node.parents {
            if by_id.contains_key(&p) {
                deg += 1;
                dependents.entry(p).or_default().push(c.node.id);
            }
        }
        in_deg.insert(c.node.id, deg);
    }

    let mut q = VecDeque::new();
    for (&cid, &deg) in &in_deg {
        if deg == 0 {
            q.push_back(cid);
        }
    }

    let mut ordered = Vec::with_capacity(vol.commits.len());
    let mut seen = HashSet::new();
    while let Some(cid) = q.pop_front() {
        if !seen.insert(cid) {
            continue;
        }
        if let Some(rec) = by_id.get(&cid) {
            ordered.push(*rec);
        }
        if let Some(deps) = dependents.get(&cid) {
            let mut sorted_deps = deps.clone();
            sorted_deps.sort_by_key(|id| id.0);
            for d in sorted_deps {
                if let Some(deg) = in_deg.get_mut(&d) {
                    *deg = deg.saturating_sub(1);
                    if *deg == 0 {
                        q.push_back(d);
                    }
                }
            }
        }
    }
    for c in &vol.commits {
        if !seen.contains(&c.node.id) {
            ordered.push(c);
        }
    }
    ordered
}

fn find_tree<'a>(meta: &'a PfsMetadata, tree_id: u64) -> FsResult<&'a PfsTree> {
    meta.trees
        .iter()
        .find(|t| t.tree_id == tree_id)
        .ok_or_else(|| FsError::CorruptionDetected(format!("missing tree_id {tree_id}")))
}

/// Atomically verifies and restores a `.pfs` image into `target_core` (`IMG-003`, `INV-014`).
pub fn restore_to_pool(
    pfs_path: &Path,
    target_core: &HoopaCore,
    opts: &RestoreOptions,
) -> FsResult<PoolRestoreReport> {
    let (verify, payload) = verify_and_load_data_with_options(
        pfs_path,
        true,
        &opts.key_providers,
        opts.audit.as_ref(),
        false,
        "pfs-restore-pool",
    )?;
    let (metadata, data_buf) = payload.unwrap();

    for tree in &metadata.trees {
        if opts.portability == PortabilityProfile::Portable {
            ensure_tree_portable(
                &tree.entries,
                PortabilityProfile::Portable,
                TargetHostPlatform::PortableAll,
                false,
            )?;
        }
    }
    enforce_git_policy(&verify.manifest.git_report, opts.strict_git)?;

    let existing_vols: HashSet<VolumeId> = target_core.meta().list_volumes()?.into_iter().collect();

    if metadata.volumes.is_empty() {
        let tree = resolve_selected_tree(&metadata, &opts.selector)?;
        let vol_id = opts.target_volume_id.unwrap_or(VolumeId(1));
        if existing_vols.contains(&vol_id) && !opts.overwrite {
            return Err(FsError::AlreadyExists);
        }
        let branch_id = if !existing_vols.contains(&vol_id) {
            let (main_br, _) = target_core.init_volume(vol_id, 0o755)?;
            if let Some(ref bname) = opts.target_branch {
                if bname != "main" {
                    let main_meta = target_core.meta().get_branch(main_br)?.ok_or(FsError::NotFound)?;
                    target_core
                        .meta()
                        .create_branch(vol_id, bname.clone(), main_meta.head_commit, now_unix_ns())?
                        .id
                } else {
                    main_br
                }
            } else {
                main_br
            }
        } else {
            let bname = opts.target_branch.as_deref().unwrap_or("main");
            let branches = target_core.meta().list_branches(vol_id)?;
            if let Some(found) = branches.into_iter().find(|b| b.name == bname) {
                found.id
            } else {
                let main_br = target_core
                    .meta()
                    .list_branches(vol_id)?
                    .into_iter()
                    .next()
                    .ok_or(FsError::NotFound)?;
                target_core
                    .meta()
                    .create_branch(vol_id, bname.to_string(), main_br.head_commit, now_unix_ns())?
                    .id
            }
        };

        let entries_materialized =
            materialize_tree_into_branch(target_core, vol_id, branch_id, &tree, &data_buf)?;
        let _ = target_core.ver().publish_commit(
            branch_id,
            Some("restored from .pfs".into()),
            fs_core::ChangeSummary::default(),
            now_unix_ns(),
        )?;
        if target_core.meta().capabilities().durable_persistence {
            target_core.blob().sync_staged()?;
            target_core.meta().sync_durable()?;
        }
        return Ok(PoolRestoreReport {
            scope: verify.manifest.scope,
            restored_volumes: vec![vol_id],
            restored_branches: 1,
            restored_commits: 1,
            restored_snapshots: 0,
            restored_sync_anchors: 0,
            entries_materialized,
        });
    }

    // Multi-tree Volume / Pool restoration
    for vol_rec in &metadata.volumes {
        let target_vol = if metadata.volumes.len() == 1 {
            opts.target_volume_id.unwrap_or(vol_rec.volume_id)
        } else {
            vol_rec.volume_id
        };
        if existing_vols.contains(&target_vol) {
            return Err(FsError::AlreadyExists);
        }
    }

    let mut restored_volumes = Vec::new();
    let mut restored_branches = 0usize;
    let mut restored_commits = 0usize;
    let mut restored_snapshots = 0usize;
    let mut restored_sync_anchors = 0usize;
    let mut entries_materialized = 0usize;

    for vol_rec in &metadata.volumes {
        let target_vol = if metadata.volumes.len() == 1 {
            opts.target_volume_id.unwrap_or(vol_rec.volume_id)
        } else {
            vol_rec.volume_id
        };
        let (new_main_br, new_root_commit) = target_core.init_volume(target_vol, 0o755)?;
        restored_volumes.push(target_vol);

        let mut commit_map: HashMap<CommitId, CommitId> = HashMap::new();
        let mut branch_map: HashMap<BranchId, BranchId> = HashMap::new();

        if let Some(old_main) = vol_rec.branches.iter().find(|b| b.meta.name == "main") {
            branch_map.insert(old_main.meta.id, new_main_br);
        }
        if vol_rec.root_commit.0 != 0 {
            commit_map.insert(vol_rec.root_commit, new_root_commit);
            restored_commits += 1;
        }

        let ordered_commits = topologically_sort_commits(vol_rec);
        for c in ordered_commits {
            if c.node.id == vol_rec.root_commit {
                continue;
            }
            let target_br = if let Some(&mapped_br) = branch_map.get(&c.node.branch_id) {
                mapped_br
            } else if let Some(br_rec) = vol_rec.branches.iter().find(|b| b.meta.id == c.node.branch_id) {
                let base = br_rec
                    .meta
                    .base_commit
                    .and_then(|old_c| commit_map.get(&old_c).copied())
                    .unwrap_or(new_root_commit);
                let created = target_core.meta().create_branch(
                    target_vol,
                    br_rec.meta.name.clone(),
                    base,
                    br_rec.meta.created_ns,
                )?;
                branch_map.insert(br_rec.meta.id, created.id);
                created.id
            } else {
                new_main_br
            };

            let tree = find_tree(&metadata, c.tree_id)?;
            entries_materialized +=
                materialize_tree_into_branch(target_core, target_vol, target_br, tree, &data_buf)?;
            let mapped_parents: Vec<CommitId> = c
                .node
                .parents
                .iter()
                .filter_map(|p| commit_map.get(p).copied())
                .collect();
            let new_c = target_core.meta().publish_restored_commit(
                target_vol,
                target_br,
                mapped_parents,
                c.node.lineage_id,
                c.node.message.clone(),
                c.node.created_ns,
            )?;
            commit_map.insert(c.node.id, new_c.id);
            restored_commits += 1;
        }

        // Restore all snapshots against their exact commit tree
        for snap in &vol_rec.snapshots {
            let base_commit = commit_map
                .get(&snap.meta.commit_id)
                .copied()
                .unwrap_or(new_root_commit);
            let tmp_name = format!("__pfs_snap_tmp_{}", snap.meta.id.0);
            let tmp_br = target_core.meta().create_branch(
                target_vol,
                tmp_name,
                base_commit,
                snap.meta.created_ns,
            )?;
            if !commit_map.contains_key(&snap.meta.commit_id) {
                let snap_tree = find_tree(&metadata, snap.tree_id)?;
                entries_materialized += materialize_tree_into_branch(
                    target_core,
                    target_vol,
                    tmp_br.id,
                    snap_tree,
                    &data_buf,
                )?;
            }
            let _ = target_core.meta().create_snapshot(
                target_vol,
                tmp_br.id,
                snap.meta.name.clone(),
                snap.meta.durable,
                snap.meta.created_ns,
            )?;
            let _ = target_core.meta().delete_branch(tmp_br.id);
            restored_snapshots += 1;
        }

        // Restore every branch active head tree
        for br in &vol_rec.branches {
            let target_br = if let Some(&mapped_br) = branch_map.get(&br.meta.id) {
                mapped_br
            } else {
                let base = br
                    .meta
                    .base_commit
                    .and_then(|old_c| commit_map.get(&old_c).copied())
                    .unwrap_or(new_root_commit);
                let created = target_core.meta().create_branch(
                    target_vol,
                    br.meta.name.clone(),
                    base,
                    br.meta.created_ns,
                )?;
                branch_map.insert(br.meta.id, created.id);
                created.id
            };
            let head_tree = find_tree(&metadata, br.head_tree_id)?;
            entries_materialized +=
                materialize_tree_into_branch(target_core, target_vol, target_br, head_tree, &data_buf)?;
            restored_branches += 1;
        }

        for anc in &vol_rec.sync_anchors {
            let mapped_c = commit_map
                .get(&anc.commit_id)
                .copied()
                .unwrap_or(new_root_commit);
            target_core.meta().register_sync_anchor(SyncAnchor {
                anchor_id: anc.anchor_id,
                volume_id: target_vol,
                commit_id: mapped_c,
                label: anc.label.clone(),
            })?;
            restored_sync_anchors += 1;
        }
    }

    if target_core.meta().capabilities().durable_persistence {
        target_core.blob().sync_staged()?;
        target_core.meta().sync_durable()?;
    }

    Ok(PoolRestoreReport {
        scope: verify.manifest.scope,
        restored_volumes,
        restored_branches,
        restored_commits,
        restored_snapshots,
        restored_sync_anchors,
        entries_materialized,
    })
}

/// Atomically verifies and restores a selected `.pfs` view into a host OS directory (`IMG-003`, `INV-014`, `INV-018`).
///
/// Fails closed on any Merkle corruption, `PortabilityProfile` violation, or Git strict-policy failure
/// before altering `target_dir`.
pub fn restore_to_directory(
    pfs_path: &Path,
    target_dir: &Path,
    opts: &RestoreOptions,
) -> FsResult<DirRestoreReport> {
    let (verify, payload) = verify_and_load_data_with_options(
        pfs_path,
        true,
        &opts.key_providers,
        opts.audit.as_ref(),
        false,
        "pfs-restore-dir",
    )?;
    let (metadata, data_buf) = payload.unwrap();
    let tree = resolve_selected_tree(&metadata, &opts.selector)?;

    let target_platform = opts.target_platform.unwrap_or_else(TargetHostPlatform::current);
    ensure_tree_portable(&tree.entries, opts.portability, target_platform, true)?;
    enforce_git_policy(&verify.manifest.git_report, opts.strict_git)?;

    if target_dir.exists() && !opts.overwrite {
        return Err(FsError::AlreadyExists);
    }

    let parent = target_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|e| FsError::Io(e.to_string()))?;

    let pid = std::process::id();
    let seq = RESTORE_OP_SEQ.fetch_add(1, Ordering::Relaxed);
    let stage_dir = parent.join(format!(
        ".hoopafs-restore-stage-{pid}-{}-{seq}",
        now_unix_ns()
    ));
    fs::create_dir_all(&stage_dir).map_err(|e| FsError::Io(e.to_string()))?;

    let mut bytes_restored = 0u64;
    let mut entries_restored = 0usize;

    let stage_res = (|| -> FsResult<()> {
        for entry in tree.entries.iter().filter(|e| e.kind == PfsEntryKind::Dir) {
            let p = stage_dir.join(&entry.path);
            fs::create_dir_all(&p).map_err(|e| FsError::Io(e.to_string()))?;
            entries_restored += 1;
        }
        let mut restored_host_inodes: HashMap<u64, std::path::PathBuf> = HashMap::new();
        for entry in tree.entries.iter().filter(|e| e.kind == PfsEntryKind::File) {
            let p = stage_dir.join(&entry.path);
            if let Some(dp) = p.parent() {
                fs::create_dir_all(dp).map_err(|e| FsError::Io(e.to_string()))?;
            }
            if let Some(cid) = entry.canonical_inode_id {
                if let Some(first_path) = restored_host_inodes.get(&cid) {
                    fs::hard_link(first_path, &p).map_err(|e| {
                        FsError::PortabilityViolation(format!(
                            "host hardlink unsupported for {}: {e}",
                            entry.path
                        ))
                    })?;
                    entries_restored += 1;
                    continue;
                }
            }
            let bytes = read_entry_payload(entry, &data_buf)?;
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&p)
                .map_err(|e| FsError::Io(e.to_string()))?;
            f.write_all(&bytes).map_err(|e| FsError::Io(e.to_string()))?;
            f.sync_all().map_err(|e| FsError::Io(e.to_string()))?;
            drop(f);

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let perms = fs::Permissions::from_mode(entry.mode & 0o7777);
                fs::set_permissions(&p, perms).map_err(|e| FsError::Io(e.to_string()))?;
            }
            if let Some(cid) = entry.canonical_inode_id {
                restored_host_inodes.insert(cid, p.clone());
            }
            bytes_restored += bytes.len() as u64;
            entries_restored += 1;
        }
        for entry in tree.entries.iter().filter(|e| e.kind == PfsEntryKind::Symlink) {
            let p = stage_dir.join(&entry.path);
            if let Some(dp) = p.parent() {
                fs::create_dir_all(dp).map_err(|e| FsError::Io(e.to_string()))?;
            }
            let target = entry
                .symlink_target
                .as_deref()
                .ok_or_else(|| FsError::CorruptionDetected("missing symlink target".into()))?;
            create_host_symlink(target, &p, &stage_dir)?;
            entries_restored += 1;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for entry in tree.entries.iter().filter(|e| e.kind == PfsEntryKind::Dir) {
                let p = stage_dir.join(&entry.path);
                let perms = fs::Permissions::from_mode(entry.mode & 0o7777);
                fs::set_permissions(&p, perms).map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        Ok(())
    })();

    if let Err(e) = stage_res {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(e);
    }

    if let Err(e) = swap_dir_atomic(&stage_dir, target_dir, opts.overwrite) {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(e);
    }

    Ok(DirRestoreReport {
        entries_restored,
        bytes_restored,
    })
}

fn create_host_symlink(target: &str, link_path: &Path, stage_root: &Path) -> FsResult<()> {
    #[cfg(unix)]
    {
        let _ = stage_root;
        std::os::unix::fs::symlink(target, link_path).map_err(|e| FsError::Io(e.to_string()))
    }
    #[cfg(windows)]
    {
        let is_dir = link_path
            .parent()
            .map(|p| p.join(target))
            .filter(|resolved| resolved.starts_with(stage_root))
            .and_then(|resolved| fs::symlink_metadata(resolved).ok())
            .map(|m| m.is_dir())
            .unwrap_or(false);
        let res = if is_dir {
            std::os::windows::fs::symlink_dir(target, link_path)
        } else {
            std::os::windows::fs::symlink_file(target, link_path)
        };
        res.map_err(|e| FsError::PortabilityViolation(format!("host symlink unsupported: {e}")))
    }
}

fn swap_dir_atomic(stage_dir: &Path, target_dir: &Path, overwrite: bool) -> FsResult<()> {
    if !target_dir.exists() {
        return fs::rename(stage_dir, target_dir).map_err(|e| FsError::Io(e.to_string()));
    }
    if !overwrite {
        return Err(FsError::AlreadyExists);
    }
    let backup = target_dir.with_file_name(format!(
        ".hoopafs-restore-bak-{}-{}",
        std::process::id(),
        now_unix_ns()
    ));
    fs::rename(target_dir, &backup).map_err(|e| FsError::Io(e.to_string()))?;
    match fs::rename(stage_dir, target_dir) {
        Ok(()) => {
            let _ = fs::remove_dir_all(&backup);
            Ok(())
        }
        Err(e) => {
            let _ = fs::rename(&backup, target_dir);
            Err(FsError::Io(e.to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::export::{
        export_branch, export_directory, export_pool, export_snapshot, export_volume,
        export_workspace, ExportOptions,
    };
    use crate::lazy_mount::PortableImageLower;
    use fs_core::{
        DurabilityMode, FilesystemProfile, FrozenLower, INLINE_THRESHOLD_DEFAULT, LayoutConfig,
        OverlayCopyUpMode, PoolId, PoolReservesConfig,
    };
    use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
    use std::sync::Arc;

    fn make_pack_core(dir: &Path) -> HoopaCore {
        open_pool(
            StorageBackendKind::Pack {
                path: dir.to_path_buf(),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 32,
                },
                segment_size_bytes: 16 * 1024 * 1024,
            },
            PoolOpenOptions {
                pool_id: PoolId(7),
                profile: FilesystemProfile::DurableStorage,
                durability: DurabilityMode::Durable,
                reserves: PoolReservesConfig::default(),
                layout: LayoutConfig {
                    inline_threshold: INLINE_THRESHOLD_DEFAULT,
                    ..Default::default()
                },
                l1_cache_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap()
    }

    #[test]
    fn multi_granularity_export_and_cross_backend_restore() {
        let tmp = tempfile::tempdir().unwrap();
        let core = make_pack_core(&tmp.path().join("src_pool"));
        let (main_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            main_br,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(1), WorkspaceId(1), "test");

        core.fs().mkdir(&ws, &sess, "/app", 0o755, 10).unwrap();
        core.fs()
            .write_file(&ws, &sess, "/app/run.sh", b"#!/bin/sh\necho ok\n", 11)
            .unwrap();
        core.fs()
            .set_attr(
                &ws,
                &sess,
                "/app/run.sh",
                SetAttr {
                    mode: Some(0o755),
                    ..Default::default()
                },
                12,
            )
            .unwrap();
        core.fs()
            .symlink(&ws, &sess, "/app/latest", "run.sh", 13)
            .unwrap();

        let snap = core
            .ver()
            .create_snapshot(VolumeId(1), main_br, "v1".into(), true, 14)
            .unwrap();
        core.meta()
            .register_sync_anchor(SyncAnchor {
                anchor_id: 77,
                volume_id: VolumeId(1),
                commit_id: snap.commit_id,
                label: "sync-v1".into(),
            })
            .unwrap();

        let feat = core
            .ver()
            .create_branch(VolumeId(1), "feat".into(), snap.commit_id, 15)
            .unwrap();
        let ws_feat = core.open_workspace(
            WorkspaceId(2),
            VolumeId(1),
            feat.id,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess_feat = core.new_session(SessionId(2), WorkspaceId(2), "feat");
        core.fs()
            .write_file(&ws_feat, &sess_feat, "/app/feat.txt", b"branch-only", 16)
            .unwrap();
        core.fs()
            .write_file(&ws, &sess, "/app/extra.txt", b"main-v2", 17)
            .unwrap();

        let opts = ExportOptions::default();
        let p_snap = tmp.path().join("snap.pfs");
        let p_br = tmp.path().join("branch.pfs");
        let p_ws = tmp.path().join("ws.pfs");
        let p_vol = tmp.path().join("vol.pfs");
        let p_pool = tmp.path().join("pool.pfs");

        export_snapshot(&core, VolumeId(1), snap.id, &p_snap, &opts).unwrap();
        export_branch(&core, VolumeId(1), feat.id, &p_br, &opts).unwrap();
        export_workspace(core.fs().as_ref(), &ws, &sess, &p_ws, &opts).unwrap();
        export_volume(&core, VolumeId(1), &p_vol, &opts).unwrap();
        export_pool(&core, &p_pool, &opts).unwrap();

        assert_eq!(verify_image(&p_pool).unwrap().blocks_verified, 1);
        let info = inspect_image(&p_pool).unwrap();
        assert_eq!(info.volume_count, 1);

        // Restore full pool into DualRegionImage and Memory backends
        let dual = open_pool(
            StorageBackendKind::DualRegionImage {
                path: tmp.path().join("restored_dual.img"),
            },
            PoolOpenOptions::default(),
        )
        .unwrap();
        let rep = restore_to_pool(&p_pool, &dual, &RestoreOptions::default()).unwrap();
        assert_eq!(rep.restored_volumes, vec![VolumeId(1)]);
        assert_eq!(rep.restored_branches, 2);
        assert_eq!(rep.restored_snapshots, 1);
        assert_eq!(rep.restored_sync_anchors, 1);

        let dual_branches = dual.meta().list_branches(VolumeId(1)).unwrap();
        let dual_feat = dual_branches.iter().find(|b| b.name == "feat").unwrap();
        let d_ws = dual.open_workspace(
            WorkspaceId(10),
            VolumeId(1),
            dual_feat.id,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let d_sess = dual.new_session(SessionId(10), WorkspaceId(10), "verify");
        assert_eq!(
            dual.fs().read_file(&d_ws, &d_sess, "/app/feat.txt").unwrap().as_ref(),
            b"branch-only"
        );
        assert_eq!(
            dual.fs().lstat(&d_ws, &d_sess, "/app/run.sh").unwrap().mode & 0o777,
            0o755
        );
        assert_eq!(
            dual.fs().readlink(&d_ws, &d_sess, "/app/latest").unwrap(),
            "run.sh"
        );
        assert_eq!(dual.meta().list_sync_anchors(VolumeId(1)).unwrap().len(), 1);

        // Mount Volume .pfs via PortableImageLower with branch selector
        let lower = PortableImageLower::open(
            &p_vol,
            ImageViewSelector::VolumeBranch {
                volume_id: VolumeId(1),
                branch: "feat".into(),
            },
        )
        .unwrap();
        let app_ino = lower.lookup(ROOT_INODE_ID, "app").unwrap().unwrap();
        let feat_ino = lower.lookup(app_ino, "feat.txt").unwrap().unwrap();
        assert_eq!(lower.read_range(feat_ino, 0, 100).unwrap().as_ref(), b"branch-only");

        // Export Overlay workspace over PortableImageLower (`INV-012` + merged overlay export)
        let ov_core = open_pool(
            StorageBackendKind::Memory,
            PoolOpenOptions {
                profile: FilesystemProfile::EphemeralAgent,
                durability: DurabilityMode::Volatile,
                ..Default::default()
            },
        )
        .unwrap();
        let (ov_br, _) = ov_core.init_volume(VolumeId(2), 0o755).unwrap();
        let ov = ov_core.open_overlay_provider(
            ov_br,
            Arc::new(lower),
            OverlayCopyUpMode::ExtentCopyUp,
        );
        let ov_ws = ov_core.open_workspace(
            WorkspaceId(30),
            VolumeId(2),
            ov_br,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let ov_sess = ov_core.new_session(SessionId(30), WorkspaceId(30), "ov");
        ov.write_file(&ov_ws, &ov_sess, "/app/added.txt", b"overlay-new", 20)
            .unwrap();
        let p_ov = tmp.path().join("ov_ws.pfs");
        export_workspace(ov.as_ref(), &ov_ws, &ov_sess, &p_ov, &opts).unwrap();

        let mem_restore = open_pool(
            StorageBackendKind::Memory,
            PoolOpenOptions {
                profile: FilesystemProfile::EphemeralAgent,
                durability: DurabilityMode::Volatile,
                ..Default::default()
            },
        )
        .unwrap();
        restore_to_pool(&p_ov, &mem_restore, &RestoreOptions::default()).unwrap();
        let m_br = mem_restore.meta().list_branches(VolumeId(1)).unwrap()[0].id;
        let m_ws = mem_restore.open_workspace(
            WorkspaceId(40),
            VolumeId(1),
            m_br,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let m_sess = mem_restore.new_session(SessionId(40), WorkspaceId(40), "m");
        assert_eq!(
            mem_restore.fs().read_file(&m_ws, &m_sess, "/app/added.txt").unwrap().as_ref(),
            b"overlay-new"
        );
        assert_eq!(
            mem_restore.fs().read_file(&m_ws, &m_sess, "/app/feat.txt").unwrap().as_ref(),
            b"branch-only"
        );
    }

    #[test]
    fn directory_export_restore_and_fail_closed_atomicity() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src_dir");
        fs::create_dir_all(src.join("nested")).unwrap();
        fs::write(src.join("a.txt"), b"alpha").unwrap();
        fs::write(src.join("nested/b.txt"), b"beta").unwrap();

        let pfs = tmp.path().join("dir.pfs");
        export_directory(&src, &pfs, &ExportOptions::default()).unwrap();

        let dst = tmp.path().join("dst_dir");
        fs::create_dir_all(&dst).unwrap();
        fs::write(dst.join("sentinel.txt"), b"keep-me").unwrap();

        // Corrupt 1 byte inside data payload -> restore_to_directory must fail before touching dst
        let mut raw = fs::read(&pfs).unwrap();
        let hdr = PfsHeader::from_bytes(&raw).unwrap();
        let bad_pfs = tmp.path().join("bad.pfs");
        raw[hdr.data_offset as usize] ^= 0x01;
        fs::write(&bad_pfs, &raw).unwrap();

        let res = restore_to_directory(
            &bad_pfs,
            &dst,
            &RestoreOptions {
                overwrite: true,
                ..Default::default()
            },
        );
        assert!(matches!(res, Err(FsError::CorruptionDetected(_))));
        assert_eq!(fs::read(dst.join("sentinel.txt")).unwrap(), b"keep-me");
        assert!(!dst.join("a.txt").exists());

        // Valid overwrite restore succeeds cleanly
        let ok = restore_to_directory(
            &pfs,
            &dst,
            &RestoreOptions {
                overwrite: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(ok.entries_restored, 3);
        assert_eq!(fs::read(dst.join("a.txt")).unwrap(), b"alpha");
        assert_eq!(fs::read(dst.join("nested/b.txt")).unwrap(), b"beta");
    }

    #[test]
    fn pfs_hardlink_xattr_export_restore_pool_and_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let core = make_pack_core(&tmp.path().join("src_pool"));
        let (main_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            main_br,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(1), WorkspaceId(1), "test");

        core.fs().mkdir(&ws, &sess, "/dir", 0o755, 10).unwrap();
        core.fs()
            .as_ref()
            .setxattr(
                &ws,
                &sess,
                "/dir",
                "user.dir_tag",
                b"dir-meta",
                XattrSetFlags::Create,
                11,
            )
        .unwrap();
        let payload = b"shared-hardlink-payload-0123456789";
        core.fs()
            .write_file(&ws, &sess, "/dir/a.txt", payload, 12)
            .unwrap();
        core.fs()
            .as_ref()
            .setxattr(
                &ws,
                &sess,
                "/dir/a.txt",
                "user.role",
                b"canonical",
                XattrSetFlags::Create,
                13,
            )
            .unwrap();
        core.fs()
            .as_ref()
            .link(&ws, &sess, "/dir/a.txt", "/dir/b.txt")
            .unwrap();
        core.ver()
            .publish_commit(
                main_br,
                Some("hl-xattr".into()),
                fs_core::ChangeSummary::default(),
                14,
            )
            .unwrap();

        let pfs_path = tmp.path().join("hl.pfs");
        let rep = export_branch(&core, VolumeId(1), main_br, &pfs_path, &ExportOptions::default())
            .unwrap();
        assert_eq!(rep.manifest.total_unique_data_bytes, payload.len() as u64);

        let inspected = inspect_image(&pfs_path).unwrap();
        assert_ne!(
            inspected.header.compat_features & crate::format::FEATURE_COMPAT_HARDLINK_XATTR,
            0
        );
        assert_eq!(inspected.header.data_len, payload.len() as u64);

        // 1. Restore to fresh pool: verifies INV-007 nlink==2, shared inode_id, xattrs, verify_integrity()
        let dst_core = make_pack_core(&tmp.path().join("dst_pool"));
        restore_to_pool(
            &pfs_path,
            &dst_core,
            &RestoreOptions {
                overwrite: true,
                ..Default::default()
            },
        )
        .unwrap();
        dst_core.meta().verify_integrity().unwrap();

        let dst_ws = dst_core.open_workspace(
            WorkspaceId(2),
            VolumeId(1),
            main_br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let dst_sess = dst_core.new_session(SessionId(2), WorkspaceId(2), "verify");
        let sa = dst_core.fs().stat(&dst_ws, &dst_sess, "/dir/a.txt").unwrap();
        let sb = dst_core.fs().stat(&dst_ws, &dst_sess, "/dir/b.txt").unwrap();
        assert_eq!(sa.id, sb.id);
        assert_eq!(sa.nlink, 2);
        assert_eq!(
            dst_core
                .fs()
                .as_ref()
                .getxattr(&dst_ws, &dst_sess, "/dir", "user.dir_tag")
                .unwrap(),
            b"dir-meta"
        );
        assert_eq!(
            dst_core
                .fs()
                .as_ref()
                .getxattr(&dst_ws, &dst_sess, "/dir/b.txt", "user.role")
                .unwrap(),
            b"canonical"
        );

        // 2. Restore to host directory: verifies host hardlink identity
        let host_dir = tmp.path().join("host_out");
        restore_to_directory(&pfs_path, &host_dir, &RestoreOptions::default()).unwrap();
        fs::OpenOptions::new()
            .append(true)
            .open(host_dir.join("dir/a.txt"))
            .unwrap()
            .write_all(b"!")
            .unwrap();
        let read_b = fs::read(host_dir.join("dir/b.txt")).unwrap();
        assert!(read_b.ends_with(b"!"), "host hardlinks must share underlying file");

        // 3. PortableImageLower shares lower_ino and serves xattrs
        let lower = Arc::new(PortableImageLower::open(&pfs_path, ImageViewSelector::Default).unwrap());
        let dir_ino = lower.lookup(ROOT_INODE_ID, "dir").unwrap().unwrap();
        let a_ino = lower.lookup(dir_ino, "a.txt").unwrap().unwrap();
        let b_ino = lower.lookup(dir_ino, "b.txt").unwrap().unwrap();
        assert_eq!(a_ino, b_ino);
        assert_eq!(lower.getxattr(dir_ino, "user.dir_tag").unwrap(), b"dir-meta");
        assert_eq!(lower.getxattr(a_ino, "user.role").unwrap(), b"canonical");
        assert_eq!(lower.listxattr(a_ino).unwrap(), vec!["user.role".to_string()]);
    }

    #[test]
    fn pfs_legacy_entry_backward_compat_defaults() {
        let legacy_json = r#"{
            "path": "old.txt",
            "kind": "file",
            "mode": 420,
            "uid": 0,
            "gid": 0,
            "size": 0,
            "atime_ns": 1,
            "mtime_ns": 2,
            "ctime_ns": 3,
            "extents": [],
            "symlink_target": null
        }"#;
        let parsed: PfsEntry = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(parsed.nlink, 1);
        assert_eq!(parsed.canonical_inode_id, None);
        assert!(parsed.xattrs.is_empty());
    }
}
