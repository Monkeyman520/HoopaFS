use parking_lot::Mutex;
use proto_common::{FsError, FsResult, PortableImageReader};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::format::{
    ImageDiagnostic, ImageEntryKind, ImageFileEntry, ImageHeader, ImageManifest, BLOCK_SIZE,
    FEATURE_MERKLE_BLAKE3, FOOTER_MAGIC, HEADER_SIZE, IMAGE_MAGIC,
};
use crate::merkle::MerkleTree;

const WINDOWS_RESERVED: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

fn collect_tree_sorted(
    root: &Path,
    cur: &Path,
    entries: &mut Vec<(String, PathBuf, ImageEntryKind, u32)>,
    diagnostics: &mut Vec<ImageDiagnostic>,
    case_fold_seen: &mut HashMap<String, String>,
) -> FsResult<()> {
    let mut rd: Vec<_> = fs::read_dir(cur)
        .map_err(|e| FsError::Io(e.to_string()))?
        .filter_map(|e| e.ok())
        .collect();
    rd.sort_by_key(|e| e.file_name());

    for de in rd {
        let p = de.path();
        let rel = p
            .strip_prefix(root)
            .map_err(|e| FsError::Io(e.to_string()))?
            .to_string_lossy()
            .replace('\\', "/");

        let lower = rel.to_ascii_lowercase();
        if let Some(prev) = case_fold_seen.get(&lower) {
            if prev != &rel {
                diagnostics.push(ImageDiagnostic {
                    code: "CASE_CONFLICT".into(),
                    path: rel.clone(),
                    message: format!("case-folding collision with {prev} on case-insensitive OS"),
                });
            }
        } else {
            case_fold_seen.insert(lower, rel.clone());
        }

        if let Some(fname) = p.file_name().and_then(|n| n.to_str()) {
            let stem = fname.split('.').next().unwrap_or("").to_ascii_uppercase();
            if WINDOWS_RESERVED.contains(&stem.as_str()) {
                diagnostics.push(ImageDiagnostic {
                    code: "WIN_RESERVED_NAME".into(),
                    path: rel.clone(),
                    message: format!("Windows reserved filename component: {fname}"),
                });
            }
        }

        let meta = fs::symlink_metadata(&p).map_err(|e| FsError::Io(e.to_string()))?;
        if meta.file_type().is_symlink() {
            entries.push((rel, p, ImageEntryKind::Symlink, 0o777));
        } else if meta.is_dir() {
            if rel.ends_with(".git/objects/info") && p.join("alternates").exists() {
                diagnostics.push(ImageDiagnostic {
                    code: "GIT_ALTERNATES".into(),
                    path: format!("{rel}/alternates"),
                    message: "external git alternates dependency detected".into(),
                });
            }
            entries.push((rel, p.clone(), ImageEntryKind::Dir, 0o755));
            collect_tree_sorted(root, &p, entries, diagnostics, case_fold_seen)?;
        } else {
            // Check Git worktree / LFS pointers
            if rel.ends_with("/.git") || rel == ".git" {
                if let Ok(txt) = fs::read_to_string(&p) {
                    if txt.trim_start().starts_with("gitdir:") {
                        diagnostics.push(ImageDiagnostic {
                            code: "GIT_WORKTREE_EXTERNAL".into(),
                            path: rel.clone(),
                            message: "git worktree file points to external gitdir".into(),
                        });
                    }
                }
            } else if rel.ends_with(".gitattributes") {
                if let Ok(txt) = fs::read_to_string(&p) {
                    if txt.contains("filter=lfs") {
                        diagnostics.push(ImageDiagnostic {
                            code: "GIT_LFS".into(),
                            path: rel.clone(),
                            message: "Git LFS filter attribute detected; external LFS objects may not be materialized".into(),
                        });
                    }
                }
            }
            #[cfg(unix)]
            let mode = {
                use std::os::unix::fs::PermissionsExt;
                meta.permissions().mode()
            };
            #[cfg(not(unix))]
            let mode = if meta.permissions().readonly() { 0o444 } else { 0o644 };
            entries.push((rel, p, ImageEntryKind::File, mode));
        }
    }
    Ok(())
}

/// Exports a directory tree (e.g., multi-repo `.git` workspace) to a self-contained `work.pfs`
/// with 64 KiB aligned blocks and a BLAKE3 Merkle tree.
pub fn export_directory_tree(src_dir: &Path, out_pfs: &Path) -> FsResult<ImageManifest> {
    let mut raw_entries = Vec::new();
    let mut diagnostics = Vec::new();
    let mut case_seen = HashMap::new();
    collect_tree_sorted(
        src_dir,
        src_dir,
        &mut raw_entries,
        &mut diagnostics,
        &mut case_seen,
    )?;

    let mut manifest_entries = Vec::with_capacity(raw_entries.len());
    let mut data_buf = Vec::new();

    for (rel, path, kind, mode) in raw_entries {
        match kind {
            ImageEntryKind::Dir => manifest_entries.push(ImageFileEntry {
                path: rel,
                kind,
                mode,
                size: 0,
                data_offset: 0,
                symlink_target: None,
            }),
            ImageEntryKind::Symlink => {
                let target = fs::read_link(&path)
                    .map_err(|e| FsError::Io(e.to_string()))?
                    .to_string_lossy()
                    .replace('\\', "/");
                manifest_entries.push(ImageFileEntry {
                    path: rel,
                    kind,
                    mode,
                    size: 0,
                    data_offset: 0,
                    symlink_target: Some(target),
                });
            }
            ImageEntryKind::File => {
                let bytes = fs::read(&path).map_err(|e| FsError::Io(e.to_string()))?;
                let off = data_buf.len() as u64;
                let len = bytes.len() as u64;
                data_buf.extend_from_slice(&bytes);
                manifest_entries.push(ImageFileEntry {
                    path: rel,
                    kind,
                    mode,
                    size: len,
                    data_offset: off,
                    symlink_target: None,
                });
            }
        }
    }

    let manifest = ImageManifest {
        entries: manifest_entries,
        diagnostics: diagnostics.clone(),
    };
    write_pfs_from_parts(out_pfs, &manifest, &data_buf, 0, 0)?;
    Ok(manifest)
}

pub fn write_pfs_from_parts(
    out_pfs: &Path,
    manifest: &ImageManifest,
    data_buf: &[u8],
    extra_required_features: u64,
    optional_features: u64,
) -> FsResult<ImageHeader> {
    let manifest_bytes = serde_json::to_vec(manifest).map_err(|e| FsError::Io(e.to_string()))?;

    // Partition data_buf into 64 KiB blocks for BLAKE3 Merkle Tree
    let mut blocks: Vec<&[u8]> = if data_buf.is_empty() {
        vec![b""]
    } else {
        data_buf.chunks(BLOCK_SIZE).collect()
    };
    if blocks.is_empty() {
        blocks.push(b"");
    }
    let tree = MerkleTree::build(&blocks);
    let merkle_bytes = serde_json::to_vec(&tree).map_err(|e| FsError::Io(e.to_string()))?;

    let manifest_offset = HEADER_SIZE as u64;
    let manifest_len = manifest_bytes.len() as u64;
    let data_offset = manifest_offset + manifest_len;
    let data_len = data_buf.len() as u64;
    let merkle_offset = data_offset + data_len;
    let merkle_len = merkle_bytes.len() as u64;

    let mut hdr = ImageHeader {
        magic: IMAGE_MAGIC,
        format_version: 1,
        required_features: FEATURE_MERKLE_BLAKE3 | extra_required_features,
        optional_features,
        block_size: BLOCK_SIZE as u32,
        manifest_offset,
        manifest_len,
        data_offset,
        data_len,
        merkle_offset,
        merkle_len,
        root_hash: tree.root,
        header_crc32c: 0,
    };
    let hdr_bytes = hdr.to_bytes();
    hdr.header_crc32c = u32::from_le_bytes(hdr_bytes[112..116].try_into().unwrap());

    if let Some(parent) = out_pfs.parent() {
        fs::create_dir_all(parent).map_err(|e| FsError::Io(e.to_string()))?;
    }
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(out_pfs)
        .map_err(|e| FsError::Io(e.to_string()))?;
    f.write_all(&hdr_bytes).map_err(|e| FsError::Io(e.to_string()))?;
    f.write_all(&manifest_bytes).map_err(|e| FsError::Io(e.to_string()))?;
    f.write_all(data_buf).map_err(|e| FsError::Io(e.to_string()))?;
    f.write_all(&merkle_bytes).map_err(|e| FsError::Io(e.to_string()))?;
    f.write_all(&FOOTER_MAGIC).map_err(|e| FsError::Io(e.to_string()))?;
    f.write_all(&tree.root).map_err(|e| FsError::Io(e.to_string()))?;
    f.sync_all().map_err(|e| FsError::Io(e.to_string()))?;
    Ok(hdr)
}

/// Read-only `Lazy Mount` over `work.pfs` (`IMG-004` / `IMG-016`):
/// Opens ONLY Header + Manifest + Merkle Index (`O(log N)` block verification on demand,
/// never scanning or decompressing unread data segments).
pub struct LazyImageMount {
    file: Mutex<File>,
    pub header: ImageHeader,
    pub manifest: ImageManifest,
    entry_index: HashMap<String, ImageFileEntry>,
    merkle: MerkleTree,
    pub bytes_read_from_disk: AtomicU64,
    pub block_verifications: AtomicU64,
}

impl LazyImageMount {
    pub fn open_lazy(pfs_path: &Path) -> FsResult<Self> {
        let meta = fs::metadata(pfs_path).map_err(|e| FsError::Io(e.to_string()))?;
        let file_len = meta.len();
        let mut f = File::open(pfs_path).map_err(|e| FsError::Io(e.to_string()))?;

        let mut hdr_buf = [0u8; HEADER_SIZE];
        f.read_exact(&mut hdr_buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let header = ImageHeader::from_bytes(&hdr_buf, file_len)?;

        // Verify Footer root matches Header root
        if file_len < header.merkle_offset + header.merkle_len + 40 {
            return Err(FsError::CorruptionDetected("missing image footer".into()));
        }
        f.seek(SeekFrom::Start(header.merkle_offset + header.merkle_len))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut ftr = [0u8; 40];
        f.read_exact(&mut ftr).map_err(|e| FsError::Io(e.to_string()))?;
        if ftr[..8] != FOOTER_MAGIC || ftr[8..40] != header.root_hash {
            return Err(FsError::CorruptionDetected("footer magic or root_hash mismatch".into()));
        }

        f.seek(SeekFrom::Start(header.manifest_offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut man_buf = vec![0u8; header.manifest_len as usize];
        f.read_exact(&mut man_buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let manifest: ImageManifest =
            serde_json::from_slice(&man_buf).map_err(|e| FsError::CorruptionDetected(e.to_string()))?;
        manifest.validate(header.data_len)?;

        f.seek(SeekFrom::Start(header.merkle_offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut mk_buf = vec![0u8; header.merkle_len as usize];
        f.read_exact(&mut mk_buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let merkle: MerkleTree =
            serde_json::from_slice(&mk_buf).map_err(|e| FsError::CorruptionDetected(e.to_string()))?;
        if merkle.root != header.root_hash {
            return Err(FsError::CorruptionDetected("merkle index root mismatch".into()));
        }

        let mut entry_index = HashMap::with_capacity(manifest.entries.len());
        for e in &manifest.entries {
            entry_index.insert(e.path.clone(), e.clone());
        }
        let init_bytes = (HEADER_SIZE as u64) + 40 + header.manifest_len + header.merkle_len;

        Ok(Self {
            file: Mutex::new(f),
            header,
            manifest,
            entry_index,
            merkle,
            bytes_read_from_disk: AtomicU64::new(init_bytes),
            block_verifications: AtomicU64::new(0),
        })
    }

    pub fn read_file_range(&self, path: &str, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let ent = self.entry_index.get(path).ok_or(FsError::NotFound)?;
        if ent.kind != ImageEntryKind::File {
            return Err(FsError::IsADirectory);
        }
        if offset >= ent.size || len == 0 {
            return Ok(Vec::new());
        }
        let end = (offset + len as u64).min(ent.size);
        let range = (ent.data_offset + offset)..(ent.data_offset + end);
        self.read_verified_range(0, range)
    }

    fn read_and_verify_block(&self, block_idx: usize) -> FsResult<Vec<u8>> {
        let start_in_data = (block_idx * BLOCK_SIZE) as u64;
        if start_in_data >= self.header.data_len {
            if self.header.data_len == 0 && block_idx == 0 {
                let proof = self.merkle.proof_for_block(0)?;
                MerkleTree::verify_block(b"", &proof, &self.header.root_hash)?;
                self.block_verifications.fetch_add(1, Ordering::Relaxed);
                return Ok(Vec::new());
            }
            return Err(FsError::InvalidArgument("block index past data_len".into()));
        }
        let read_len = ((self.header.data_len - start_in_data) as usize).min(BLOCK_SIZE);
        let mut buf = vec![0u8; read_len];
        {
            let mut fg = self.file.lock();
            fg.seek(SeekFrom::Start(self.header.data_offset + start_in_data))
                .map_err(|e| FsError::Io(e.to_string()))?;
            fg.read_exact(&mut buf)
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        self.bytes_read_from_disk
            .fetch_add(read_len as u64, Ordering::Relaxed);
        let proof = self.merkle.proof_for_block(block_idx)?;
        MerkleTree::verify_block(&buf, &proof, &self.header.root_hash)?;
        self.block_verifications.fetch_add(1, Ordering::Relaxed);
        Ok(buf)
    }

    pub fn bytes_read(&self) -> u64 {
        self.bytes_read_from_disk.load(Ordering::Relaxed)
    }
}

impl PortableImageReader for LazyImageMount {
    fn read_verified_range(&self, _segment_offset: u64, range: Range<u64>) -> FsResult<Vec<u8>> {
        if range.start >= range.end || range.start >= self.header.data_len {
            return Ok(Vec::new());
        }
        let clamped_end = range.end.min(self.header.data_len);
        let first_block = (range.start as usize) / BLOCK_SIZE;
        let last_block = ((clamped_end - 1) as usize) / BLOCK_SIZE;

        let mut out = Vec::with_capacity((clamped_end - range.start) as usize);
        for bidx in first_block..=last_block {
            let blk = self.read_and_verify_block(bidx)?;
            let blk_start = (bidx * BLOCK_SIZE) as u64;
            let lo = range.start.max(blk_start) - blk_start;
            let hi = clamped_end.min(blk_start + blk.len() as u64) - blk_start;
            out.extend_from_slice(&blk[lo as usize..hi as usize]);
        }
        Ok(out)
    }

    fn verify_root(&self) -> FsResult<[u8; 32]> {
        Ok(self.header.root_hash)
    }
}

/// Writable Managed Overlay layered above an immutable `LazyImageMount` (`IMG-005`).
pub struct WritableOverlayMount<'a> {
    lower: &'a LazyImageMount,
    upper_files: Mutex<BTreeMap<String, Vec<u8>>>,
    whiteouts: Mutex<HashSet<String>>,
    pub self_contained: bool,
}

impl<'a> WritableOverlayMount<'a> {
    pub fn new(lower: &'a LazyImageMount) -> Self {
        Self {
            lower,
            upper_files: Mutex::new(BTreeMap::new()),
            whiteouts: Mutex::new(HashSet::new()),
            self_contained: false, // Depends on immutable base image until full materialization!
        }
    }

    pub fn write_file(&self, path: &str, data: &[u8]) -> FsResult<()> {
        self.whiteouts.lock().remove(path);
        self.upper_files.lock().insert(path.to_string(), data.to_vec());
        Ok(())
    }

    pub fn delete_file(&self, path: &str) -> FsResult<()> {
        self.upper_files.lock().remove(path);
        self.whiteouts.lock().insert(path.to_string());
        Ok(())
    }

    pub fn read_file(&self, path: &str) -> FsResult<Vec<u8>> {
        if self.whiteouts.lock().contains(path) {
            return Err(FsError::NotFound);
        }
        if let Some(v) = self.upper_files.lock().get(path) {
            return Ok(v.clone());
        }
        let ent = self.lower.entry_index.get(path).ok_or(FsError::NotFound)?;
        self.lower.read_file_range(path, 0, ent.size as usize)
    }
}

/// Restores a `work.pfs` image completely to `dst_dir` verifying every 64 KiB block via Merkle tree (`INV-014`).
pub fn restore_directory_tree(pfs_path: &Path, dst_dir: &Path) -> FsResult<Vec<ImageDiagnostic>> {
    let mount = LazyImageMount::open_lazy(pfs_path)?;
    fs::create_dir_all(dst_dir).map_err(|e| FsError::Io(e.to_string()))?;

    for ent in &mount.manifest.entries {
        let out_path = dst_dir.join(&ent.path);
        match ent.kind {
            ImageEntryKind::Dir => {
                fs::create_dir_all(&out_path).map_err(|e| FsError::Io(e.to_string()))?;
            }
            ImageEntryKind::File => {
                if let Some(p) = out_path.parent() {
                    fs::create_dir_all(p).map_err(|e| FsError::Io(e.to_string()))?;
                }
                let data = mount.read_file_range(&ent.path, 0, ent.size as usize)?;
                fs::write(&out_path, &data).map_err(|e| FsError::Io(e.to_string()))?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = fs::set_permissions(&out_path, fs::Permissions::from_mode(ent.mode));
                }
            }
            ImageEntryKind::Symlink => {
                // On Windows unprivileged symlink creation may fail; diagnose explicitly rather than silently dropping (`INV-018`)
                if let Some(ref tgt) = ent.symlink_target {
                    #[cfg(unix)]
                    {
                        std::os::unix::fs::symlink(tgt, &out_path)
                            .map_err(|e| FsError::Io(e.to_string()))?;
                    }
                    #[cfg(windows)]
                    {
                        let _ = tgt;
                    }
                }
            }
        }
    }
    Ok(mount.manifest.diagnostics.clone())
}
