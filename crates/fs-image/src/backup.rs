use std::collections::HashSet;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};

use fs_core::{
    AuditAction, AuditOutcome, DurabilityMode, EncryptionPolicy, FilesystemProfile, FsError,
    FsResult, HoopaCore, LayoutConfig, MAGIC_BACKUP, PACK_SEGMENT_SIZE_DEFAULT, PoolId,
    PoolReservesConfig, SharedAuditSink, now_unix_ns,
};
use fs_storage::{
    MetadataBackendKind, PoolLock, PoolOpenOptions, StorageBackendKind, open_pool,
};
use serde::{Deserialize, Serialize};

use crate::crypto::emit_pfs_audit;
use crate::format::{validate_pfs_path, write_file_atomic};

pub const BACKUP_FORMAT_VERSION: u32 = 1;
pub const BACKUP_MANIFEST_FILE: &str = "backup-manifest.json";
pub const BACKUP_PAYLOAD_DIR: &str = "payload";
const COPY_BUF_SIZE: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupLayoutKind {
    RouteDPack,
    RouteDLocalDir,
    RouteCPack,
    RouteCLocalDir,
    DualRegionImage,
    RedbSingleFile,
}

impl BackupLayoutKind {
    pub fn is_single_file(self) -> bool {
        matches!(self, Self::DualRegionImage | Self::RedbSingleFile)
    }

    fn blob_subdir(self) -> Option<&'static str> {
        match self {
            Self::RouteDPack | Self::RouteCPack => Some("pack"),
            Self::RouteDLocalDir | Self::RouteCLocalDir => Some("blobs"),
            Self::DualRegionImage | Self::RedbSingleFile => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupArtifactEntry {
    pub relative_path: String,
    pub len: u64,
    pub blake3_hex: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    pub magic: [u8; 8],
    pub format_version: u32,
    pub pool_id: PoolId,
    pub layout: BackupLayoutKind,
    pub durable_revision: u64,
    pub created_ns: u64,
    pub artifacts: Vec<BackupArtifactEntry>,
    #[serde(default)]
    pub encrypted: bool,
    #[serde(default)]
    pub encryption: Option<EncryptionPolicy>,
}

#[derive(Clone, Default)]
pub struct BackupOptions {
    pub overwrite: bool,
    pub encryption: Option<EncryptionPolicy>,
    pub audit: Option<SharedAuditSink>,
}

impl fmt::Debug for BackupOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackupOptions")
            .field("overwrite", &self.overwrite)
            .field("encryption", &self.encryption)
            .field("has_audit", &self.audit.is_some())
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupVerificationReport {
    pub manifest: BackupManifest,
    pub verified_artifacts: usize,
    pub total_bytes: u64,
}

fn lock_path_for(pool_path: &Path, layout: BackupLayoutKind) -> PathBuf {
    match layout {
        BackupLayoutKind::RouteDPack | BackupLayoutKind::RouteDLocalDir => {
            pool_path.join("meta").join("meta.lock")
        }
        BackupLayoutKind::RouteCPack | BackupLayoutKind::RouteCLocalDir => {
            pool_path.join("meta").join("route_c.lock")
        }
        BackupLayoutKind::DualRegionImage => pool_path.with_extension("img.lock"),
        BackupLayoutKind::RedbSingleFile => pool_path.with_extension("redb.lock"),
    }
}

fn storage_kind_for(pool_path: &Path, layout: BackupLayoutKind) -> StorageBackendKind {
    match layout {
        BackupLayoutKind::RouteDPack => StorageBackendKind::Pack {
            path: pool_path.to_path_buf(),
            meta_kind: MetadataBackendKind::RouteD {
                checkpoint_every: 16,
            },
            segment_size_bytes: PACK_SEGMENT_SIZE_DEFAULT,
        },
        BackupLayoutKind::RouteDLocalDir => StorageBackendKind::LocalDir {
            path: pool_path.to_path_buf(),
            meta_kind: MetadataBackendKind::RouteD {
                checkpoint_every: 16,
            },
        },
        BackupLayoutKind::RouteCPack => StorageBackendKind::Pack {
            path: pool_path.to_path_buf(),
            meta_kind: MetadataBackendKind::RouteC {
                max_chain_depth: None,
            },
            segment_size_bytes: PACK_SEGMENT_SIZE_DEFAULT,
        },
        BackupLayoutKind::RouteCLocalDir => StorageBackendKind::LocalDir {
            path: pool_path.to_path_buf(),
            meta_kind: MetadataBackendKind::RouteC {
                max_chain_depth: None,
            },
        },
        BackupLayoutKind::DualRegionImage => StorageBackendKind::DualRegionImage {
            path: pool_path.to_path_buf(),
        },
        BackupLayoutKind::RedbSingleFile => StorageBackendKind::RedbSingleFile {
            path: pool_path.to_path_buf(),
            inline_threshold: None,
        },
    }
}

fn validate_pool_exists(pool_path: &Path, layout: BackupLayoutKind) -> FsResult<()> {
    if layout.is_single_file() {
        let meta = fs::symlink_metadata(pool_path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                FsError::NotFound
            } else {
                FsError::Io(e.to_string())
            }
        })?;
        if !meta.is_file() {
            return Err(FsError::InvalidArgument(format!(
                "expected single-file pool at {}, found non-file",
                pool_path.display()
            )));
        }
        return Ok(());
    }

    if !pool_path.exists() {
        return Err(FsError::NotFound);
    }
    let meta_dir = pool_path.join("meta");
    if !meta_dir.is_dir() {
        return Err(FsError::NotFound);
    }
    let blob_dir = pool_path.join(layout.blob_subdir().expect("dir layout has blob subdir"));
    if !blob_dir.is_dir() {
        return Err(FsError::NotFound);
    }

    match layout {
        BackupLayoutKind::RouteCPack | BackupLayoutKind::RouteCLocalDir => {
            if !meta_dir.join("meta.redb").is_file() {
                return Err(FsError::NotFound);
            }
        }
        BackupLayoutKind::RouteDPack | BackupLayoutKind::RouteDLocalDir => {
            let has_meta_file = meta_dir.join("wal.log").is_file()
                || meta_dir.join("ckpt_0.bin").is_file()
                || meta_dir.join("ckpt_1.bin").is_file();
            if !has_meta_file {
                return Err(FsError::NotFound);
            }
        }
        BackupLayoutKind::DualRegionImage | BackupLayoutKind::RedbSingleFile => {}
    }
    Ok(())
}

fn validate_backup_rel_path(path: &str, layout: BackupLayoutKind) -> FsResult<()> {
    validate_pfs_path(path)?;
    if path.contains(':') {
        return Err(FsError::CorruptionDetected(format!(
            "invalid drive/colon in backup path {path:?}"
        )));
    }
    for comp in Path::new(path).components() {
        if !matches!(comp, Component::Normal(_)) {
            return Err(FsError::CorruptionDetected(format!(
                "non-normal path component in backup path {path:?}"
            )));
        }
    }
    if layout.is_single_file() {
        if path.contains('/') {
            return Err(FsError::CorruptionDetected(format!(
                "single-file backup path must be a bare filename, got {path:?}"
            )));
        }
    } else {
        let blob_prefix = match layout.blob_subdir() {
            Some("pack") => "pack/",
            Some("blobs") => "blobs/",
            _ => unreachable!(),
        };
        if !path.starts_with("meta/") && !path.starts_with(blob_prefix) {
            return Err(FsError::CorruptionDetected(format!(
                "backup path {path:?} outside expected meta/ or {blob_prefix} subtree"
            )));
        }
    }
    Ok(())
}

fn validate_manifest(manifest: &BackupManifest) -> FsResult<()> {
    if manifest.magic != MAGIC_BACKUP {
        return Err(FsError::IncompatibleFormat(format!(
            "invalid backup magic: {:?}",
            manifest.magic
        )));
    }
    if manifest.format_version == 0 || manifest.format_version > BACKUP_FORMAT_VERSION {
        return Err(FsError::IncompatibleFormat(format!(
            "unsupported backup format_version {}",
            manifest.format_version
        )));
    }
    if manifest.artifacts.is_empty() {
        return Err(FsError::CorruptionDetected(
            "backup manifest contains no artifacts".into(),
        ));
    }
    if manifest.layout.is_single_file() && manifest.artifacts.len() != 1 {
        return Err(FsError::CorruptionDetected(format!(
            "single-file backup must contain exactly 1 artifact, found {}",
            manifest.artifacts.len()
        )));
    }

    let mut seen = HashSet::with_capacity(manifest.artifacts.len());
    for entry in &manifest.artifacts {
        validate_backup_rel_path(&entry.relative_path, manifest.layout)?;
        if !seen.insert(entry.relative_path.as_str()) {
            return Err(FsError::CorruptionDetected(format!(
                "duplicate backup artifact path {:?}",
                entry.relative_path
            )));
        }
        if entry.blake3_hex.len() != 64 || !entry.blake3_hex.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(FsError::CorruptionDetected(format!(
                "invalid blake3_hex for backup artifact {:?}",
                entry.relative_path
            )));
        }
    }
    Ok(())
}

fn is_empty_dir(path: &Path) -> FsResult<bool> {
    let mut rd = fs::read_dir(path).map_err(|e| FsError::Io(e.to_string()))?;
    Ok(rd.next().is_none())
}

fn unique_sibling_temp(target: &Path, tag: &str) -> FsResult<PathBuf> {
    let parent = match target.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    fs::create_dir_all(parent).map_err(|e| FsError::Io(e.to_string()))?;
    let name = target
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("target");
    let pid = std::process::id();
    let ns = now_unix_ns();
    for attempt in 0..64u32 {
        let candidate = parent.join(format!(".{name}.{tag}.{pid}.{ns}.{attempt}.tmp"));
        if !candidate.exists() {
            return Ok(candidate);
        }
    }
    Err(FsError::Io(format!(
        "failed to allocate unique temp path beside {}",
        target.display()
    )))
}

fn copy_file_hashed_synced(src: &Path, dst: &Path) -> FsResult<(u64, String)> {
    if let Some(parent) = dst.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| FsError::Io(e.to_string()))?;
        }
    }
    let mut reader = OpenOptions::new()
        .read(true)
        .open(src)
        .map_err(|e| FsError::Io(format!("open {} for backup/restore: {e}", src.display())))?;
    let mut writer = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(dst)
        .map_err(|e| FsError::Io(format!("create {} for backup/restore: {e}", dst.display())))?;

    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; COPY_BUF_SIZE];
    let mut total = 0u64;
    loop {
        let n = reader
            .read(&mut buf)
            .map_err(|e| FsError::Io(format!("read {}: {e}", src.display())))?;
        if n == 0 {
            break;
        }
        writer
            .write_all(&buf[..n])
            .map_err(|e| FsError::Io(format!("write {}: {e}", dst.display())))?;
        hasher.update(&buf[..n]);
        total = total
            .checked_add(n as u64)
            .ok_or_else(|| FsError::CorruptionDetected("file length overflow".into()))?;
    }
    writer
        .sync_all()
        .map_err(|e| FsError::Io(format!("sync {}: {e}", dst.display())))?;

    Ok((total, hasher.finalize().to_hex().to_string()))
}

fn hash_file_stream(path: &Path) -> FsResult<(u64, String)> {
    let meta = fs::symlink_metadata(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            FsError::CorruptionDetected(format!("missing payload file {}", path.display()))
        } else {
            FsError::Io(e.to_string())
        }
    })?;
    if !meta.is_file() {
        return Err(FsError::CorruptionDetected(format!(
            "payload entry {} is not a regular file",
            path.display()
        )));
    }
    let mut reader = OpenOptions::new()
        .read(true)
        .open(path)
        .map_err(|e| FsError::Io(e.to_string()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; COPY_BUF_SIZE];
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut buf).map_err(|e| FsError::Io(e.to_string()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total
            .checked_add(n as u64)
            .ok_or_else(|| FsError::CorruptionDetected("file length overflow".into()))?;
    }
    Ok((total, hasher.finalize().to_hex().to_string()))
}

fn collect_dir_files(
    base_dir: &Path,
    prefix: &str,
    out: &mut Vec<(String, PathBuf)>,
) -> FsResult<()> {
    fn walk(
        cur_dir: &Path,
        rel_prefix: &str,
        out: &mut Vec<(String, PathBuf)>,
    ) -> FsResult<()> {
        let mut entries: Vec<_> = fs::read_dir(cur_dir)
            .map_err(|e| FsError::Io(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| FsError::Io(e.to_string()))?;
        entries.sort_by_key(|e| e.file_name());

        for entry in entries {
            let name_os = entry.file_name();
            let name = name_os.to_str().ok_or_else(|| {
                FsError::InvalidArgument(format!(
                    "non-UTF8 filename under {}",
                    cur_dir.display()
                ))
            })?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path).map_err(|e| FsError::Io(e.to_string()))?;
            if meta.file_type().is_symlink() {
                return Err(FsError::InvalidArgument(format!(
                    "unexpected symlink in pool directory: {}",
                    path.display()
                )));
            }
            let rel = if rel_prefix.is_empty() {
                name.to_string()
            } else {
                format!("{rel_prefix}/{name}")
            };
            if meta.is_dir() {
                walk(&path, &rel, out)?;
            } else if meta.is_file() {
                if name.ends_with(".lock") {
                    continue;
                }
                out.push((rel, path));
            }
        }
        Ok(())
    }

    walk(base_dir, prefix, out)
}

fn collect_payload_files(payload_root: &Path) -> FsResult<Vec<String>> {
    fn walk(cur: &Path, rel_prefix: &str, out: &mut Vec<String>) -> FsResult<()> {
        for entry in fs::read_dir(cur).map_err(|e| FsError::Io(e.to_string()))? {
            let entry = entry.map_err(|e| FsError::Io(e.to_string()))?;
            let name_os = entry.file_name();
            let name = name_os.to_str().ok_or_else(|| {
                FsError::CorruptionDetected("non-UTF8 filename in backup payload".into())
            })?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path).map_err(|e| FsError::Io(e.to_string()))?;
            if meta.file_type().is_symlink() {
                return Err(FsError::CorruptionDetected(format!(
                    "unexpected symlink in backup payload: {}",
                    path.display()
                )));
            }
            let rel = if rel_prefix.is_empty() {
                name.to_string()
            } else {
                format!("{rel_prefix}/{name}")
            };
            if meta.is_dir() {
                walk(&path, &rel, out)?;
            } else if meta.is_file() {
                out.push(rel);
            } else {
                return Err(FsError::CorruptionDetected(format!(
                    "unexpected non-regular entry in backup payload: {rel}"
                )));
            }
        }
        Ok(())
    }

    let mut out = Vec::new();
    walk(payload_root, "", &mut out)?;
    out.sort();
    Ok(out)
}

fn collect_pool_artifacts(
    pool_path: &Path,
    layout: BackupLayoutKind,
) -> FsResult<Vec<(String, PathBuf)>> {
    let mut items = Vec::new();
    match layout {
        BackupLayoutKind::DualRegionImage | BackupLayoutKind::RedbSingleFile => {
            let name = pool_path
                .file_name()
                .and_then(|s| s.to_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("work.img")
                .to_string();
            items.push((name, pool_path.to_path_buf()));
        }
        BackupLayoutKind::RouteDPack
        | BackupLayoutKind::RouteDLocalDir
        | BackupLayoutKind::RouteCPack
        | BackupLayoutKind::RouteCLocalDir => {
            collect_dir_files(&pool_path.join("meta"), "meta", &mut items)?;
            let blob_sub = layout.blob_subdir().expect("dir layout has blob subdir");
            collect_dir_files(&pool_path.join(blob_sub), blob_sub, &mut items)?;
            items.sort_by(|a, b| a.0.cmp(&b.0));
        }
    }
    Ok(items)
}

fn swap_directory_atomic(staged_dir: &Path, target_dir: &Path, overwrite: bool) -> FsResult<()> {
    if !target_dir.exists() {
        fs::rename(staged_dir, target_dir).map_err(|e| FsError::Io(e.to_string()))?;
        return Ok(());
    }
    if !target_dir.is_dir() {
        if !overwrite {
            return Err(FsError::AlreadyExists);
        }
        let bak = unique_sibling_temp(target_dir, "bak")?;
        fs::rename(target_dir, &bak).map_err(|e| FsError::Io(e.to_string()))?;
        match fs::rename(staged_dir, target_dir) {
            Ok(()) => {
                let _ = fs::remove_file(&bak);
                return Ok(());
            }
            Err(e) => {
                let _ = fs::rename(&bak, target_dir);
                return Err(FsError::Io(e.to_string()));
            }
        }
    }

    if is_empty_dir(target_dir)? {
        fs::remove_dir(target_dir).map_err(|e| FsError::Io(e.to_string()))?;
        match fs::rename(staged_dir, target_dir) {
            Ok(()) => return Ok(()),
            Err(e) => {
                let _ = fs::create_dir(target_dir);
                return Err(FsError::Io(e.to_string()));
            }
        }
    }

    if !overwrite {
        return Err(FsError::AlreadyExists);
    }

    let bak_dir = unique_sibling_temp(target_dir, "bak")?;
    fs::rename(target_dir, &bak_dir).map_err(|e| FsError::Io(e.to_string()))?;
    match fs::rename(staged_dir, target_dir) {
        Ok(()) => {
            let _ = fs::remove_dir_all(&bak_dir);
            Ok(())
        }
        Err(e) => {
            let _ = fs::rename(&bak_dir, target_dir);
            Err(FsError::Io(e.to_string()))
        }
    }
}

/// Creates a crash-consistent native backup in `backup_dir`, refusing to overwrite an existing backup.
pub fn create_native_backup(
    pool_path: &Path,
    layout: BackupLayoutKind,
    backup_dir: &Path,
    active_core: Option<&HoopaCore>,
) -> FsResult<BackupManifest> {
    create_native_backup_overwrite(pool_path, layout, backup_dir, active_core, false)
}

/// Creates a crash-consistent native backup in `backup_dir` with explicit overwrite control.
pub fn create_native_backup_overwrite(
    pool_path: &Path,
    layout: BackupLayoutKind,
    backup_dir: &Path,
    active_core: Option<&HoopaCore>,
    overwrite: bool,
) -> FsResult<BackupManifest> {
    create_native_backup_with_options(
        pool_path,
        layout,
        backup_dir,
        active_core,
        &BackupOptions {
            overwrite,
            ..Default::default()
        },
    )
}

/// Creates a crash-consistent native backup in `backup_dir` preserving encryption status metadata
/// without decrypting or staging plaintext artifacts on disk.
pub fn create_native_backup_with_options(
    pool_path: &Path,
    layout: BackupLayoutKind,
    backup_dir: &Path,
    active_core: Option<&HoopaCore>,
    opts: &BackupOptions,
) -> FsResult<BackupManifest> {
    validate_pool_exists(pool_path, layout)?;

    if !opts.overwrite {
        if backup_dir.join(BACKUP_MANIFEST_FILE).exists() {
            return Err(FsError::AlreadyExists);
        }
        if backup_dir.exists() {
            if !backup_dir.is_dir() || !is_empty_dir(backup_dir)? {
                return Err(FsError::AlreadyExists);
            }
        }
    }

    let (pool_id, durable_revision, detected_encrypted, _held_lock) =
        if let Some(core) = active_core {
            core.blob().sync_staged()?;
            core.meta().sync_durable()?;
            (
                core.meta().pool_id(),
                core.meta().durable_revision(),
                core.meta().capabilities().supports_full_encryption,
                None::<PoolLock>,
            )
        } else {
            // Open briefly to flush & recover metadata/revision under PoolLock, then drop before
            // taking a pure PoolLock so redb OS locks on Windows are released prior to file copy.
            // If an encrypted single-file/live pool returns `KeyLocked`, back up its raw ciphertext
            // directly under `PoolLock` while preserving `encrypted = true`.
            match open_pool(
                storage_kind_for(pool_path, layout),
                PoolOpenOptions {
                    pool_id: PoolId(1),
                    profile: FilesystemProfile::DurableStorage,
                    durability: DurabilityMode::Durable,
                    reserves: PoolReservesConfig::default(),
                    layout: LayoutConfig::default(),
                    l1_cache_bytes: 1024 * 1024,
                },
            ) {
                Ok(opened) => {
                    opened.blob().sync_staged()?;
                    opened.meta().sync_durable()?;
                    let pid = opened.meta().pool_id();
                    let rev = opened.meta().durable_revision();
                    let enc = opened.meta().capabilities().supports_full_encryption;
                    drop(opened);
                    let lock = PoolLock::acquire(&lock_path_for(pool_path, layout))?;
                    (pid, rev, enc, Some(lock))
                }
                Err(FsError::KeyLocked(_)) => {
                    let lock = PoolLock::acquire(&lock_path_for(pool_path, layout))?;
                    (PoolId(1), 0, true, Some(lock))
                }
                Err(e) => return Err(e),
            }
        };

    let encryption = opts.encryption.clone().or_else(|| {
        if detected_encrypted {
            Some(EncryptionPolicy::full_default())
        } else {
            None
        }
    });
    let encrypted = detected_encrypted || encryption.as_ref().is_some_and(|p| p.is_encrypted());

    let sources = collect_pool_artifacts(pool_path, layout)?;
    if sources.is_empty() {
        return Err(FsError::CorruptionDetected(format!(
            "no backup artifacts found in {}",
            pool_path.display()
        )));
    }

    let staged_dir = unique_sibling_temp(backup_dir, "backup")?;
    let payload_dir = staged_dir.join(BACKUP_PAYLOAD_DIR);

    let res = (|| -> FsResult<BackupManifest> {
        fs::create_dir_all(&payload_dir).map_err(|e| FsError::Io(e.to_string()))?;

        let mut artifacts = Vec::with_capacity(sources.len());
        for (rel_path, src_path) in &sources {
            validate_backup_rel_path(rel_path, layout)?;
            let dst_path = payload_dir.join(rel_path);
            let (len, blake3_hex) = copy_file_hashed_synced(src_path, &dst_path)?;
            artifacts.push(BackupArtifactEntry {
                relative_path: rel_path.clone(),
                len,
                blake3_hex,
            });
        }

        let manifest = BackupManifest {
            magic: MAGIC_BACKUP,
            format_version: BACKUP_FORMAT_VERSION,
            pool_id,
            layout,
            durable_revision,
            created_ns: now_unix_ns(),
            artifacts,
            encrypted,
            encryption,
        };
        validate_manifest(&manifest)?;

        let manifest_bytes =
            serde_json::to_vec_pretty(&manifest).map_err(|e| FsError::Io(e.to_string()))?;
        write_file_atomic(&staged_dir.join(BACKUP_MANIFEST_FILE), |f| {
            f.write_all(&manifest_bytes)
                .map_err(|e| FsError::Io(e.to_string()))
        })?;

        swap_directory_atomic(&staged_dir, backup_dir, opts.overwrite)?;
        emit_pfs_audit(
            opts.audit.as_ref(),
            AuditAction::KeyUnlock,
            AuditOutcome::Success,
            "native-backup",
            format!(
                "created native backup (layout={:?}, encrypted={encrypted}, artifacts={})",
                layout,
                manifest.artifacts.len()
            ),
        );
        Ok(manifest)
    })();

    if res.is_err() {
        let _ = fs::remove_dir_all(&staged_dir);
    }
    res
}

/// Verifies backup manifest integrity, path safety, artifact lengths, BLAKE3 digests, and payload cleanliness.
pub fn verify_native_backup(backup_dir: &Path) -> FsResult<BackupVerificationReport> {
    if !backup_dir.exists() {
        return Err(FsError::NotFound);
    }
    if !backup_dir.is_dir() {
        return Err(FsError::CorruptionDetected(format!(
            "backup path {} is not a directory",
            backup_dir.display()
        )));
    }

    let manifest_path = backup_dir.join(BACKUP_MANIFEST_FILE);
    let manifest_bytes = fs::read(&manifest_path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            FsError::CorruptionDetected(format!(
                "missing {} in {}",
                BACKUP_MANIFEST_FILE,
                backup_dir.display()
            ))
        } else {
            FsError::Io(e.to_string())
        }
    })?;
    let manifest: BackupManifest = serde_json::from_slice(&manifest_bytes)
        .map_err(|e| FsError::CorruptionDetected(format!("invalid backup manifest: {e}")))?;
    validate_manifest(&manifest)?;

    let payload_dir = backup_dir.join(BACKUP_PAYLOAD_DIR);
    if !payload_dir.is_dir() {
        return Err(FsError::CorruptionDetected(format!(
            "missing {} directory in {}",
            BACKUP_PAYLOAD_DIR,
            backup_dir.display()
        )));
    }

    let mut total_bytes = 0u64;
    let mut expected_paths = HashSet::with_capacity(manifest.artifacts.len());
    for entry in &manifest.artifacts {
        expected_paths.insert(entry.relative_path.clone());
        let artifact_path = payload_dir.join(&entry.relative_path);
        let (actual_len, actual_hex) = hash_file_stream(&artifact_path)?;
        if actual_len != entry.len {
            return Err(FsError::CorruptionDetected(format!(
                "backup artifact {:?} length mismatch: expected {}, got {actual_len}",
                entry.relative_path, entry.len
            )));
        }
        if actual_hex != entry.blake3_hex {
            return Err(FsError::CorruptionDetected(format!(
                "backup artifact {:?} blake3 mismatch: expected {}, got {actual_hex}",
                entry.relative_path, entry.blake3_hex
            )));
        }
        total_bytes = total_bytes
            .checked_add(actual_len)
            .ok_or_else(|| FsError::CorruptionDetected("backup total_bytes overflow".into()))?;
    }

    let actual_files = collect_payload_files(&payload_dir)?;
    for rel in actual_files {
        if !expected_paths.contains(&rel) {
            return Err(FsError::CorruptionDetected(format!(
                "unexpected extra file {rel:?} in backup payload"
            )));
        }
    }

    let verified_artifacts = manifest.artifacts.len();
    Ok(BackupVerificationReport {
        manifest,
        verified_artifacts,
        total_bytes,
    })
}

/// Verifies a native backup and atomically restores it to `target_pool_path` (`INV-014`).
pub fn restore_native_backup(
    backup_dir: &Path,
    target_pool_path: &Path,
    overwrite: bool,
) -> FsResult<BackupManifest> {
    let report = verify_native_backup(backup_dir)?;
    let manifest = report.manifest;
    let payload_dir = backup_dir.join(BACKUP_PAYLOAD_DIR);
    let lock_path = lock_path_for(target_pool_path, manifest.layout);

    if manifest.layout.is_single_file() {
        if target_pool_path.exists() && !overwrite {
            return Err(FsError::AlreadyExists);
        }
        if target_pool_path.is_dir() {
            return Err(FsError::InvalidArgument(format!(
                "cannot restore single-file pool onto directory {}",
                target_pool_path.display()
            )));
        }

        let _lock = PoolLock::acquire(&lock_path)?;
        let staged_file = unique_sibling_temp(target_pool_path, "restore_file")?;
        let entry = &manifest.artifacts[0];
        let src_file = payload_dir.join(&entry.relative_path);

        let res = (|| -> FsResult<()> {
            let (len, hex) = copy_file_hashed_synced(&src_file, &staged_file)?;
            if len != entry.len || hex != entry.blake3_hex {
                return Err(FsError::CorruptionDetected(format!(
                    "restored artifact {:?} failed post-copy verification",
                    entry.relative_path
                )));
            }
            crate::format::replace_file_atomic(&staged_file, target_pool_path)?;
            Ok(())
        })();
        if res.is_err() {
            let _ = fs::remove_file(&staged_file);
        }
        res?;
        return Ok(manifest);
    }

    // Directory-backed layouts (RouteDPack, RouteDLocalDir, RouteCPack, RouteCLocalDir)
    let target_has_content = if target_pool_path.exists() {
        if !target_pool_path.is_dir() {
            if !overwrite {
                return Err(FsError::AlreadyExists);
            }
            true
        } else {
            !is_empty_dir(target_pool_path)?
        }
    } else {
        false
    };

    if target_has_content && !overwrite {
        return Err(FsError::AlreadyExists);
    }

    // Stage into a sibling temporary directory and verify every restored copy before touching target.
    let staged_dir = unique_sibling_temp(target_pool_path, "restore_dir")?;
    let res = (|| -> FsResult<()> {
        fs::create_dir_all(staged_dir.join("meta")).map_err(|e| FsError::Io(e.to_string()))?;
        let blob_sub = manifest
            .layout
            .blob_subdir()
            .expect("dir layout has blob subdir");
        fs::create_dir_all(staged_dir.join(blob_sub)).map_err(|e| FsError::Io(e.to_string()))?;

        for entry in &manifest.artifacts {
            let src = payload_dir.join(&entry.relative_path);
            let dst = staged_dir.join(&entry.relative_path);
            let (len, hex) = copy_file_hashed_synced(&src, &dst)?;
            if len != entry.len || hex != entry.blake3_hex {
                return Err(FsError::CorruptionDetected(format!(
                    "restored artifact {:?} failed post-copy verification",
                    entry.relative_path
                )));
            }
        }

        // If the target pool already exists, acquire PoolLock to reject live writers, then drop
        // the handle right before swapping the directory so Windows does not hold meta.lock open
        // inside the directory being renamed.
        if target_has_content && target_pool_path.is_dir() {
            let lock = PoolLock::acquire(&lock_path)?;
            drop(lock);
        }

        swap_directory_atomic(&staged_dir, target_pool_path, overwrite)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_dir_all(&staged_dir);
    }
    res?;
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fs_core::{
        CapabilitySet, OpenFlags, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId,
        VolumeId, WorkspaceId,
    };
    use tempfile::tempdir;

    fn open_for_test(pool_path: &Path, layout: BackupLayoutKind, pool_id: PoolId) -> HoopaCore {
        open_pool(
            storage_kind_for(pool_path, layout),
            PoolOpenOptions {
                pool_id,
                profile: FilesystemProfile::DurableStorage,
                durability: DurabilityMode::Durable,
                reserves: PoolReservesConfig::default(),
                layout: LayoutConfig::default(),
                l1_cache_bytes: 4 * 1024 * 1024,
            },
        )
        .expect("open_pool succeeds")
    }

    fn seed_pool_with_files_and_snapshot(
        pool_path: &Path,
        layout: BackupLayoutKind,
        pool_id: PoolId,
    ) -> (Vec<u8>, Vec<u8>) {
        let core = open_for_test(pool_path, layout, pool_id);
        let (br, _root_commit) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(1), ws.id, "backup_seed");

        core.fs().mkdir(&ws, &sess, "/docs", 0o755, 10).unwrap();
        let small_data = b"hello hoopafs backup".to_vec();
        // Large enough (>1024 inline threshold) to exercise external blob storage too
        let large_data: Vec<u8> = (0..8192u32).map(|i| (i % 251) as u8).collect();
        core.fs()
            .write_file(&ws, &sess, "/docs/note.txt", &small_data, 11)
            .unwrap();
        core.fs()
            .write_file(&ws, &sess, "/docs/large.bin", &large_data, 12)
            .unwrap();
        core.ver()
            .create_snapshot(VolumeId(1), br, "snap-v1".into(), true, 13)
            .unwrap();

        core.blob().sync_staged().unwrap();
        core.meta().sync_durable().unwrap();
        (small_data, large_data)
    }

    fn verify_restored_pool(
        restored_path: &Path,
        layout: BackupLayoutKind,
        expected_pool_id: PoolId,
        expected_small: &[u8],
        expected_large: &[u8],
    ) {
        let core = open_for_test(restored_path, layout, expected_pool_id);
        let issues = core.meta().verify_integrity().unwrap();
        assert!(issues.is_empty(), "integrity issues: {issues:?}");
        assert!(core.scrub().run_scrub(None).unwrap().is_clean());

        let branches = core.meta().list_branches(VolumeId(1)).unwrap();
        assert_eq!(branches.len(), 1);
        let br = branches[0].id;

        let snaps = core.meta().list_snapshots(VolumeId(1)).unwrap();
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0].name, "snap-v1");

        let ws = core.open_workspace(
            WorkspaceId(2),
            VolumeId(1),
            br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_only(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(2), ws.id, "backup_verify");

        for (path, expected) in [
            ("/docs/note.txt", expected_small),
            ("/docs/large.bin", expected_large),
        ] {
            let h = core
                .fs()
                .open(&ws, &sess, path, OpenFlags::read_only(), 0o644, 20)
                .unwrap();
            let got = core.fast_path().read_at(h.id, 0, expected.len() + 64).unwrap();
            assert_eq!(got.as_ref(), expected);
            core.fs().close(h.id, 21).unwrap();
        }
    }

    #[test]
    fn backup_verify_restore_roundtrip_all_persistent_layouts() {
        let dir = tempdir().unwrap();

        let cases = [
            (
                "route_d_pack",
                BackupLayoutKind::RouteDPack,
                dir.path().join("src_rd_pack"),
                dir.path().join("bak_rd_pack"),
                dir.path().join("dst_rd_pack"),
            ),
            (
                "route_d_local_dir",
                BackupLayoutKind::RouteDLocalDir,
                dir.path().join("src_rd_dir"),
                dir.path().join("bak_rd_dir"),
                dir.path().join("dst_rd_dir"),
            ),
            (
                "route_c_pack",
                BackupLayoutKind::RouteCPack,
                dir.path().join("src_rc_pack"),
                dir.path().join("bak_rc_pack"),
                dir.path().join("dst_rc_pack"),
            ),
            (
                "route_c_local_dir",
                BackupLayoutKind::RouteCLocalDir,
                dir.path().join("src_rc_dir"),
                dir.path().join("bak_rc_dir"),
                dir.path().join("dst_rc_dir"),
            ),
            (
                "dual_region",
                BackupLayoutKind::DualRegionImage,
                dir.path().join("src_work.img"),
                dir.path().join("bak_dual"),
                dir.path().join("dst_work.img"),
            ),
            (
                "redb_single",
                BackupLayoutKind::RedbSingleFile,
                dir.path().join("src_redb.img"),
                dir.path().join("bak_redb"),
                dir.path().join("dst_redb.img"),
            ),
        ];

        for (label, layout, src, bak, dst) in cases {
            let (small, large) = seed_pool_with_files_and_snapshot(&src, layout, PoolId(1));

            let manifest = create_native_backup(&src, layout, &bak, None)
                .unwrap_or_else(|e| panic!("{label} create_native_backup failed: {e}"));
            assert_eq!(manifest.magic, MAGIC_BACKUP);
            assert_eq!(manifest.format_version, BACKUP_FORMAT_VERSION);
            assert_eq!(manifest.layout, layout);
            assert!(manifest.durable_revision > 0);

            let report = verify_native_backup(&bak)
                .unwrap_or_else(|e| panic!("{label} verify_native_backup failed: {e}"));
            assert_eq!(report.verified_artifacts, manifest.artifacts.len());
            assert!(report.total_bytes > 0);

            let restored_manifest = restore_native_backup(&bak, &dst, false)
                .unwrap_or_else(|e| panic!("{label} restore_native_backup failed: {e}"));
            assert_eq!(restored_manifest.pool_id, manifest.pool_id);

            verify_restored_pool(&dst, layout, PoolId(1), &small, &large);
        }
    }

    #[test]
    fn active_core_txg_barrier_and_windows_locking_probe() {
        let dir = tempdir().unwrap();

        // Non-redb backends (RouteDPack and DualRegionImage) must always succeed with active_core: Some(&core)
        for (layout, src, bak, dst) in [
            (
                BackupLayoutKind::RouteDPack,
                dir.path().join("live_rd"),
                dir.path().join("live_rd_bak"),
                dir.path().join("live_rd_dst"),
            ),
            (
                BackupLayoutKind::DualRegionImage,
                dir.path().join("live_dual.img"),
                dir.path().join("live_dual_bak"),
                dir.path().join("live_dual_dst.img"),
            ),
        ] {
            let core = open_for_test(&src, layout, PoolId(7));
            let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
            let ws = core.open_workspace(
                WorkspaceId(1),
                VolumeId(1),
                br,
                ROOT_INODE_ID,
                PortabilityProfile::Native,
                CapabilitySet::read_write(),
                QuotaConfig::default(),
                false,
            );
            let sess = core.new_session(SessionId(1), ws.id, "live_backup");
            core.fs().mkdir(&ws, &sess, "/docs", 0o755, 10).unwrap();
            core.fs()
                .write_file(&ws, &sess, "/docs/note.txt", b"live-small", 11)
                .unwrap();
            let large: Vec<u8> = vec![0xAB; 4096];
            core.fs()
                .write_file(&ws, &sess, "/docs/large.bin", &large, 12)
                .unwrap();
            core.ver()
                .create_snapshot(VolumeId(1), br, "snap-v1".into(), true, 13)
                .unwrap();

            let manifest = create_native_backup(&src, layout, &bak, Some(&core)).unwrap();
            assert_eq!(manifest.pool_id, PoolId(7));
            drop(core);

            restore_native_backup(&bak, &dst, false).unwrap();
            verify_restored_pool(&dst, layout, PoolId(7), b"live-small", &large);
        }

        // Probe RouteC and RedbSingleFile with active_core: Some(&core) to test Windows redb file lock behavior
        for (label, layout, src, bak) in [
            (
                "route_c_live",
                BackupLayoutKind::RouteCLocalDir,
                dir.path().join("live_rc"),
                dir.path().join("live_rc_bak"),
            ),
            (
                "redb_single_live",
                BackupLayoutKind::RedbSingleFile,
                dir.path().join("live_redb.img"),
                dir.path().join("live_redb_bak"),
            ),
        ] {
            let core = open_for_test(&src, layout, PoolId(9));
            let (_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
            let res = create_native_backup(&src, layout, &bak, Some(&core));
            match res {
                Ok(m) => {
                    assert_eq!(m.pool_id, PoolId(9));
                    verify_native_backup(&bak).unwrap();
                }
                Err(FsError::Io(msg)) => {
                    // On Windows, redb::Database may hold an exclusive OS lock on the database file.
                    eprintln!("[probe] {label} active_core=Some hit OS lock as expected on Windows: {msg}");
                }
                Err(other) => panic!("{label} unexpected error: {other:?}"),
            }
        }
    }

    #[test]
    fn corruption_and_missing_artifact_leave_target_pool_untouched() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("src_pool");
        let bak = dir.path().join("bak_pool");
        let target = dir.path().join("live_target");

        let (small, large) =
            seed_pool_with_files_and_snapshot(&src, BackupLayoutKind::RouteDPack, PoolId(1));
        let manifest =
            create_native_backup(&src, BackupLayoutKind::RouteDPack, &bak, None).unwrap();

        // Seed an independent live target pool whose data must survive failed restores (INV-014).
        let target_core = open_for_test(&target, BackupLayoutKind::RouteDPack, PoolId(2));
        let (t_br, _) = target_core.init_volume(VolumeId(9), 0o755).unwrap();
        let t_ws = target_core.open_workspace(
            WorkspaceId(9),
            VolumeId(9),
            t_br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let t_sess = target_core.new_session(SessionId(9), t_ws.id, "target");
        target_core
            .fs()
            .write_file(&t_ws, &t_sess, "/sentinel.txt", b"untouched-live-target", 1)
            .unwrap();
        target_core.blob().sync_staged().unwrap();
        target_core.meta().sync_durable().unwrap();
        drop(target_core);

        // 1) 1-byte bit flip in a payload artifact
        let corrupted_bak = dir.path().join("bak_bitflip");
        copy_tree_for_test(&bak, &corrupted_bak);
        let first_artifact = corrupted_bak
            .join(BACKUP_PAYLOAD_DIR)
            .join(&manifest.artifacts[0].relative_path);
        let mut bytes = fs::read(&first_artifact).unwrap();
        bytes[0] ^= 0x01;
        fs::write(&first_artifact, &bytes).unwrap();

        let err = verify_native_backup(&corrupted_bak).unwrap_err();
        assert!(matches!(err, FsError::CorruptionDetected(_)), "got {err:?}");
        let err = restore_native_backup(&corrupted_bak, &target, true).unwrap_err();
        assert!(matches!(err, FsError::CorruptionDetected(_)), "got {err:?}");

        // 2) Missing artifact
        let missing_bak = dir.path().join("bak_missing");
        copy_tree_for_test(&bak, &missing_bak);
        fs::remove_file(
            missing_bak
                .join(BACKUP_PAYLOAD_DIR)
                .join(&manifest.artifacts[0].relative_path),
        )
        .unwrap();
        let err = restore_native_backup(&missing_bak, &target, true).unwrap_err();
        assert!(matches!(err, FsError::CorruptionDetected(_)), "got {err:?}");

        // 3) Unexpected extra file in payload/
        let extra_bak = dir.path().join("bak_extra");
        copy_tree_for_test(&bak, &extra_bak);
        fs::write(extra_bak.join(BACKUP_PAYLOAD_DIR).join("rogue.bin"), b"evil").unwrap();
        let err = verify_native_backup(&extra_bak).unwrap_err();
        assert!(matches!(err, FsError::CorruptionDetected(_)), "got {err:?}");

        // Verify live target pool is completely intact after all failed restore attempts
        let check = open_for_test(&target, BackupLayoutKind::RouteDPack, PoolId(2));
        let ws = check.open_workspace(
            WorkspaceId(9),
            VolumeId(9),
            t_br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_only(),
            QuotaConfig::default(),
            false,
        );
        let sess = check.new_session(SessionId(10), ws.id, "check");
        let h = check
            .fs()
            .open(&ws, &sess, "/sentinel.txt", OpenFlags::read_only(), 0o644, 2)
            .unwrap();
        let got = check.fast_path().read_at(h.id, 0, 64).unwrap();
        assert_eq!(got.as_ref(), b"untouched-live-target");
        check.fs().close(h.id, 3).unwrap();
        drop(check);

        // 4) Valid overwrite restore succeeds when target is quiesced
        restore_native_backup(&bak, &target, true).unwrap();
        verify_restored_pool(&target, BackupLayoutKind::RouteDPack, PoolId(1), &small, &large);
    }

    #[test]
    fn refuses_quiesced_backup_or_overwrite_restore_while_pool_locked() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("locked_src");
        let bak = dir.path().join("locked_bak");

        let core = open_for_test(&src, BackupLayoutKind::RouteDPack, PoolId(3));
        core.init_volume(VolumeId(1), 0o755).unwrap();
        core.meta().sync_durable().unwrap();

        // Quiesced backup (active_core: None) must fail with PoolLocked while core holds PoolLock
        let err = create_native_backup(&src, BackupLayoutKind::RouteDPack, &bak, None).unwrap_err();
        assert!(matches!(err, FsError::PoolLocked(_)), "got {err:?}");

        // Live backup with active_core: Some(&core) succeeds
        create_native_backup(&src, BackupLayoutKind::RouteDPack, &bak, Some(&core)).unwrap();

        // Overwrite restore onto the still-open pool must fail with PoolLocked
        let err = restore_native_backup(&bak, &src, true).unwrap_err();
        assert!(matches!(err, FsError::PoolLocked(_)), "got {err:?}");

        // Overwrite=false on existing backup_dir must fail with AlreadyExists; overwrite=true succeeds.
        let err = create_native_backup(&src, BackupLayoutKind::RouteDPack, &bak, Some(&core))
            .unwrap_err();
        assert!(matches!(err, FsError::AlreadyExists), "got {err:?}");
        create_native_backup_overwrite(&src, BackupLayoutKind::RouteDPack, &bak, Some(&core), true)
            .unwrap();
    }

    #[test]
    fn rejects_manifest_tampering_and_overwrite_false_restore() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("src_dual.img");
        let bak = dir.path().join("bak_dual");
        let dst = dir.path().join("dst_dual.img");

        seed_pool_with_files_and_snapshot(&src, BackupLayoutKind::DualRegionImage, PoolId(1));
        let manifest =
            create_native_backup(&src, BackupLayoutKind::DualRegionImage, &bak, None).unwrap();

        // First restore succeeds; second with overwrite=false fails AlreadyExists
        restore_native_backup(&bak, &dst, false).unwrap();
        let err = restore_native_backup(&bak, &dst, false).unwrap_err();
        assert!(matches!(err, FsError::AlreadyExists), "got {err:?}");

        // Bad magic
        let bad_magic_dir = dir.path().join("bak_bad_magic");
        copy_tree_for_test(&bak, &bad_magic_dir);
        let mut m = manifest.clone();
        m.magic = *b"BADMAGIC";
        fs::write(
            bad_magic_dir.join(BACKUP_MANIFEST_FILE),
            serde_json::to_vec(&m).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            verify_native_backup(&bad_magic_dir),
            Err(FsError::IncompatibleFormat(_))
        ));

        // Bad format_version
        let bad_ver_dir = dir.path().join("bak_bad_ver");
        copy_tree_for_test(&bak, &bad_ver_dir);
        let mut m = manifest.clone();
        m.format_version = 99;
        fs::write(
            bad_ver_dir.join(BACKUP_MANIFEST_FILE),
            serde_json::to_vec(&m).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            verify_native_backup(&bad_ver_dir),
            Err(FsError::IncompatibleFormat(_))
        ));

        // Path traversal in manifest
        let bad_path_dir = dir.path().join("bak_bad_path");
        copy_tree_for_test(&bak, &bad_path_dir);
        let mut m = manifest.clone();
        m.artifacts[0].relative_path = "../escape.img".into();
        fs::write(
            bad_path_dir.join(BACKUP_MANIFEST_FILE),
            serde_json::to_vec(&m).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            verify_native_backup(&bad_path_dir),
            Err(FsError::CorruptionDetected(_))
        ));

        // Duplicate artifact path in manifest
        let dup_dir = dir.path().join("bak_dup");
        copy_tree_for_test(&bak, &dup_dir);
        let mut m = manifest;
        m.layout = BackupLayoutKind::RouteDPack;
        m.artifacts = vec![
            BackupArtifactEntry {
                relative_path: "meta/wal.log".into(),
                len: 1,
                blake3_hex: "0".repeat(64),
            },
            BackupArtifactEntry {
                relative_path: "meta/wal.log".into(),
                len: 1,
                blake3_hex: "0".repeat(64),
            },
        ];
        fs::write(
            dup_dir.join(BACKUP_MANIFEST_FILE),
            serde_json::to_vec(&m).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            verify_native_backup(&dup_dir),
            Err(FsError::CorruptionDetected(_))
        ));
    }

    fn copy_tree_for_test(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).unwrap();
        for entry in fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let ty = entry.file_type().unwrap();
            let to = dst.join(entry.file_name());
            if ty.is_dir() {
                copy_tree_for_test(&entry.path(), &to);
            } else {
                fs::copy(entry.path(), to).unwrap();
            }
        }
    }
}
