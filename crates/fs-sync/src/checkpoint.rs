use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use fs_core::{
    BlobId, BranchEpoch, BranchId, CommitId, ExtentEntry, FsError, FsResult, InodeId, VolumeId,
};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

/// Execution phase persisted inside a [`SyncCheckpoint`] (`SYN-006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SyncPhase {
    Negotiating,
    Planning,
    Transferring,
    Verifying,
    Staging,
    Published,
    Aborted,
}

/// Durable resumable sync transfer checkpoint (`SYN-006`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncCheckpoint {
    pub sync_id: String,
    pub source_volume: VolumeId,
    pub source_commit: CommitId,
    pub target_volume: VolumeId,
    pub target_branch: BranchId,
    pub expected_target_head: CommitId,
    pub expected_target_epoch: BranchEpoch,
    pub transferred_blobs: BTreeSet<BlobId>,
    pub staged_blob_map: BTreeMap<BlobId, BlobId>,
    pub completed_delta_inodes: BTreeSet<InodeId>,
    #[serde(default)]
    pub delta_reconstructed_extents: BTreeMap<InodeId, Vec<ExtentEntry>>,
    #[serde(default)]
    pub staged_commits: BTreeMap<CommitId, CommitId>,
    pub phase: SyncPhase,
    #[serde(default)]
    pub bytes_transferred: u64,
    #[serde(default)]
    pub bytes_saved: u64,
    pub created_ns: u64,
    pub updated_ns: u64,
}

impl SyncCheckpoint {
    pub fn new(
        sync_id: impl Into<String>,
        source_volume: VolumeId,
        source_commit: CommitId,
        target_volume: VolumeId,
        target_branch: BranchId,
        expected_target_head: CommitId,
        expected_target_epoch: BranchEpoch,
        now_ns: u64,
    ) -> Self {
        Self {
            sync_id: sync_id.into(),
            source_volume,
            source_commit,
            target_volume,
            target_branch,
            expected_target_head,
            expected_target_epoch,
            transferred_blobs: BTreeSet::new(),
            staged_blob_map: BTreeMap::new(),
            completed_delta_inodes: BTreeSet::new(),
            delta_reconstructed_extents: BTreeMap::new(),
            staged_commits: BTreeMap::new(),
            phase: SyncPhase::Negotiating,
            bytes_transferred: 0,
            bytes_saved: 0,
            created_ns: now_ns,
            updated_ns: now_ns,
        }
    }
}

/// Persistence seam for sync transfer checkpoints (`SYN-006`).
pub trait SyncCheckpointStore: Send + Sync {
    fn load(&self, sync_id: &str) -> FsResult<Option<SyncCheckpoint>>;
    fn save(&self, checkpoint: &SyncCheckpoint) -> FsResult<()>;
    fn delete(&self, sync_id: &str) -> FsResult<bool>;
    fn list(&self) -> FsResult<Vec<SyncCheckpoint>>;
}

/// In-memory checkpoint store for embedded/testing workflows.
#[derive(Debug, Default)]
pub struct InMemorySyncCheckpointStore {
    checkpoints: RwLock<HashMap<String, SyncCheckpoint>>,
}

impl InMemorySyncCheckpointStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SyncCheckpointStore for InMemorySyncCheckpointStore {
    fn load(&self, sync_id: &str) -> FsResult<Option<SyncCheckpoint>> {
        validate_sync_id(sync_id)?;
        Ok(self.checkpoints.read().get(sync_id).cloned())
    }

    fn save(&self, checkpoint: &SyncCheckpoint) -> FsResult<()> {
        validate_sync_id(&checkpoint.sync_id)?;
        self.checkpoints
            .write()
            .insert(checkpoint.sync_id.clone(), checkpoint.clone());
        Ok(())
    }

    fn delete(&self, sync_id: &str) -> FsResult<bool> {
        validate_sync_id(sync_id)?;
        Ok(self.checkpoints.write().remove(sync_id).is_some())
    }

    fn list(&self) -> FsResult<Vec<SyncCheckpoint>> {
        let mut items: Vec<SyncCheckpoint> =
            self.checkpoints.read().values().cloned().collect();
        items.sort_by(|a, b| a.sync_id.cmp(&b.sync_id));
        Ok(items)
    }
}

/// Durable directory-backed checkpoint store using atomic temp-file + `sync_all` + rename (`SYN-006`).
#[derive(Debug)]
pub struct FileSyncCheckpointStore {
    dir: PathBuf,
    temp_seq: AtomicU64,
}

impl FileSyncCheckpointStore {
    pub fn open_dir(dir: impl AsRef<Path>) -> FsResult<Self> {
        let path = dir.as_ref().to_path_buf();
        fs::create_dir_all(&path).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self {
            dir: path,
            temp_seq: AtomicU64::new(1),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn path_for(&self, sync_id: &str) -> FsResult<PathBuf> {
        validate_sync_id(sync_id)?;
        let encoded = encode_sync_id(sync_id);
        Ok(self.dir.join(format!("{encoded}.json")))
    }
}

impl SyncCheckpointStore for FileSyncCheckpointStore {
    fn load(&self, sync_id: &str) -> FsResult<Option<SyncCheckpoint>> {
        let path = self.path_for(sync_id)?;
        match fs::read(&path) {
            Ok(bytes) => {
                let ckpt: SyncCheckpoint = serde_json::from_slice(&bytes).map_err(|e| {
                    FsError::CorruptionDetected(format!(
                        "corrupted checkpoint {}: {e}",
                        path.display()
                    ))
                })?;
                Ok(Some(ckpt))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(FsError::Io(e.to_string())),
        }
    }

    fn save(&self, checkpoint: &SyncCheckpoint) -> FsResult<()> {
        let target_path = self.path_for(&checkpoint.sync_id)?;
        let seq = self.temp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(
            "{}.tmp.{}.{}",
            encode_sync_id(&checkpoint.sync_id),
            std::process::id(),
            seq
        );
        let tmp_path = self.dir.join(tmp_name);
        let payload =
            serde_json::to_vec_pretty(checkpoint).map_err(|e| FsError::Io(e.to_string()))?;

        {
            let mut file = File::create(&tmp_path).map_err(|e| FsError::Io(e.to_string()))?;
            file.write_all(&payload)
                .map_err(|e| FsError::Io(e.to_string()))?;
            file.sync_all().map_err(|e| FsError::Io(e.to_string()))?;
        }

        if let Err(e) = fs::rename(&tmp_path, &target_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(FsError::Io(e.to_string()));
        }

        #[cfg(unix)]
        if let Ok(dir_file) = File::open(&self.dir) {
            let _ = dir_file.sync_all();
        }

        Ok(())
    }

    fn delete(&self, sync_id: &str) -> FsResult<bool> {
        let path = self.path_for(sync_id)?;
        match fs::remove_file(&path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(FsError::Io(e.to_string())),
        }
    }

    fn list(&self) -> FsResult<Vec<SyncCheckpoint>> {
        let mut items = Vec::new();
        let entries = fs::read_dir(&self.dir).map_err(|e| FsError::Io(e.to_string()))?;
        for entry in entries {
            let entry = entry.map_err(|e| FsError::Io(e.to_string()))?;
            let path = entry.path();
            let is_json = path
                .extension()
                .and_then(|s| s.to_str())
                .is_some_and(|ext| ext == "json");
            if !is_json {
                continue;
            }
            let bytes = fs::read(&path).map_err(|e| FsError::Io(e.to_string()))?;
            let ckpt: SyncCheckpoint = serde_json::from_slice(&bytes).map_err(|e| {
                FsError::CorruptionDetected(format!(
                    "corrupted checkpoint {}: {e}",
                    path.display()
                ))
            })?;
            items.push(ckpt);
        }
        items.sort_by(|a, b| a.sync_id.cmp(&b.sync_id));
        Ok(items)
    }
}

fn validate_sync_id(sync_id: &str) -> FsResult<()> {
    if sync_id.is_empty() || sync_id.len() > 256 {
        return Err(FsError::InvalidArgument(
            "sync_id must be 1..=256 bytes".into(),
        ));
    }
    if sync_id.contains('\0') {
        return Err(FsError::InvalidArgument(
            "sync_id must not contain NUL".into(),
        ));
    }
    Ok(())
}

fn encode_sync_id(sync_id: &str) -> String {
    let mut out = String::with_capacity(sync_id.len());
    for b in sync_id.as_bytes() {
        if b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_' {
            out.push(*b as char);
        } else {
            out.push_str(&format!("_{:02x}", b));
        }
    }
    out
}
