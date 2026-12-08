use fs_core::{FsError, FsResult, NodeId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

use crate::transport::RaftWireEntryKind;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftHardState {
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    pub commit_index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftLogEntry {
    pub index: u64,
    pub term: u64,
    pub kind: RaftWireEntryKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftSnapshotMeta {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub membership: Vec<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftSnapshot {
    pub meta: RaftSnapshotMeta,
    pub data: Vec<u8>,
}

pub trait RaftStorage: Send + Sync {
    fn load_hard_state(&self) -> FsResult<RaftHardState>;
    fn save_hard_state(&self, hs: &RaftHardState) -> FsResult<()>;
    fn load_entries(&self) -> FsResult<Vec<RaftLogEntry>>;
    fn save_entries(&self, entries: &[RaftLogEntry]) -> FsResult<()>;
    fn load_snapshot(&self) -> FsResult<Option<RaftSnapshot>>;
    fn save_snapshot(&self, snap: &RaftSnapshot) -> FsResult<()>;
}

#[derive(Debug, Default)]
struct MemStorageInner {
    hard_state: RaftHardState,
    entries: Vec<RaftLogEntry>,
    snapshot: Option<RaftSnapshot>,
}

#[derive(Debug, Default)]
pub struct InMemoryRaftStorage {
    inner: Mutex<MemStorageInner>,
}

impl InMemoryRaftStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl RaftStorage for InMemoryRaftStorage {
    fn load_hard_state(&self) -> FsResult<RaftHardState> {
        Ok(self.inner.lock().hard_state.clone())
    }

    fn save_hard_state(&self, hs: &RaftHardState) -> FsResult<()> {
        self.inner.lock().hard_state = hs.clone();
        Ok(())
    }

    fn load_entries(&self) -> FsResult<Vec<RaftLogEntry>> {
        Ok(self.inner.lock().entries.clone())
    }

    fn save_entries(&self, entries: &[RaftLogEntry]) -> FsResult<()> {
        self.inner.lock().entries = entries.to_vec();
        Ok(())
    }

    fn load_snapshot(&self) -> FsResult<Option<RaftSnapshot>> {
        Ok(self.inner.lock().snapshot.clone())
    }

    fn save_snapshot(&self, snap: &RaftSnapshot) -> FsResult<()> {
        self.inner.lock().snapshot = Some(snap.clone());
        Ok(())
    }
}

/// Durable file-backed Raft storage (`hard_state.bin`, `log.bin`, `snapshot.bin`)
/// with CRC32C framing and atomic write-sync-rename persistence.
pub struct FileRaftStorage {
    dir: PathBuf,
    io_lock: Mutex<()>,
}

impl FileRaftStorage {
    pub fn open(dir: &Path) -> FsResult<Self> {
        fs::create_dir_all(dir).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            io_lock: Mutex::new(()),
        })
    }

    fn write_crc_file(&self, name: &str, payload: &[u8]) -> FsResult<()> {
        let target = self.dir.join(name);
        let tmp = self.dir.join(format!("{name}.tmp"));
        let crc = crc32fast::hash(payload);
        let mut buf = Vec::with_capacity(8 + payload.len());
        buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        buf.extend_from_slice(&crc.to_le_bytes());
        buf.extend_from_slice(payload);
        fs::write(&tmp, &buf).map_err(|e| FsError::Io(e.to_string()))?;
        let f = fs::OpenOptions::new()
            .read(true)
            .open(&tmp)
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        drop(f);
        fs::rename(&tmp, &target).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn read_crc_file(&self, name: &str) -> FsResult<Option<Vec<u8>>> {
        let target = self.dir.join(name);
        if !target.exists() {
            return Ok(None);
        }
        let raw = fs::read(&target).map_err(|e| FsError::Io(e.to_string()))?;
        if raw.len() < 8 {
            return Err(FsError::CorruptionDetected(format!(
                "truncated raft file {name}"
            )));
        }
        let len = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(raw[4..8].try_into().unwrap());
        if raw.len() < 8 + len {
            return Err(FsError::CorruptionDetected(format!(
                "truncated raft body in {name}"
            )));
        }
        let slice = &raw[8..8 + len];
        if crc32fast::hash(slice) != crc {
            return Err(FsError::CorruptionDetected(format!(
                "crc32c mismatch in {name}"
            )));
        }
        Ok(Some(slice.to_vec()))
    }
}

impl RaftStorage for FileRaftStorage {
    fn load_hard_state(&self) -> FsResult<RaftHardState> {
        let _g = self.io_lock.lock();
        match self.read_crc_file("hard_state.bin")? {
            Some(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| FsError::CorruptionDetected(e.to_string())),
            None => Ok(RaftHardState::default()),
        }
    }

    fn save_hard_state(&self, hs: &RaftHardState) -> FsResult<()> {
        let _g = self.io_lock.lock();
        let bytes = serde_json::to_vec(hs).map_err(|e| FsError::Io(e.to_string()))?;
        self.write_crc_file("hard_state.bin", &bytes)
    }

    fn load_entries(&self) -> FsResult<Vec<RaftLogEntry>> {
        let _g = self.io_lock.lock();
        match self.read_crc_file("log.bin")? {
            Some(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| FsError::CorruptionDetected(e.to_string())),
            None => Ok(Vec::new()),
        }
    }

    fn save_entries(&self, entries: &[RaftLogEntry]) -> FsResult<()> {
        let _g = self.io_lock.lock();
        let bytes = serde_json::to_vec(entries).map_err(|e| FsError::Io(e.to_string()))?;
        self.write_crc_file("log.bin", &bytes)
    }

    fn load_snapshot(&self) -> FsResult<Option<RaftSnapshot>> {
        let _g = self.io_lock.lock();
        match self.read_crc_file("snapshot.bin")? {
            Some(bytes) => Ok(Some(
                serde_json::from_slice(&bytes)
                    .map_err(|e| FsError::CorruptionDetected(e.to_string()))?,
            )),
            None => Ok(None),
        }
    }

    fn save_snapshot(&self, snap: &RaftSnapshot) -> FsResult<()> {
        let _g = self.io_lock.lock();
        let bytes = serde_json::to_vec(snap).map_err(|e| FsError::Io(e.to_string()))?;
        self.write_crc_file("snapshot.bin", &bytes)
    }
}
