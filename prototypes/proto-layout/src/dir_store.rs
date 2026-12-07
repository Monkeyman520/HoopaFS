use parking_lot::Mutex;
use proto_common::{
    BlobId, BlobStore, DurabilityMode, FsError, FsResult, LocationGen, PhysicalLocation,
};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// `ST-004` Local Directory Blob Store (1 host file per blob, 256-bucket sharded directory).
/// Demoted to debug/comparison baseline in v0.3 to benchmark host inode and fsync explosion vs Pack.
pub struct LocalDirBlobStore {
    root: PathBuf,
    sizes: Mutex<HashMap<BlobId, u64>>,
    pub open_syscalls: AtomicU64,
    pub fsync_calls: AtomicU64,
    pub host_inodes_created: AtomicU64,
    pub bytes_written_total: AtomicU64,
}

impl LocalDirBlobStore {
    pub fn open(root: &Path) -> FsResult<Self> {
        fs::create_dir_all(root).map_err(|e| FsError::Io(e.to_string()))?;
        for b in 0..=255u8 {
            fs::create_dir_all(root.join(format!("{b:02x}"))).map_err(|e| FsError::Io(e.to_string()))?;
        }
        Ok(Self {
            root: root.to_path_buf(),
            sizes: Mutex::new(HashMap::new()),
            open_syscalls: AtomicU64::new(0),
            fsync_calls: AtomicU64::new(0),
            host_inodes_created: AtomicU64::new(257),
            bytes_written_total: AtomicU64::new(0),
        })
    }

    fn blob_path(&self, blob_id: BlobId) -> PathBuf {
        let shard = (blob_id.0 & 0xff) as u8;
        self.root
            .join(format!("{shard:02x}"))
            .join(format!("b_{:016x}.blob", blob_id.0))
    }

    pub fn live_bytes(&self) -> u64 {
        self.sizes.lock().values().sum()
    }
}

impl BlobStore for LocalDirBlobStore {
    fn put_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        durability: DurabilityMode,
    ) -> FsResult<PhysicalLocation> {
        let path = self.blob_path(blob_id);
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        self.open_syscalls.fetch_add(1, Ordering::Relaxed);
        self.host_inodes_created.fetch_add(1, Ordering::Relaxed);
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))?;
        if durability == DurabilityMode::Durable {
            f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
            self.fsync_calls.fetch_add(1, Ordering::Relaxed);
        }
        self.bytes_written_total
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        self.sizes.lock().insert(blob_id, data.len() as u64);
        Ok(PhysicalLocation {
            segment_id: blob_id.0,
            offset: 0,
            len: data.len() as u64,
            location_gen: LocationGen(1),
            crc32c: crc32fast::hash(data),
        })
    }

    fn get_blob(&self, blob_id: BlobId) -> FsResult<Vec<u8>> {
        let path = self.blob_path(blob_id);
        let mut f = File::open(&path).map_err(|_| FsError::NotFound)?;
        self.open_syscalls.fetch_add(1, Ordering::Relaxed);
        let mut buf = Vec::new();
        f.read_to_end(&mut buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(buf)
    }

    fn delete_blob(&self, blob_id: BlobId) -> FsResult<()> {
        let path = self.blob_path(blob_id);
        let _ = fs::remove_file(path);
        self.sizes.lock().remove(&blob_id);
        Ok(())
    }
}
