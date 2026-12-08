use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, CURRENT_FORMAT_VERSION, DurabilityMode,
    FORMAT_HEADER_LEN, FormatHeader, FsError, FsResult, LocationGeneration, MAGIC_DIR,
    PhysicalLocation, PoolCapacityStats, PoolReservesConfig, ReserveClass,
};
use parking_lot::Mutex;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct LocalDirInner {
    dir: PathBuf,
    durability: DurabilityMode,
    reserves: PoolReservesConfig,
    used_bytes: u64,
    pending_sync: Vec<PathBuf>,
}

/// `ST-004` Local Directory Blob Backend (debug/comparison backend, ADR-0002).
pub struct LocalDirBlobStore {
    inner: Mutex<LocalDirInner>,
    next_blob_id: AtomicU64,
}

impl LocalDirBlobStore {
    pub fn open_dir(
        dir: &Path,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
    ) -> FsResult<Self> {
        fs::create_dir_all(dir).map_err(|e| FsError::Io(e.to_string()))?;
        let manifest = dir.join("manifest.fmt");
        if !manifest.exists() {
            let hdr = FormatHeader::new(MAGIC_DIR, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&manifest)
                .map_err(|e| FsError::Io(e.to_string()))?;
            f.write_all(&hdr).map_err(|e| FsError::Io(e.to_string()))?;
            if durability == DurabilityMode::Durable {
                f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
            }
        } else {
            let bytes = fs::read(&manifest).map_err(|e| FsError::Io(e.to_string()))?;
            if bytes.len() < FORMAT_HEADER_LEN {
                return Err(FsError::IncompatibleFormat("local_dir manifest short".into()));
            }
            let hdr = FormatHeader::decode(&bytes)?;
            hdr.validate(MAGIC_DIR, CURRENT_FORMAT_VERSION, 0)?;
        }

        let mut max_blob = 0u64;
        let mut used = 0u64;
        for entry in fs::read_dir(dir).map_err(|e| FsError::Io(e.to_string()))? {
            let entry = entry.map_err(|e| FsError::Io(e.to_string()))?;
            let name = entry.file_name();
            let s = name.to_string_lossy();
            if let Some(rest) = s.strip_prefix("blob_") {
                if let Some(num) = rest.strip_suffix(".dat") {
                    if let Ok(id) = num.parse::<u64>() {
                        max_blob = max_blob.max(id);
                        if let Ok(meta) = entry.metadata() {
                            used += meta.len();
                        }
                    }
                }
            }
        }

        Ok(Self {
            inner: Mutex::new(LocalDirInner {
                dir: dir.to_path_buf(),
                durability,
                reserves,
                used_bytes: used,
                pending_sync: Vec::new(),
            }),
            next_blob_id: AtomicU64::new(max_blob + 1),
        })
    }

    fn blob_path(dir: &Path, blob_id: BlobId) -> PathBuf {
        dir.join(format!("blob_{:012}.dat", blob_id.0))
    }
}

impl BlobStore for LocalDirBlobStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.inner.lock().durability != DurabilityMode::Volatile,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_full_encryption: false,
            supports_keychain: false,
            ..Default::default()
        }
    }

    fn allocate_blob_id(&self) -> BlobId {
        BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed))
    }

    fn write_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let mut g = self.inner.lock();
        let projected = g.used_bytes.saturating_add(data.len() as u64);
        if projected > g.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }
        let path = Self::blob_path(&g.dir, blob_id);
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))?;
        g.used_bytes = projected;
        g.pending_sync.push(path);

        Ok(PhysicalLocation {
            segment_id: 0,
            offset: blob_id.0,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc32fast::hash(data),
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        let mut g = self.inner.lock();
        let pending = std::mem::take(&mut g.pending_sync);
        if g.durability == DurabilityMode::Volatile {
            return Ok(());
        }
        for path in pending {
            if let Ok(f) = OpenOptions::new().write(true).open(&path) {
                f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        if let Ok(df) = File::open(&g.dir) {
            let _ = df.sync_all();
        }
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let dir = self.inner.lock().dir.clone();
        let path = Self::blob_path(&dir, BlobId(location.offset));
        let data = fs::read(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                FsError::NotFound
            } else {
                FsError::Io(e.to_string())
            }
        })?;
        if crc32fast::hash(&data) != location.crc32c {
            return Err(FsError::CorruptionDetected("local_dir blob crc mismatch".into()));
        }
        Ok(Bytes::from(data))
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        if offset >= location.len {
            return Ok(Bytes::new());
        }
        let dir = self.inner.lock().dir.clone();
        let path = Self::blob_path(&dir, BlobId(location.offset));
        let mut f = File::open(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                FsError::NotFound
            } else {
                FsError::Io(e.to_string())
            }
        })?;
        let avail = (location.len - offset).min(len as u64) as usize;
        let mut buf = vec![0u8; avail];
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.read_exact(&mut buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Bytes::from(buf))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let _ = self.read_blob(location)?;
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let mut g = self.inner.lock();
        let path = Self::blob_path(&g.dir, BlobId(location.offset));
        if path.exists() {
            fs::remove_file(&path).map_err(|e| FsError::Io(e.to_string()))?;
            g.used_bytes = g.used_bytes.saturating_sub(location.len);
        }
        Ok(())
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let g = self.inner.lock();
        PoolCapacityStats {
            total_capacity_bytes: g.reserves.total_capacity_bytes,
            used_bytes: g.used_bytes,
            metadata_reserve_bytes: g.reserves.metadata_reserve_bytes,
            maintenance_reserve_bytes: g.reserves.maintenance_reserve_bytes,
            emergency_reserve_bytes: g.reserves.emergency_reserve_bytes,
        }
    }
}
