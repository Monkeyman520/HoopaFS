use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, FsError, FsResult, LocationGeneration,
    PhysicalLocation, PoolCapacityStats, PoolReservesConfig, ReserveClass,
};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

struct MemBlobInner {
    blobs: HashMap<BlobId, (Vec<u8>, u32)>,
    reserves: PoolReservesConfig,
    used_bytes: u64,
}

/// Pure in-memory BlobStore explicitly declaring `durable_persistence = false`.
pub struct MemoryBlobStore {
    inner: RwLock<MemBlobInner>,
    next_blob_id: AtomicU64,
}

impl MemoryBlobStore {
    pub fn new(reserves: PoolReservesConfig) -> Self {
        Self {
            inner: RwLock::new(MemBlobInner {
                blobs: HashMap::new(),
                reserves,
                used_bytes: 0,
            }),
            next_blob_id: AtomicU64::new(1),
        }
    }
}

impl BlobStore for MemoryBlobStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: false,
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
        let mut g = self.inner.write();
        let new_used = g.used_bytes.saturating_add(data.len() as u64);
        if new_used > g.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }
        let crc = crc32fast::hash(data);
        g.used_bytes = new_used;
        g.blobs.insert(blob_id, (data.to_vec(), crc));
        Ok(PhysicalLocation {
            segment_id: 0,
            offset: blob_id.0,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc,
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let g = self.inner.read();
        let (data, crc) = g
            .blobs
            .get(&BlobId(location.offset))
            .ok_or(FsError::NotFound)?;
        if crc32fast::hash(data) != *crc || *crc != location.crc32c {
            return Err(FsError::CorruptionDetected("memory blob crc mismatch".into()));
        }
        Ok(Bytes::copy_from_slice(data))
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        let g = self.inner.read();
        let (data, crc) = g
            .blobs
            .get(&BlobId(location.offset))
            .ok_or(FsError::NotFound)?;
        if crc32fast::hash(data) != *crc || *crc != location.crc32c {
            return Err(FsError::CorruptionDetected("memory blob crc mismatch".into()));
        }
        let start = offset as usize;
        if start >= data.len() {
            return Ok(Bytes::new());
        }
        let end = (start + len).min(data.len());
        Ok(Bytes::copy_from_slice(&data[start..end]))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let g = self.inner.read();
        let (data, crc) = g
            .blobs
            .get(&BlobId(location.offset))
            .ok_or(FsError::NotFound)?;
        if crc32fast::hash(data) != *crc || *crc != location.crc32c {
            return Err(FsError::CorruptionDetected("memory blob crc mismatch".into()));
        }
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let mut g = self.inner.write();
        if let Some((data, _)) = g.blobs.remove(&BlobId(location.offset)) {
            g.used_bytes = g.used_bytes.saturating_sub(data.len() as u64);
        }
        Ok(())
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let g = self.inner.read();
        PoolCapacityStats {
            total_capacity_bytes: g.reserves.total_capacity_bytes,
            used_bytes: g.used_bytes,
            metadata_reserve_bytes: g.reserves.metadata_reserve_bytes,
            maintenance_reserve_bytes: g.reserves.maintenance_reserve_bytes,
            emergency_reserve_bytes: g.reserves.emergency_reserve_bytes,
        }
    }
}
