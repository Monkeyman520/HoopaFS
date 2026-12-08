use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, FencingToken, FsResult, LocationGeneration,
    OperationId, PhysicalLocation, PoolCapacityStats, ReserveClass, SharedBlobStore,
};
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub type DataPlaneLeaseValidator = Arc<dyn Fn(FencingToken) -> FsResult<()> + Send + Sync>;

struct LruReadCache {
    cap_bytes: usize,
    used_bytes: usize,
    entries: HashMap<BlobId, Bytes>,
    order: VecDeque<BlobId>,
}

impl LruReadCache {
    fn new(cap_bytes: usize) -> Self {
        Self {
            cap_bytes: cap_bytes.max(1024),
            used_bytes: 0,
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&mut self, id: BlobId) -> Option<Bytes> {
        let data = self.entries.get(&id)?.clone();
        self.order.retain(|&x| x != id);
        self.order.push_back(id);
        Some(data)
    }

    fn insert(&mut self, id: BlobId, data: Bytes) {
        if data.len() > self.cap_bytes {
            return;
        }
        if let Some(prev) = self.entries.remove(&id) {
            self.used_bytes = self.used_bytes.saturating_sub(prev.len());
            self.order.retain(|&x| x != id);
        }
        while self.used_bytes + data.len() > self.cap_bytes {
            if let Some(evicted_id) = self.order.pop_front() {
                if let Some(ev) = self.entries.remove(&evicted_id) {
                    self.used_bytes = self.used_bytes.saturating_sub(ev.len());
                }
            } else {
                break;
            }
        }
        self.used_bytes += data.len();
        self.entries.insert(id, data);
        self.order.push_back(id);
    }

    fn remove(&mut self, id: BlobId) {
        if let Some(prev) = self.entries.remove(&id) {
            self.used_bytes = self.used_bytes.saturating_sub(prev.len());
            self.order.retain(|&x| x != id);
        }
    }
}

/// Shared object-storage distributed data plane (`ST-014` Data) wrapping a Stage 6
/// `OpenDalBlobStore` (or any `SharedBlobStore`) with bounded per-node read caching and
/// `FencingToken`-scoped staging protection (`INV-003`, `INV-029`).
pub struct SharedObjectDataPlane {
    inner: SharedBlobStore,
    cache: Mutex<LruReadCache>,
    active_token: Mutex<FencingToken>,
    lease_validator: Option<DataPlaneLeaseValidator>,
    staged_by_token: Mutex<HashMap<BlobId, (FencingToken, PhysicalLocation)>>,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
}

impl SharedObjectDataPlane {
    pub fn new(
        inner: SharedBlobStore,
        cache_cap_bytes: usize,
        initial_token: FencingToken,
        lease_validator: Option<DataPlaneLeaseValidator>,
    ) -> Self {
        Self {
            inner,
            cache: Mutex::new(LruReadCache::new(cache_cap_bytes)),
            active_token: Mutex::new(initial_token),
            lease_validator,
            staged_by_token: Mutex::new(HashMap::new()),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
        }
    }

    pub fn set_fencing_token(&self, token: FencingToken) {
        *self.active_token.lock() = token;
    }

    pub fn active_fencing_token(&self) -> FencingToken {
        *self.active_token.lock()
    }

    pub fn cache_hits(&self) -> u64 {
        self.cache_hits.load(Ordering::Relaxed)
    }

    pub fn cache_misses(&self) -> u64 {
        self.cache_misses.load(Ordering::Relaxed)
    }

    pub fn mark_published(&self, blob_id: BlobId) {
        self.staged_by_token.lock().remove(&blob_id);
    }

    /// Cleans up orphan staged blobs belonging to fenced tokens strictly below `min_valid_token`.
    pub fn cleanup_fenced_staged(&self, min_valid_token: FencingToken) -> FsResult<usize> {
        let victims: Vec<(BlobId, PhysicalLocation)> = {
            let g = self.staged_by_token.lock();
            g.iter()
                .filter(|(_, (tok, _))| *tok < min_valid_token)
                .map(|(&bid, (_, loc))| (bid, loc.clone()))
                .collect()
        };
        let mut removed = 0usize;
        for (bid, loc) in victims {
            let _ = self.inner.delete_blob(&loc);
            self.cache.lock().remove(bid);
            self.staged_by_token.lock().remove(&bid);
            removed += 1;
        }
        Ok(removed)
    }

    fn check_fencing(&self) -> FsResult<FencingToken> {
        let tok = *self.active_token.lock();
        if let Some(ref v) = self.lease_validator {
            v(tok)?;
        }
        Ok(tok)
    }
}

impl fs_core::BlobStore for SharedObjectDataPlane {
    fn capabilities(&self) -> BackendCapabilities {
        let mut caps = self.inner.capabilities();
        caps.supports_remote_blob = true;
        caps.supports_leases_and_fencing = true;
        caps
    }

    fn allocate_blob_id(&self) -> BlobId {
        self.inner.allocate_blob_id()
    }

    fn write_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let tok = self.check_fencing()?;
        let mut loc = self.inner.write_blob(blob_id, data, reserve)?;
        // Encode the staging token in location_gen/segment provenance for fencing audit
        if loc.location_gen == LocationGeneration(0) {
            loc.location_gen = LocationGeneration(tok.0.max(1));
        }
        self.staged_by_token.lock().insert(blob_id, (tok, loc.clone()));
        self.cache.lock().insert(blob_id, Bytes::copy_from_slice(data));
        Ok(loc)
    }

    fn sync_staged(&self) -> FsResult<()> {
        self.check_fencing()?;
        self.inner.sync_staged()
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let bid = BlobId(location.offset);
        let _ = bid;
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
        self.inner.read_blob(location)
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        self.inner.read_blob_range(location, offset, len)
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        self.inner.verify_blob(location)
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        self.check_fencing()?;
        self.inner.delete_blob(location)
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        self.inner.capacity_stats()
    }

    fn query_operation_status(&self, op_id: OperationId) -> FsResult<Option<PhysicalLocation>> {
        self.inner.query_operation_status(op_id)
    }
}

impl SharedObjectDataPlane {
    /// Cached read keyed by `BlobId` (preferred path when caller holds `(BlobId, PhysicalLocation)`).
    pub fn read_blob_cached(&self, blob_id: BlobId, location: &PhysicalLocation) -> FsResult<Bytes> {
        if let Some(hit) = self.cache.lock().get(blob_id) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(hit);
        }
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
        let bytes = self.inner.read_blob(location)?;
        self.cache.lock().insert(blob_id, bytes.clone());
        Ok(bytes)
    }
}
