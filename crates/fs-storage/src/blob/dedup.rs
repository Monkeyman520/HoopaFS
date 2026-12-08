use bytes::Bytes;
use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, BackendCapabilities, BlobId, BlobState, BlobStore,
    DedupPolicy, EncryptionPolicy, EncryptionScope, FsResult, PhysicalLocation, PoolCapacityStats,
    PoolId, ReserveClass, SecurityDomainId, SegmentInfo, SharedAuditSink, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct DedupKey {
    pool_id: PoolId,
    security_domain: SecurityDomainId,
    blake3_hash: [u8; 32],
}

#[derive(Debug, Clone)]
struct DedupEntry {
    canonical_blob_id: BlobId,
    location: PhysicalLocation,
    state: BlobState,
    ref_count: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DedupTelemetry {
    pub active: bool,
    pub total_writes: u64,
    pub dedup_hits: u64,
    pub dedup_misses: u64,
    pub bytes_saved: u64,
    pub unique_entries: usize,
}

#[derive(Default)]
struct DedupState {
    entries: HashMap<DedupKey, DedupEntry>,
    blob_to_key: HashMap<BlobId, DedupKey>,
    loc_to_blobs: HashMap<(u64, u64, u64), Vec<BlobId>>,
}

/// Optional same-security-domain BLAKE3 content deduplication wrapper (`ADR-0017`, `INV-022`).
/// - Strictly scoped to `(PoolId, SecurityDomainId)`: cross-domain / cross-pool sharing is impossible.
/// - Keeps `BlobId` decoupled from content hash (`ADR-018`).
/// - Disabled by default under `EncryptionScope::FullEncryption`; explicit opt-in emits an
///   `AuditAction::DedupEncryptedOptIn` warning documenting side-channel trade-offs.
pub struct DedupBlobStore<B: BlobStore + ?Sized> {
    inner: Arc<B>,
    pool_id: PoolId,
    policy: DedupPolicy,
    effective_enabled: bool,
    state: Mutex<DedupState>,
    total_writes: AtomicU64,
    dedup_hits: AtomicU64,
    dedup_misses: AtomicU64,
    bytes_saved: AtomicU64,
}

impl<B: BlobStore + ?Sized> DedupBlobStore<B> {
    /// Creates a `DedupBlobStore`, disabling dedup automatically under `FullEncryption` unless
    /// `allow_under_full_encryption` is true (in which case an `AuditEvent` warning is recorded).
    pub fn new(
        inner: Arc<B>,
        pool_id: PoolId,
        policy: DedupPolicy,
        encryption: &EncryptionPolicy,
        audit: Option<&SharedAuditSink>,
    ) -> FsResult<Self> {
        let effective_enabled = policy.is_effective(encryption);
        if effective_enabled && encryption.scope == EncryptionScope::FullEncryption {
            if let Some(sink) = audit {
                let mut ev = AuditEvent::new(
                    AuditAction::DedupEncryptedOptIn,
                    AuditOutcome::Success,
                    "dedup-blob-store",
                    format!(
                        "same-domain deduplication explicitly opted in under FullEncryption for pool={} domain={} (length/dedup side-channel acknowledged)",
                        pool_id.0, policy.security_domain.0
                    ),
                    now_unix_ns(),
                );
                ev.pool_id = Some(pool_id);
                let _ = sink.record(ev);
            }
        }
        Ok(Self {
            inner,
            pool_id,
            policy,
            effective_enabled,
            state: Mutex::new(DedupState::default()),
            total_writes: AtomicU64::new(0),
            dedup_hits: AtomicU64::new(0),
            dedup_misses: AtomicU64::new(0),
            bytes_saved: AtomicU64::new(0),
        })
    }

    pub fn inner(&self) -> &Arc<B> {
        &self.inner
    }

    pub fn is_effective_enabled(&self) -> bool {
        self.effective_enabled
    }

    pub fn telemetry(&self) -> DedupTelemetry {
        let unique_entries = self.state.lock().entries.len();
        DedupTelemetry {
            active: self.effective_enabled,
            total_writes: self.total_writes.load(Ordering::Relaxed),
            dedup_hits: self.dedup_hits.load(Ordering::Relaxed),
            dedup_misses: self.dedup_misses.load(Ordering::Relaxed),
            bytes_saved: self.bytes_saved.load(Ordering::Relaxed),
            unique_entries,
        }
    }

    fn loc_key(loc: &PhysicalLocation) -> (u64, u64, u64) {
        (loc.segment_id, loc.offset, loc.location_gen.0)
    }

    /// Writes a blob scoped explicitly to `security_domain` within `self.pool_id`.
    /// Distinct `SecurityDomainId`s never share physical blobs even for identical payloads.
    pub fn write_blob_in_domain(
        &self,
        security_domain: SecurityDomainId,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        self.total_writes.fetch_add(1, Ordering::Relaxed);
        if !self.effective_enabled || security_domain == SecurityDomainId(0) {
            return self.inner.write_blob(blob_id, data, reserve);
        }

        let hash = *blake3::hash(data).as_bytes();
        let key = DedupKey {
            pool_id: self.pool_id,
            security_domain,
            blake3_hash: hash,
        };

        {
            let mut g = self.state.lock();
            if let Some(entry) = g.entries.get_mut(&key) {
                // INV-022: Never resurrect Retired or Reclaimable entries!
                if matches!(entry.state, BlobState::Staged | BlobState::Published) {
                    entry.ref_count += 1;
                    let loc = entry.location.clone();
                    g.blob_to_key.insert(blob_id, key);
                    g.loc_to_blobs
                        .entry(Self::loc_key(&loc))
                        .or_default()
                        .push(blob_id);
                    self.dedup_hits.fetch_add(1, Ordering::Relaxed);
                    self.bytes_saved
                        .fetch_add(data.len() as u64, Ordering::Relaxed);
                    return Ok(loc);
                }
            }
        }

        self.dedup_misses.fetch_add(1, Ordering::Relaxed);
        let loc = self.inner.write_blob(blob_id, data, reserve)?;
        let mut g = self.state.lock();
        g.entries.insert(
            key,
            DedupEntry {
                canonical_blob_id: blob_id,
                location: loc.clone(),
                ref_count: 1,
                state: BlobState::Published,
            },
        );
        g.blob_to_key.insert(blob_id, key);
        g.loc_to_blobs
            .entry(Self::loc_key(&loc))
            .or_default()
            .push(blob_id);
        Ok(loc)
    }

    /// Retires and reclaims a specific `BlobId` reference safely (`INV-022`).
    /// Physical deletion happens only once all same-domain references drop to zero.
    pub fn release_blob_ref(&self, blob_id: BlobId) -> FsResult<()> {
        let delete_loc = {
            let mut g = self.state.lock();
            let Some(key) = g.blob_to_key.remove(&blob_id) else {
                return Ok(());
            };
            let mut to_delete = None;
            if let Some(entry) = g.entries.get_mut(&key) {
                entry.ref_count = entry.ref_count.saturating_sub(1);
                if entry.ref_count == 0 {
                    // Transition Retired -> Reclaimable atomically under lock so no new write can resurrect it (INV-022).
                    entry.state = BlobState::Reclaimable;
                    to_delete = Some(entry.location.clone());
                    g.entries.remove(&key);
                }
            }
            if let Some(ref loc) = to_delete {
                if let Some(vec) = g.loc_to_blobs.get_mut(&Self::loc_key(loc)) {
                    vec.retain(|id| *id != blob_id);
                    if vec.is_empty() {
                        g.loc_to_blobs.remove(&Self::loc_key(loc));
                    }
                }
            }
            to_delete
        };
        if let Some(loc) = delete_loc {
            self.inner.delete_blob(&loc)?;
        }
        Ok(())
    }

    pub fn ref_count_for_blob(&self, blob_id: BlobId) -> u64 {
        let g = self.state.lock();
        let Some(key) = g.blob_to_key.get(&blob_id) else {
            return 0;
        };
        g.entries.get(key).map(|e| e.ref_count).unwrap_or(0)
    }

    pub fn canonical_blob_for(&self, blob_id: BlobId) -> Option<BlobId> {
        let g = self.state.lock();
        let key = g.blob_to_key.get(&blob_id)?;
        g.entries.get(key).map(|e| e.canonical_blob_id)
    }
}

impl<B: BlobStore + ?Sized> BlobStore for DedupBlobStore<B> {
    fn capabilities(&self) -> BackendCapabilities {
        let mut caps = self.inner.capabilities();
        caps.supports_dedup = true;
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
        self.write_blob_in_domain(self.policy.security_domain, blob_id, data, reserve)
    }

    fn sync_staged(&self) -> FsResult<()> {
        self.inner.sync_staged()
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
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
        let maybe_last_blob = {
            let g = self.state.lock();
            g.loc_to_blobs
                .get(&Self::loc_key(location))
                .and_then(|v| v.last().copied())
        };
        if let Some(bid) = maybe_last_blob {
            self.release_blob_ref(bid)
        } else {
            self.inner.delete_blob(location)
        }
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        self.inner.capacity_stats()
    }

    fn list_segments(&self) -> FsResult<Vec<SegmentInfo>> {
        self.inner.list_segments()
    }

    fn remove_segment(&self, segment_id: u64) -> FsResult<()> {
        self.inner.remove_segment(segment_id)
    }
}
