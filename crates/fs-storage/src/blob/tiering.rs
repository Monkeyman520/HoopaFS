use bytes::Bytes;
use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, BackendCapabilities, BlobId, BlobStore, FsError, FsResult,
    LocationGeneration, PhysicalLocation, PoolCapacityStats, ReaderPinRegistry, ReserveClass,
    SegmentInfo, SharedAuditSink, SharedBlobStore, SharedMetadataStore, StorageTier,
    TieringPolicy, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone)]
struct TieredEntry {
    tier: StorageTier,
    location: PhysicalLocation,
    len: u64,
    last_access_ns: u64,
}

struct ColdReadCache {
    max_bytes: usize,
    used_bytes: usize,
    order: VecDeque<(u64, u64)>,
    entries: HashMap<(u64, u64), Bytes>,
}

impl ColdReadCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: 0,
            order: VecDeque::new(),
            entries: HashMap::new(),
        }
    }

    fn get(&mut self, key: (u64, u64)) -> Option<Bytes> {
        let val = self.entries.get(&key)?.clone();
        if let Some(pos) = self.order.iter().position(|k| k == &key) {
            self.order.remove(pos);
            self.order.push_back(key);
        }
        Some(val)
    }

    fn insert(&mut self, key: (u64, u64), data: Bytes) {
        if self.max_bytes == 0 || data.len() > self.max_bytes {
            return;
        }
        if let Some(prev) = self.entries.remove(&key) {
            self.used_bytes = self.used_bytes.saturating_sub(prev.len());
            self.order.retain(|k| k != &key);
        }
        while self.used_bytes + data.len() > self.max_bytes {
            let Some(evict) = self.order.pop_front() else {
                break;
            };
            if let Some(v) = self.entries.remove(&evict) {
                self.used_bytes = self.used_bytes.saturating_sub(v.len());
            }
        }
        self.used_bytes += data.len();
        self.entries.insert(key, data);
        self.order.push_back(key);
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
        self.used_bytes = 0;
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TieringTelemetry {
    pub hot_bytes: u64,
    pub cold_bytes: u64,
    pub hot_hits: u64,
    pub cold_hits: u64,
    pub cold_cache_hits: u64,
    pub demotions: u64,
    pub promotions: u64,
    pub deferred_reclaims: usize,
}

#[derive(Default)]
struct TieringState {
    by_loc: HashMap<(u64, u64, u64), BlobId>,
    entries: HashMap<BlobId, TieredEntry>,
    hot_queue: VecDeque<BlobId>,
    pending_hot_reclaim: Vec<PhysicalLocation>,
    hot_bytes: u64,
    cold_bytes: u64,
}

/// Hot/Cold storage tiering `BlobStore` (`ADR-0017`, `INV-022`, `INV-023`).
/// Combines a local hot tier (`PackSegmentStore`) and cold remote tier (`OpenDalBlobStore` /
/// `ExternalMountBackend`), using `LocationGeneration` transitions and `ReaderPinRegistry`
/// drain checks before reclaiming old hot locations.
pub struct TieredBlobStore {
    hot: SharedBlobStore,
    cold: SharedBlobStore,
    meta: Option<SharedMetadataStore>,
    pins: Arc<ReaderPinRegistry>,
    policy: TieringPolicy,
    audit: Option<SharedAuditSink>,
    state: Mutex<TieringState>,
    cold_cache: Mutex<ColdReadCache>,
    next_blob_id: AtomicU64,
    hot_hits: AtomicU64,
    cold_hits: AtomicU64,
    cold_cache_hits: AtomicU64,
    demotions: AtomicU64,
    promotions: AtomicU64,
}

impl TieredBlobStore {
    pub fn new(
        hot: SharedBlobStore,
        cold: SharedBlobStore,
        meta: Option<SharedMetadataStore>,
        pins: Arc<ReaderPinRegistry>,
        policy: TieringPolicy,
        audit: Option<SharedAuditSink>,
    ) -> FsResult<Self> {
        policy.validate()?;
        let max_cold_cache = policy.max_cold_cache_bytes;
        Ok(Self {
            hot,
            cold,
            meta,
            pins,
            policy,
            audit,
            state: Mutex::new(TieringState::default()),
            cold_cache: Mutex::new(ColdReadCache::new(max_cold_cache)),
            next_blob_id: AtomicU64::new(1),
            hot_hits: AtomicU64::new(0),
            cold_hits: AtomicU64::new(0),
            cold_cache_hits: AtomicU64::new(0),
            demotions: AtomicU64::new(0),
            promotions: AtomicU64::new(0),
        })
    }

    pub fn hot(&self) -> &SharedBlobStore {
        &self.hot
    }

    pub fn cold(&self) -> &SharedBlobStore {
        &self.cold
    }

    pub fn clear_cold_cache(&self) {
        self.cold_cache.lock().clear();
    }

    pub fn blob_tier(&self, blob_id: BlobId) -> Option<StorageTier> {
        self.state.lock().entries.get(&blob_id).map(|e| e.tier)
    }

    pub fn current_location(&self, blob_id: BlobId) -> Option<PhysicalLocation> {
        self.state
            .lock()
            .entries
            .get(&blob_id)
            .map(|e| e.location.clone())
    }

    pub fn telemetry(&self) -> TieringTelemetry {
        let g = self.state.lock();
        TieringTelemetry {
            hot_bytes: g.hot_bytes,
            cold_bytes: g.cold_bytes,
            hot_hits: self.hot_hits.load(Ordering::Relaxed),
            cold_hits: self.cold_hits.load(Ordering::Relaxed),
            cold_cache_hits: self.cold_cache_hits.load(Ordering::Relaxed),
            demotions: self.demotions.load(Ordering::Relaxed),
            promotions: self.promotions.load(Ordering::Relaxed),
            deferred_reclaims: g.pending_hot_reclaim.len(),
        }
    }

    fn loc_key(loc: &PhysicalLocation) -> (u64, u64, u64) {
        (loc.segment_id, loc.offset, loc.location_gen.0)
    }

    fn emit_tier_audit(&self, detail: String) {
        if let Some(ref sink) = self.audit {
            let _ = sink.record(AuditEvent::new(
                AuditAction::TierMigrate,
                AuditOutcome::Success,
                "tiered-blob-store",
                detail,
                now_unix_ns(),
            ));
        }
    }

    /// Demotes hot blobs to Cold tier until `hot_bytes <= hot_low_watermark_bytes` (or queue exhausted).
    /// Enforces verify-before-switch (`INV-023`) and `ReaderPin` drain (`INV-022`) before old hot deletion.
    pub fn demote_to_low_watermark(&self) -> FsResult<usize> {
        let candidates: Vec<BlobId> = {
            let g = self.state.lock();
            if g.hot_bytes <= self.policy.hot_high_watermark_bytes {
                return Ok(0);
            }
            g.hot_queue.iter().copied().collect()
        };

        let mut moved = 0usize;
        for bid in candidates {
            {
                let g = self.state.lock();
                if g.hot_bytes <= self.policy.hot_low_watermark_bytes {
                    break;
                }
            }
            if self.demote_blob(bid)? {
                moved += 1;
            }
        }
        self.reclaim_unpinned()?;
        Ok(moved)
    }

    /// Explicitly demotes a single hot `BlobId` to the Cold tier safely (`INV-022`, `INV-023`).
    pub fn demote_blob(&self, blob_id: BlobId) -> FsResult<bool> {
        let old_entry = {
            let g = self.state.lock();
            let Some(e) = g.entries.get(&blob_id).cloned() else {
                return Ok(false);
            };
            if e.tier != StorageTier::Hot {
                return Ok(false);
            }
            e
        };

        let pin = self.pins.pin(old_entry.location.segment_id);
        let data = self.hot.read_blob(&old_entry.location)?;
        drop(pin);

        // Step 1: Write & verify copy on Cold tier BEFORE updating metadata or retiring hot copy.
        let mut new_loc = self
            .cold
            .write_blob(blob_id, &data, ReserveClass::MaintenanceReserve)?;
        self.cold.sync_staged()?;
        self.cold.verify_blob(&new_loc)?;
        new_loc.location_gen = LocationGeneration(old_entry.location.location_gen.0 + 1);

        // Step 2: Atomically update MetadataStore if an ObjectRecord is registered.
        if let Some(ref meta) = self.meta {
            if let Some(rec) = meta.get_object(blob_id)? {
                let _ = meta.update_object_location(
                    blob_id,
                    rec.location.location_gen,
                    new_loc.clone(),
                )?;
            }
        }

        // Step 3: Atomically switch TieredState and queue old hot copy for pin-safe reclamation.
        {
            let mut g = self.state.lock();
            let s = &mut *g;
            if let Some(entry) = s.entries.get_mut(&blob_id) {
                let entry_len = entry.len;
                entry.tier = StorageTier::Cold;
                entry.location = new_loc.clone();
                // Keep historical location keys in `by_loc` so readers holding pre-migration
                // `PhysicalLocation` handles still resolve to the authoritative Cold tier.
                s.by_loc.insert(Self::loc_key(&new_loc), blob_id);
                s.hot_bytes = s.hot_bytes.saturating_sub(entry_len);
                s.cold_bytes = s.cold_bytes.saturating_add(entry_len);
                s.hot_queue.retain(|id| *id != blob_id);
                s.pending_hot_reclaim.push(old_entry.location.clone());
            }
        }

        self.demotions.fetch_add(1, Ordering::Relaxed);
        self.emit_tier_audit(format!(
            "demoted blob={} hot->cold new_gen={}",
            blob_id.0,
            old_entry.location.location_gen.0 + 1
        ));
        self.reclaim_unpinned()?;
        Ok(true)
    }

    /// Promotes a Cold `BlobId` back to the Hot tier safely (`INV-023`).
    pub fn promote_blob(&self, blob_id: BlobId) -> FsResult<bool> {
        let old_entry = {
            let g = self.state.lock();
            let Some(e) = g.entries.get(&blob_id).cloned() else {
                return Ok(false);
            };
            if e.tier != StorageTier::Cold {
                return Ok(false);
            }
            e
        };

        let data = self.cold.read_blob(&old_entry.location)?;
        let mut new_loc = self.hot.write_blob(blob_id, &data, ReserveClass::UserWrite)?;
        self.hot.sync_staged()?;
        self.hot.verify_blob(&new_loc)?;
        new_loc.location_gen = LocationGeneration(old_entry.location.location_gen.0 + 1);

        if let Some(ref meta) = self.meta {
            if let Some(rec) = meta.get_object(blob_id)? {
                let _ = meta.update_object_location(
                    blob_id,
                    rec.location.location_gen,
                    new_loc.clone(),
                )?;
            }
        }

        {
            let mut g = self.state.lock();
            let s = &mut *g;
            if let Some(entry) = s.entries.get_mut(&blob_id) {
                let entry_len = entry.len;
                entry.tier = StorageTier::Hot;
                entry.location = new_loc.clone();
                entry.last_access_ns = now_unix_ns();
                s.by_loc.insert(Self::loc_key(&new_loc), blob_id);
                s.cold_bytes = s.cold_bytes.saturating_sub(entry_len);
                s.hot_bytes = s.hot_bytes.saturating_add(entry_len);
                s.hot_queue.push_back(blob_id);
            }
        }

        self.promotions.fetch_add(1, Ordering::Relaxed);
        self.emit_tier_audit(format!("promoted blob={} cold->hot", blob_id.0));
        Ok(true)
    }

    /// Reclaims old hot physical locations ONLY after all `ReaderPinGuard`s targeting their
    /// `segment_id` have dropped (`INV-022`, `INV-023`).
    pub fn reclaim_unpinned(&self) -> FsResult<usize> {
        let candidates = {
            let mut g = self.state.lock();
            std::mem::take(&mut g.pending_hot_reclaim)
        };
        let mut reclaimed = 0usize;
        let mut still_pinned = Vec::new();
        for loc in candidates {
            if self.pins.active_pins(loc.segment_id) == 0 {
                let _ = self.hot.delete_blob(&loc);
                reclaimed += 1;
            } else {
                still_pinned.push(loc);
            }
        }
        if !still_pinned.is_empty() {
            self.state
                .lock()
                .pending_hot_reclaim
                .extend(still_pinned);
        }
        Ok(reclaimed)
    }

    fn resolve_location(&self, location: &PhysicalLocation) -> (StorageTier, PhysicalLocation, Option<BlobId>) {
        let g = self.state.lock();
        if let Some(&bid) = g.by_loc.get(&Self::loc_key(location)) {
            if let Some(entry) = g.entries.get(&bid) {
                return (entry.tier, entry.location.clone(), Some(bid));
            }
        }
        (StorageTier::Hot, location.clone(), None)
    }
}

impl BlobStore for TieredBlobStore {
    fn capabilities(&self) -> BackendCapabilities {
        let hot_caps = self.hot.capabilities();
        let cold_caps = self.cold.capabilities();
        BackendCapabilities {
            durable_persistence: hot_caps.durable_persistence && cold_caps.durable_persistence,
            shared_transaction_domain: false,
            supports_range_read: hot_caps.supports_range_read && cold_caps.supports_range_read,
            supports_compaction: hot_caps.supports_compaction,
            supports_ephemeral_checkpoints: hot_caps.supports_ephemeral_checkpoints,
            supports_snapshots: hot_caps.supports_snapshots,
            supports_compression: hot_caps.supports_compression || cold_caps.supports_compression,
            supports_dedup: hot_caps.supports_dedup || cold_caps.supports_dedup,
            supports_tiering: true,
            supports_remote_blob: cold_caps.supports_remote_blob,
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
        let loc = self.hot.write_blob(blob_id, data, reserve)?;
        {
            let mut g = self.state.lock();
            g.by_loc.insert(Self::loc_key(&loc), blob_id);
            g.entries.insert(
                blob_id,
                TieredEntry {
                    tier: StorageTier::Hot,
                    location: loc.clone(),
                    len: data.len() as u64,
                    last_access_ns: now_unix_ns(),
                },
            );
            g.hot_queue.push_back(blob_id);
            g.hot_bytes = g.hot_bytes.saturating_add(data.len() as u64);
        }
        Ok(loc)
    }

    fn sync_staged(&self) -> FsResult<()> {
        self.hot.sync_staged()?;
        self.cold.sync_staged()?;
        let _ = self.demote_to_low_watermark();
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let (tier, cur_loc, _) = self.resolve_location(location);
        match tier {
            StorageTier::Hot => {
                let _pin = self.pins.pin(cur_loc.segment_id);
                self.hot_hits.fetch_add(1, Ordering::Relaxed);
                self.hot.read_blob(&cur_loc)
            }
            StorageTier::Cold => {
                let ck = (cur_loc.segment_id, cur_loc.location_gen.0);
                if self.policy.cache_on_cold_read {
                    if let Some(hit) = self.cold_cache.lock().get(ck) {
                        self.cold_cache_hits.fetch_add(1, Ordering::Relaxed);
                        return Ok(hit);
                    }
                }
                self.cold_hits.fetch_add(1, Ordering::Relaxed);
                let data = self.cold.read_blob(&cur_loc)?;
                if crc32fast::hash(&data) != cur_loc.crc32c {
                    return Err(FsError::CorruptionDetected(
                        "tiered cold blob crc32c mismatch".into(),
                    ));
                }
                if self.policy.cache_on_cold_read {
                    self.cold_cache.lock().insert(ck, data.clone());
                }
                Ok(data)
            }
        }
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        let (tier, cur_loc, _) = self.resolve_location(location);
        match tier {
            StorageTier::Hot => {
                let _pin = self.pins.pin(cur_loc.segment_id);
                self.hot_hits.fetch_add(1, Ordering::Relaxed);
                self.hot.read_blob_range(&cur_loc, offset, len)
            }
            StorageTier::Cold => {
                let ck = (cur_loc.segment_id, cur_loc.location_gen.0);
                if self.policy.cache_on_cold_read {
                    if let Some(hit) = self.cold_cache.lock().get(ck) {
                        self.cold_cache_hits.fetch_add(1, Ordering::Relaxed);
                        if offset >= hit.len() as u64 || len == 0 {
                            return Ok(Bytes::new());
                        }
                        let start = offset as usize;
                        let end = start.saturating_add(len).min(hit.len());
                        return Ok(hit.slice(start..end));
                    }
                }
                self.cold_hits.fetch_add(1, Ordering::Relaxed);
                self.cold.read_blob_range(&cur_loc, offset, len)
            }
        }
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let (tier, cur_loc, _) = self.resolve_location(location);
        match tier {
            StorageTier::Hot => self.hot.verify_blob(&cur_loc),
            StorageTier::Cold => self.cold.verify_blob(&cur_loc),
        }
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let (tier, cur_loc, bid_opt) = self.resolve_location(location);
        if let Some(bid) = bid_opt {
            let mut g = self.state.lock();
            if let Some(e) = g.entries.remove(&bid) {
                g.by_loc.retain(|_, v| *v != bid);
                match e.tier {
                    StorageTier::Hot => {
                        g.hot_bytes = g.hot_bytes.saturating_sub(e.len);
                        g.hot_queue.retain(|id| *id != bid);
                    }
                    StorageTier::Cold => {
                        g.cold_bytes = g.cold_bytes.saturating_sub(e.len);
                    }
                }
            }
        }
        match tier {
            StorageTier::Hot => self.hot.delete_blob(&cur_loc),
            StorageTier::Cold => self.cold.delete_blob(&cur_loc),
        }
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let hot_stats = self.hot.capacity_stats();
        let g = self.state.lock();
        PoolCapacityStats {
            total_capacity_bytes: hot_stats.total_capacity_bytes,
            used_bytes: g.hot_bytes.saturating_add(g.cold_bytes),
            metadata_reserve_bytes: hot_stats.metadata_reserve_bytes,
            maintenance_reserve_bytes: hot_stats.maintenance_reserve_bytes,
            emergency_reserve_bytes: hot_stats.emergency_reserve_bytes,
        }
    }

    fn list_segments(&self) -> FsResult<Vec<SegmentInfo>> {
        self.hot.list_segments()
    }

    fn remove_segment(&self, segment_id: u64) -> FsResult<()> {
        if self.pins.active_pins(segment_id) > 0 {
            return Err(FsError::Conflict(format!(
                "segment {} still has active reader pins",
                segment_id
            )));
        }
        self.hot.remove_segment(segment_id)
    }
}
