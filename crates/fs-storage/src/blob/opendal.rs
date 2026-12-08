use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, FsError, FsResult, LocationGeneration, OperationId,
    PhysicalLocation, PoolCapacityStats, PoolReservesConfig, ReserveClass,
};
use opendal::Operator;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Once};
use std::sync::atomic::{AtomicU64, Ordering};

static OPENDAL_INIT: Once = Once::new();

pub fn ensure_opendal_init() {
    OPENDAL_INIT.call_once(|| {
        opendal::install_default();
    });
}

struct BridgeRuntime(Option<tokio::runtime::Runtime>);

impl Drop for BridgeRuntime {
    fn drop(&mut self) {
        if let Some(rt) = self.0.take() {
            // Avoid panicking if the last Arc<RemoteRuntimeBridge> is dropped from inside an async Tokio test/server context.
            rt.shutdown_background();
        }
    }
}

/// Bounded internal Tokio runtime bridge so synchronous `BlobStore` / `FrozenLower` callers
/// execute async `OpenDAL` operations without requiring an outer Tokio runtime (`CONSTITUTION.md` Art. 1.5).
#[derive(Clone)]
pub struct RemoteRuntimeBridge {
    rt: Arc<BridgeRuntime>,
}

impl RemoteRuntimeBridge {
    pub fn new() -> FsResult<Self> {
        ensure_opendal_init();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(8)
            .enable_all()
            .thread_name("hoopafs-remote-io")
            .build()
            .map_err(|e| FsError::Io(format!("create RemoteRuntimeBridge tokio rt: {}", e)))?;
        Ok(Self {
            rt: Arc::new(BridgeRuntime(Some(rt))),
        })
    }

    pub fn block_on<F>(&self, fut: F) -> F::Output
    where
        F: std::future::IntoFuture,
        F::IntoFuture: Send,
        F::Output: Send,
    {
        let into_fut = fut.into_future();
        let rt = self.rt.0.as_ref().expect("bridge runtime alive");
        if tokio::runtime::Handle::try_current().is_ok() {
            // Avoid nested `Runtime::block_on` panic when called from within an async server task.
            std::thread::scope(|s| {
                s.spawn(|| rt.block_on(into_fut))
                    .join()
                    .expect("bridge thread")
            })
        } else {
            rt.block_on(into_fut)
        }
    }
}

#[derive(Debug, Clone)]
pub enum OpenDalServiceConfig {
    Memory,
    Fs {
        root: PathBuf,
    },
    S3 {
        bucket: String,
        endpoint: String,
        region: String,
        root: String,
        access_key_id: String,
        secret_access_key: String,
    },
    Http {
        endpoint: String,
        root: String,
    },
}

#[derive(Debug, Clone)]
pub struct OpenDalConfig {
    pub service: OpenDalServiceConfig,
    pub max_cache_bytes: usize,
    pub reserves: PoolReservesConfig,
}

impl OpenDalConfig {
    pub fn memory(max_cache_bytes: usize, reserves: PoolReservesConfig) -> Self {
        Self {
            service: OpenDalServiceConfig::Memory,
            max_cache_bytes,
            reserves,
        }
    }

    pub fn fs(root: PathBuf, max_cache_bytes: usize, reserves: PoolReservesConfig) -> Self {
        Self {
            service: OpenDalServiceConfig::Fs { root },
            max_cache_bytes,
            reserves,
        }
    }

    pub fn s3(
        bucket: impl Into<String>,
        endpoint: impl Into<String>,
        region: impl Into<String>,
        root: impl Into<String>,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        max_cache_bytes: usize,
        reserves: PoolReservesConfig,
    ) -> Self {
        Self {
            service: OpenDalServiceConfig::S3 {
                bucket: bucket.into(),
                endpoint: endpoint.into(),
                region: region.into(),
                root: root.into(),
                access_key_id: access_key_id.into(),
                secret_access_key: secret_access_key.into(),
            },
            max_cache_bytes,
            reserves,
        }
    }
}

pub fn build_opendal_operator(cfg: &OpenDalServiceConfig) -> FsResult<Operator> {
    ensure_opendal_init();
    match cfg {
        OpenDalServiceConfig::Memory => {
            let b = opendal::services::Memory::default();
            Operator::new(b).map_err(|e| FsError::Io(format!("opendal memory init: {}", e)))
        }
        OpenDalServiceConfig::Fs { root } => {
            std::fs::create_dir_all(root).map_err(|e| FsError::Io(e.to_string()))?;
            let b = opendal::services::Fs::default().root(&root.to_string_lossy());
            Operator::new(b).map_err(|e| FsError::Io(format!("opendal fs init: {}", e)))
        }
        OpenDalServiceConfig::S3 {
            bucket,
            endpoint,
            region,
            root,
            access_key_id,
            secret_access_key,
        } => {
            let mut b = opendal::services::S3::default()
                .bucket(bucket)
                .endpoint(endpoint)
                .region(region)
                .disable_config_load()
                .disable_ec2_metadata();
            if !root.is_empty() {
                b = b.root(root);
            }
            if !access_key_id.is_empty() {
                b = b.access_key_id(access_key_id);
            }
            if !secret_access_key.is_empty() {
                b = b.secret_access_key(secret_access_key);
            }
            Operator::new(b).map_err(|e| FsError::Io(format!("opendal s3 init: {}", e)))
        }
        OpenDalServiceConfig::Http { endpoint, root } => {
            let mut b = opendal::services::Http::default().endpoint(endpoint);
            if !root.is_empty() {
                b = b.root(root);
            }
            Operator::new(b).map_err(|e| FsError::Io(format!("opendal http init: {}", e)))
        }
    }
}

#[derive(Default)]
struct RemoteLruCache {
    max_bytes: usize,
    used_bytes: usize,
    order: VecDeque<(u64, u64)>,
    entries: HashMap<(u64, u64), Bytes>,
}

impl RemoteLruCache {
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
            let Some(evict_key) = self.order.pop_front() else {
                break;
            };
            if let Some(evicted) = self.entries.remove(&evict_key) {
                self.used_bytes = self.used_bytes.saturating_sub(evicted.len());
            }
        }
        self.used_bytes += data.len();
        self.entries.insert(key, data);
        self.order.push_back(key);
    }

    fn remove_blob(&mut self, segment_id: u64) {
        let keys: Vec<(u64, u64)> = self
            .entries
            .keys()
            .copied()
            .filter(|(seg, _)| *seg == segment_id)
            .collect();
        for k in keys {
            if let Some(v) = self.entries.remove(&k) {
                self.used_bytes = self.used_bytes.saturating_sub(v.len());
            }
            self.order.retain(|item| item != &k);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
        self.used_bytes = 0;
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenDalTelemetry {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub remote_puts: u64,
    pub remote_gets: u64,
    pub bytes_fetched: u64,
}

/// Remote object `BlobStore` powered by `Apache OpenDAL` (`ST-009`, `ST-010`, Stage B)
/// with bounded local verified read cache and `OperationId` idempotency (`INV-003`, `INV-024`).
pub struct OpenDalBlobStore {
    cfg: OpenDalConfig,
    op: Operator,
    bridge: RemoteRuntimeBridge,
    cache: Mutex<RemoteLruCache>,
    op_records: Mutex<HashMap<OperationId, PhysicalLocation>>,
    next_blob_id: AtomicU64,
    used_bytes: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    remote_puts: AtomicU64,
    remote_gets: AtomicU64,
    bytes_fetched: AtomicU64,
}

impl OpenDalBlobStore {
    pub fn open(cfg: OpenDalConfig) -> FsResult<Self> {
        let op = build_opendal_operator(&cfg.service)?;
        let bridge = RemoteRuntimeBridge::new()?;
        let max_cache_bytes = cfg.max_cache_bytes;
        Ok(Self {
            cfg,
            op,
            bridge,
            cache: Mutex::new(RemoteLruCache::new(max_cache_bytes)),
            op_records: Mutex::new(HashMap::new()),
            next_blob_id: AtomicU64::new(1),
            used_bytes: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            remote_puts: AtomicU64::new(0),
            remote_gets: AtomicU64::new(0),
            bytes_fetched: AtomicU64::new(0),
        })
    }

    pub fn operator(&self) -> &Operator {
        &self.op
    }

    pub fn bridge(&self) -> &RemoteRuntimeBridge {
        &self.bridge
    }

    pub fn clear_cache(&self) {
        self.cache.lock().clear();
    }

    pub fn telemetry(&self) -> OpenDalTelemetry {
        OpenDalTelemetry {
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            remote_puts: self.remote_puts.load(Ordering::Relaxed),
            remote_gets: self.remote_gets.load(Ordering::Relaxed),
            bytes_fetched: self.bytes_fetched.load(Ordering::Relaxed),
        }
    }

    fn object_key(blob_id: u64) -> String {
        format!("blobs/{:016x}.bin", blob_id)
    }

    fn op_marker_key(op_id: OperationId) -> String {
        format!("ops/{:016x}.json", op_id.0)
    }

    fn is_read_only_service(&self) -> bool {
        matches!(self.cfg.service, OpenDalServiceConfig::Http { .. })
    }

    /// Idempotent remote write keyed by `OperationId` (`INV-024`).
    pub fn write_blob_idempotent(
        &self,
        op_id: OperationId,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        if let Some(existing) = self.query_operation_status(op_id)? {
            return Ok(existing);
        }
        let loc = self.write_blob(blob_id, data, reserve)?;
        let marker = serde_json::to_vec(&loc)
            .map_err(|e| FsError::Io(format!("encode op marker: {}", e)))?;
        let mkey = Self::op_marker_key(op_id);
        self.bridge
            .block_on(self.op.write(&mkey, marker))
            .map_err(|e| FsError::Io(format!("opendal op marker write: {}", e)))?;
        self.op_records.lock().insert(op_id, loc.clone());
        Ok(loc)
    }
}

impl BlobStore for OpenDalBlobStore {
    fn capabilities(&self) -> BackendCapabilities {
        let durable = !matches!(self.cfg.service, OpenDalServiceConfig::Memory);
        BackendCapabilities {
            durable_persistence: durable,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_remote_blob: true,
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
        if self.is_read_only_service() {
            return Err(FsError::CapabilityUnsupported(
                "OpenDAL HTTP backend is read-only".into(),
            ));
        }
        let projected = self.used_bytes.load(Ordering::Relaxed) + data.len() as u64;
        if projected > self.cfg.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }
        let key = Self::object_key(blob_id.0);
        let bytes = Bytes::copy_from_slice(data);
        self.bridge
            .block_on(self.op.write(&key, bytes.clone()))
            .map_err(|e| FsError::Io(format!("opendal write {}: {}", key, e)))?;
        self.remote_puts.fetch_add(1, Ordering::Relaxed);
        self.used_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        let loc = PhysicalLocation {
            segment_id: blob_id.0,
            offset: 0,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc32fast::hash(data),
        };
        self.cache
            .lock()
            .insert((loc.segment_id, loc.location_gen.0), bytes);
        Ok(loc)
    }

    fn sync_staged(&self) -> FsResult<()> {
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let cache_key = (location.segment_id, location.location_gen.0);
        if let Some(hit) = self.cache.lock().get(cache_key) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(hit);
        }
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
        let key = Self::object_key(location.segment_id);
        let buf = self
            .bridge
            .block_on(self.op.read(&key))
            .map_err(|e| {
                if e.kind() == opendal::ErrorKind::NotFound {
                    FsError::NotFound
                } else {
                    FsError::Io(format!("opendal read {}: {}", key, e))
                }
            })?;
        let bytes = buf.to_bytes();
        self.remote_gets.fetch_add(1, Ordering::Relaxed);
        self.bytes_fetched
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        if crc32fast::hash(&bytes) != location.crc32c {
            return Err(FsError::CorruptionDetected(format!(
                "remote blob {} crc32c mismatch",
                location.segment_id
            )));
        }
        self.cache.lock().insert(cache_key, bytes.clone());
        Ok(bytes)
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        if offset >= location.len || len == 0 {
            return Ok(Bytes::new());
        }
        let cache_key = (location.segment_id, location.location_gen.0);
        if let Some(hit) = self.cache.lock().get(cache_key) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            let start = offset as usize;
            let end = start.saturating_add(len).min(hit.len());
            return Ok(hit.slice(start..end));
        }
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
        let key = Self::object_key(location.segment_id);
        let start = location.offset + offset;
        let avail = (location.len - offset).min(len as u64);
        let end = start + avail;
        let buf = self
            .bridge
            .block_on(self.op.read_with(&key).range(start..end))
            .map_err(|e| {
                if e.kind() == opendal::ErrorKind::NotFound {
                    FsError::NotFound
                } else {
                    FsError::Io(format!("opendal read_range {}: {}", key, e))
                }
            })?;
        let bytes = buf.to_bytes();
        self.remote_gets.fetch_add(1, Ordering::Relaxed);
        self.bytes_fetched
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(bytes)
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let key = Self::object_key(location.segment_id);
        let buf = self
            .bridge
            .block_on(self.op.read(&key))
            .map_err(|e| FsError::Io(format!("opendal verify {}: {}", key, e)))?;
        let bytes = buf.to_bytes();
        if bytes.len() as u64 != location.len || crc32fast::hash(&bytes) != location.crc32c {
            return Err(FsError::CorruptionDetected(format!(
                "remote blob {} verify failed",
                location.segment_id
            )));
        }
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        if self.is_read_only_service() {
            return Err(FsError::CapabilityUnsupported(
                "OpenDAL HTTP backend is read-only".into(),
            ));
        }
        self.cache.lock().remove_blob(location.segment_id);
        let key = Self::object_key(location.segment_id);
        self.bridge
            .block_on(self.op.delete(&key))
            .map_err(|e| FsError::Io(format!("opendal delete {}: {}", key, e)))?;
        let prev = self.used_bytes.load(Ordering::Relaxed);
        self.used_bytes
            .store(prev.saturating_sub(location.len), Ordering::Relaxed);
        Ok(())
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let used = self.used_bytes.load(Ordering::Relaxed);
        PoolCapacityStats {
            total_capacity_bytes: self.cfg.reserves.total_capacity_bytes,
            used_bytes: used,
            metadata_reserve_bytes: self.cfg.reserves.metadata_reserve_bytes,
            maintenance_reserve_bytes: self.cfg.reserves.maintenance_reserve_bytes,
            emergency_reserve_bytes: self.cfg.reserves.emergency_reserve_bytes,
        }
    }

    fn query_operation_status(&self, op_id: OperationId) -> FsResult<Option<PhysicalLocation>> {
        if let Some(loc) = self.op_records.lock().get(&op_id).cloned() {
            return Ok(Some(loc));
        }
        let mkey = Self::op_marker_key(op_id);
        match self.bridge.block_on(self.op.read(&mkey)) {
            Ok(buf) => {
                let loc: PhysicalLocation = serde_json::from_slice(&buf.to_bytes())
                    .map_err(|e| FsError::CorruptionDetected(format!("decode op marker: {}", e)))?;
                self.op_records.lock().insert(op_id, loc.clone());
                Ok(Some(loc))
            }
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(FsError::Io(format!("opendal query op {}: {}", mkey, e))),
        }
    }
}
