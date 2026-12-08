use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, DurabilityDevice, FsError, FsResult, OperationId,
    PhysicalLocation, PoolCapacityStats, PoolReservesConfig, ReserveClass,
};
use parking_lot::Mutex;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultProfile {
    pub seed: u64,
    pub drop_unfsynced_on_crash: bool,
    pub torn_write_prob: f64,
    pub reorder_window: usize,
    pub bit_flip_prob: f64,
    pub drop_commit_ack_prob: f64,
    pub reserves: Option<PoolReservesConfig>,
}

impl Default for FaultProfile {
    fn default() -> Self {
        Self {
            seed: 20261207,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.0,
            reorder_window: 0,
            bit_flip_prob: 0.0,
            drop_commit_ack_prob: 0.0,
            reserves: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FaultReceipt {
    pub crashes_simulated: u64,
    pub dropped_writes: u64,
    pub reordered_writes: u64,
    pub torn_writes: u64,
    pub enospc_rejections: u64,
    pub bit_flips_injected: u64,
    pub dropped_commit_acks: u64,
}

#[derive(Debug, Clone)]
struct PendingWrite {
    file_id: u64,
    offset: u64,
    data: Vec<u8>,
}

struct DeviceInner {
    profile: FaultProfile,
    rng: ChaCha8Rng,
    durable_files: BTreeMap<u64, Vec<u8>>,
    staged_writes: Vec<PendingWrite>,
    receipt: FaultReceipt,
}

impl DeviceInner {
    fn total_bytes(files: &BTreeMap<u64, Vec<u8>>, staged: &[PendingWrite]) -> u64 {
        let mut sizes: BTreeMap<u64, u64> = files
            .iter()
            .map(|(&id, buf)| (id, buf.len() as u64))
            .collect();
        for w in staged {
            let end = w.offset + w.data.len() as u64;
            let entry = sizes.entry(w.file_id).or_insert(0);
            if end > *entry {
                *entry = end;
            }
        }
        sizes.values().sum()
    }

    fn apply_write(files: &mut BTreeMap<u64, Vec<u8>>, file_id: u64, offset: u64, data: &[u8]) {
        let buf = files.entry(file_id).or_default();
        let end = offset as usize + data.len();
        if buf.len() < end {
            buf.resize(end, 0);
        }
        buf[offset as usize..end].copy_from_slice(data);
    }

    fn current_view(&self, file_id: u64) -> Vec<u8> {
        let mut buf = self.durable_files.get(&file_id).cloned().unwrap_or_default();
        for w in &self.staged_writes {
            if w.file_id == file_id {
                let end = w.offset as usize + w.data.len();
                if buf.len() < end {
                    buf.resize(end, 0);
                }
                buf[w.offset as usize..end].copy_from_slice(&w.data);
            }
        }
        buf
    }

    fn check_reserve_space(&mut self, projected_total: u64, reserve: ReserveClass) -> FsResult<()> {
        if let Some(cfg) = self.profile.reserves {
            if projected_total > cfg.limit_for(reserve) {
                self.receipt.enospc_rejections += 1;
                return Err(FsError::NoSpace);
            }
        }
        Ok(())
    }
}

/// Deterministic seeded fault-injecting storage device (INV-003/010/020/024/028).
pub struct FaultInjectingDevice {
    inner: Mutex<DeviceInner>,
}

impl FaultInjectingDevice {
    pub fn new(profile: FaultProfile) -> Self {
        let rng = ChaCha8Rng::seed_from_u64(profile.seed);
        Self {
            inner: Mutex::new(DeviceInner {
                profile,
                rng,
                durable_files: BTreeMap::new(),
                staged_writes: Vec::new(),
                receipt: FaultReceipt::default(),
            }),
        }
    }

    pub fn update_profile(&self, profile: FaultProfile) {
        self.inner.lock().profile = profile;
    }

    pub fn receipt(&self) -> FaultReceipt {
        self.inner.lock().receipt.clone()
    }

    pub fn total_bytes_used(&self) -> u64 {
        let g = self.inner.lock();
        DeviceInner::total_bytes(&g.durable_files, &g.staged_writes)
    }

    pub fn durable_bytes_used(&self) -> u64 {
        self.inner
            .lock()
            .durable_files
            .values()
            .map(|v| v.len() as u64)
            .sum()
    }

    pub fn maybe_drop_commit_ack(&self) -> bool {
        let mut g = self.inner.lock();
        let prob = g.profile.drop_commit_ack_prob;
        if prob > 0.0 && g.rng.gen_bool(prob.clamp(0.0, 1.0)) {
            g.receipt.dropped_commit_acks += 1;
            true
        } else {
            false
        }
    }

    pub fn inject_bit_flip(&self, file_id: u64, offset: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        let buf = g.durable_files.get_mut(&file_id).ok_or(FsError::NotFound)?;
        let idx = offset as usize;
        if idx >= buf.len() {
            return Err(FsError::InvalidArgument(
                "bit-flip offset past end of durable file".into(),
            ));
        }
        buf[idx] ^= 0x01;
        g.receipt.bit_flips_injected += 1;
        Ok(())
    }

    pub fn simulate_power_loss(&self) {
        let mut g = self.inner.lock();
        g.receipt.crashes_simulated += 1;
        let staged = std::mem::take(&mut g.staged_writes);
        if staged.is_empty() {
            return;
        }
        if !g.profile.drop_unfsynced_on_crash {
            for w in staged {
                DeviceInner::apply_write(&mut g.durable_files, w.file_id, w.offset, &w.data);
            }
            return;
        }

        let len = staged.len();
        let mut persist_mask = vec![false; len];

        if g.profile.reorder_window > 1 && len >= 2 {
            let win = g.profile.reorder_window.min(len);
            let start = len - win;
            for flag in &mut persist_mask[start..len] {
                if g.rng.gen_bool(0.5) {
                    *flag = true;
                }
            }
            if !persist_mask[len - 1] {
                persist_mask[len - 1] = true;
            }
            if persist_mask[start] {
                persist_mask[start] = false;
            }
            let mut reordered = 0u64;
            for &flag in &persist_mask[start..len] {
                if flag {
                    reordered += 1;
                }
            }
            g.receipt.reordered_writes += reordered;
        }

        for (idx, w) in staged.into_iter().enumerate() {
            let torn_prob = g.profile.torn_write_prob.clamp(0.0, 1.0);
            if persist_mask[idx] {
                DeviceInner::apply_write(&mut g.durable_files, w.file_id, w.offset, &w.data);
            } else if torn_prob > 0.0
                && w.data.len() > 1
                && g.rng.gen_bool(torn_prob)
            {
                let cut = g.rng.gen_range(1..w.data.len());
                DeviceInner::apply_write(
                    &mut g.durable_files,
                    w.file_id,
                    w.offset,
                    &w.data[..cut],
                );
                g.receipt.torn_writes += 1;
            } else {
                g.receipt.dropped_writes += 1;
            }
        }
    }
}

impl DurabilityDevice for FaultInjectingDevice {
    fn write_at(
        &self,
        file_id: u64,
        offset: u64,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<()> {
        let mut g = self.inner.lock();
        let cur_file_len = g.current_view(file_id).len() as u64;
        let new_file_len = cur_file_len.max(offset + data.len() as u64);
        let delta = new_file_len.saturating_sub(cur_file_len);
        let projected = DeviceInner::total_bytes(&g.durable_files, &g.staged_writes) + delta;
        g.check_reserve_space(projected, reserve)?;

        let flip_prob = g.profile.bit_flip_prob.clamp(0.0, 1.0);
        if flip_prob > 0.0 && !data.is_empty() && g.rng.gen_bool(flip_prob) {
            let mut corrupted = data.to_vec();
            let idx = g.rng.gen_range(0..corrupted.len());
            corrupted[idx] ^= 0x80;
            g.receipt.bit_flips_injected += 1;
            g.staged_writes.push(PendingWrite {
                file_id,
                offset,
                data: corrupted,
            });
            return Ok(());
        }

        g.staged_writes.push(PendingWrite {
            file_id,
            offset,
            data: data.to_vec(),
        });
        Ok(())
    }

    fn append(&self, file_id: u64, data: &[u8], reserve: ReserveClass) -> FsResult<u64> {
        let mut g = self.inner.lock();
        let offset = g.current_view(file_id).len() as u64;
        let projected =
            DeviceInner::total_bytes(&g.durable_files, &g.staged_writes) + data.len() as u64;
        g.check_reserve_space(projected, reserve)?;
        g.staged_writes.push(PendingWrite {
            file_id,
            offset,
            data: data.to_vec(),
        });
        Ok(offset)
    }

    fn read_at(&self, file_id: u64, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let g = self.inner.lock();
        if !g.durable_files.contains_key(&file_id)
            && !g.staged_writes.iter().any(|w| w.file_id == file_id)
        {
            return Err(FsError::NotFound);
        }
        let view = g.current_view(file_id);
        let start = offset as usize;
        if start >= view.len() {
            return Ok(Vec::new());
        }
        let end = (start + len).min(view.len());
        Ok(view[start..end].to_vec())
    }

    fn sync_data(&self, file_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        let mut remaining = Vec::new();
        let staged = std::mem::take(&mut g.staged_writes);
        let mut synced = Vec::new();
        for w in staged {
            if w.file_id == file_id {
                synced.push(w);
            } else {
                remaining.push(w);
            }
        }
        g.staged_writes = remaining;
        for w in synced {
            DeviceInner::apply_write(&mut g.durable_files, w.file_id, w.offset, &w.data);
        }
        Ok(())
    }

    fn sync_all(&self) -> FsResult<()> {
        let mut g = self.inner.lock();
        let staged = std::mem::take(&mut g.staged_writes);
        for w in staged {
            DeviceInner::apply_write(&mut g.durable_files, w.file_id, w.offset, &w.data);
        }
        Ok(())
    }

    fn file_len(&self, file_id: u64) -> FsResult<u64> {
        let g = self.inner.lock();
        if !g.durable_files.contains_key(&file_id)
            && !g.staged_writes.iter().any(|w| w.file_id == file_id)
        {
            return Err(FsError::NotFound);
        }
        Ok(g.current_view(file_id).len() as u64)
    }

    fn remove_file(&self, file_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.durable_files.remove(&file_id);
        g.staged_writes.retain(|w| w.file_id != file_id);
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteFaultProfile {
    pub seed: u64,
    pub latency_ms_min: u64,
    pub latency_ms_max: u64,
    pub transient_fail_prob: f64,
    pub unknown_outcome_prob: f64,
}

impl Default for RemoteFaultProfile {
    fn default() -> Self {
        Self {
            seed: 20261208,
            latency_ms_min: 10,
            latency_ms_max: 25,
            transient_fail_prob: 0.0,
            unknown_outcome_prob: 0.0,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RemoteFaultReceipt {
    pub latency_injections: u64,
    pub transient_failures: u64,
    pub unknown_outcomes: u64,
    pub idempotent_hits: u64,
}

struct RemoteFaultState {
    profile: RemoteFaultProfile,
    rng: ChaCha8Rng,
    receipt: RemoteFaultReceipt,
    op_log: HashMap<OperationId, PhysicalLocation>,
}

/// Remote-like fault injection wrapper for `OpenDalBlobStore` / any `BlobStore` (`INV-024`, `Group H`).
/// Simulates 10–100 ms network latency, transient failures, and `UnknownOutcome` after write.
pub struct FaultInjectionRemoteWrapper<B: BlobStore> {
    inner: Arc<B>,
    state: Mutex<RemoteFaultState>,
}

impl<B: BlobStore> FaultInjectionRemoteWrapper<B> {
    pub fn new(inner: Arc<B>, profile: RemoteFaultProfile) -> Self {
        let rng = ChaCha8Rng::seed_from_u64(profile.seed);
        Self {
            inner,
            state: Mutex::new(RemoteFaultState {
                profile,
                rng,
                receipt: RemoteFaultReceipt::default(),
                op_log: HashMap::new(),
            }),
        }
    }

    pub fn update_profile(&self, profile: RemoteFaultProfile) {
        self.state.lock().profile = profile;
    }

    pub fn receipt(&self) -> RemoteFaultReceipt {
        self.state.lock().receipt.clone()
    }

    fn inject_latency_and_transient(&self) -> FsResult<()> {
        let (delay_ms, fail) = {
            let mut g = self.state.lock();
            let lo = g.profile.latency_ms_min;
            let hi = g.profile.latency_ms_max.max(lo);
            let delay = if hi > 0 {
                g.rng.gen_range(lo..=hi)
            } else {
                0
            };
            if delay > 0 {
                g.receipt.latency_injections += 1;
            }
            let p = g.profile.transient_fail_prob.clamp(0.0, 1.0);
            let fail = p > 0.0 && g.rng.gen_bool(p);
            if fail {
                g.receipt.transient_failures += 1;
            }
            (delay, fail)
        };
        if delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(delay_ms));
        }
        if fail {
            return Err(FsError::Io("injected remote transient network error".into()));
        }
        Ok(())
    }

    /// Writes a blob under `OperationId`, optionally returning `FsError::UnknownOutcome(op_id)` AFTER
    /// the remote write succeeded so caller retry queries status idempotently (`INV-024`).
    pub fn write_blob_with_op(
        &self,
        op_id: OperationId,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        self.inject_latency_and_transient()?;
        if let Some(loc) = self.query_operation_status(op_id)? {
            self.state.lock().receipt.idempotent_hits += 1;
            return Ok(loc);
        }
        let loc = self.inner.write_blob(blob_id, data, reserve)?;
        let trigger_unknown = {
            let mut g = self.state.lock();
            g.op_log.insert(op_id, loc.clone());
            let p = g.profile.unknown_outcome_prob.clamp(0.0, 1.0);
            if p > 0.0 && g.rng.gen_bool(p) {
                g.receipt.unknown_outcomes += 1;
                true
            } else {
                false
            }
        };
        if trigger_unknown {
            return Err(FsError::UnknownOutcome(op_id));
        }
        Ok(loc)
    }
}

impl<B: BlobStore> BlobStore for FaultInjectionRemoteWrapper<B> {
    fn capabilities(&self) -> BackendCapabilities {
        self.inner.capabilities()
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
        self.inject_latency_and_transient()?;
        self.inner.write_blob(blob_id, data, reserve)
    }

    fn sync_staged(&self) -> FsResult<()> {
        self.inject_latency_and_transient()?;
        self.inner.sync_staged()
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        self.inject_latency_and_transient()?;
        self.inner.read_blob(location)
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        self.inject_latency_and_transient()?;
        self.inner.read_blob_range(location, offset, len)
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        self.inject_latency_and_transient()?;
        self.inner.verify_blob(location)
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        self.inner.delete_blob(location)
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        self.inner.capacity_stats()
    }

    fn query_operation_status(&self, op_id: OperationId) -> FsResult<Option<PhysicalLocation>> {
        if let Some(loc) = self.state.lock().op_log.get(&op_id).cloned() {
            return Ok(Some(loc));
        }
        self.inner.query_operation_status(op_id)
    }
}
