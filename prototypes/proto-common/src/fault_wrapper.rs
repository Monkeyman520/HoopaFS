use parking_lot::Mutex;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::seams::BlockDevice;
use crate::types::{FsError, FsResult, ReserveClass};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultProfile {
    pub seed: u64,
    pub drop_unfsynced_on_crash: bool,
    pub torn_write_prob: f64,
    pub reorder_window: usize,
    pub enospc_limit_bytes: Option<u64>,
    pub reserve_bytes: u64,
    pub bitflip_prob: f64,
}

impl Default for FaultProfile {
    fn default() -> Self {
        Self {
            seed: 0xFA01_0001,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.0,
            reorder_window: 1,
            enospc_limit_bytes: None,
            reserve_bytes: 0,
            bitflip_prob: 0.0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FaultEvent {
    DroppedUnfsynced { file_id: u64, offset: u64, len: usize },
    TornWrite { file_id: u64, offset: u64, full_len: usize, written_len: usize },
    ReorderedFlush { persisted_indices: Vec<usize>, dropped_indices: Vec<usize> },
    EnospcRejected { file_id: u64, bytes_attempted: usize, reserve: ReserveClass },
    ReserveAllowed { file_id: u64, bytes_written: usize, reserve: ReserveClass },
    BitflipInjected { file_id: u64, offset: u64, bit: u8 },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FaultReceipt {
    pub crashes_simulated: u64,
    pub dropped_unfsynced_writes: u64,
    pub torn_writes_injected: u64,
    pub reordered_crashes: u64,
    pub enospc_rejections: u64,
    pub reserve_writes_allowed: u64,
    pub bitflips_injected: u64,
    pub events: Vec<FaultEvent>,
}

#[derive(Debug, Clone)]
struct PendingWrite {
    file_id: u64,
    offset: u64,
    data: Vec<u8>,
}

struct StorageInner {
    profile: FaultProfile,
    rng: ChaCha8Rng,
    durable_files: BTreeMap<u64, Vec<u8>>,
    staged_writes: Vec<PendingWrite>,
    receipt: FaultReceipt,
}

impl StorageInner {
    fn total_bytes_for_files(files: &BTreeMap<u64, Vec<u8>>, staged: &[PendingWrite]) -> u64 {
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

    fn apply_write_to_durable(files: &mut BTreeMap<u64, Vec<u8>>, file_id: u64, offset: u64, data: &[u8]) {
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
}

/// Reusable deterministic fault-injecting block/file storage wrapper.
pub struct FaultInjectingStorage {
    inner: Mutex<StorageInner>,
}

impl FaultInjectingStorage {
    pub fn new(profile: FaultProfile) -> Self {
        let rng = ChaCha8Rng::seed_from_u64(profile.seed);
        Self {
            inner: Mutex::new(StorageInner {
                profile,
                rng,
                durable_files: BTreeMap::new(),
                staged_writes: Vec::new(),
                receipt: FaultReceipt::default(),
            }),
        }
    }

    pub fn update_profile(&self, profile: FaultProfile) {
        let mut g = self.inner.lock();
        g.profile = profile;
    }

    pub fn durable_bytes_used(&self) -> u64 {
        self.inner.lock().durable_files.values().map(|v| v.len() as u64).sum()
    }

    pub fn total_bytes_used(&self) -> u64 {
        let g = self.inner.lock();
        StorageInner::total_bytes_for_files(&g.durable_files, &g.staged_writes)
    }

    pub fn file_len(&self, file_id: u64) -> usize {
        self.inner.lock().current_view(file_id).len()
    }

    pub fn durable_file_len(&self, file_id: u64) -> usize {
        self.inner.lock().durable_files.get(&file_id).map(|v| v.len()).unwrap_or(0)
    }

    pub fn receipt(&self) -> FaultReceipt {
        self.inner.lock().receipt.clone()
    }

    /// Simulates a sudden power loss according to `FaultProfile`.
    /// - Drops un-fsynced writes (`drop_unfsynced_on_crash`).
    /// - If `reorder_window > 1`, randomly persists a non-prefix subset of staged writes out-of-order.
    /// - If `torn_write_prob > 0.0`, probabilistically writes a truncated prefix of one staged write.
    pub fn simulate_power_loss(&self) {
        let mut g = self.inner.lock();
        g.receipt.crashes_simulated += 1;
        let staged = std::mem::take(&mut g.staged_writes);
        if staged.is_empty() {
            return;
        }

        if !g.profile.drop_unfsynced_on_crash {
            for w in staged {
                StorageInner::apply_write_to_durable(&mut g.durable_files, w.file_id, w.offset, &w.data);
            }
            return;
        }

        let len = staged.len();
        let mut persist_mask = vec![false; len];

        if g.profile.reorder_window > 1 && len >= 2 {
            // Persist a later write while dropping at least one earlier write to simulate reordering.
            let win = g.profile.reorder_window.min(len);
            let start = len - win;
            let mut persisted_indices = Vec::new();
            let mut dropped_indices = Vec::new();
            for idx in start..len {
                if g.rng.gen_bool(0.5) {
                    persist_mask[idx] = true;
                }
            }
            // Guarantee an actual out-of-order pattern when possible.
            if !persist_mask[len - 1] {
                persist_mask[len - 1] = true;
            }
            if persist_mask[start] {
                persist_mask[start] = false;
            }
            for (idx, &p) in persist_mask.iter().enumerate() {
                if p {
                    persisted_indices.push(idx);
                } else {
                    dropped_indices.push(idx);
                }
            }
            g.receipt.reordered_crashes += 1;
            g.receipt.events.push(FaultEvent::ReorderedFlush {
                persisted_indices,
                dropped_indices,
            });
        }

        let torn_prob = g.profile.torn_write_prob.clamp(0.0, 1.0);
        for (idx, w) in staged.into_iter().enumerate() {
            if persist_mask[idx] {
                StorageInner::apply_write_to_durable(&mut g.durable_files, w.file_id, w.offset, &w.data);
                continue;
            }
            if torn_prob > 0.0
                && w.data.len() > 1
                && g.rng.gen_bool(torn_prob)
            {
                let written_len = g.rng.gen_range(1..w.data.len());
                StorageInner::apply_write_to_durable(
                    &mut g.durable_files,
                    w.file_id,
                    w.offset,
                    &w.data[..written_len],
                );
                g.receipt.torn_writes_injected += 1;
                g.receipt.events.push(FaultEvent::TornWrite {
                    file_id: w.file_id,
                    offset: w.offset,
                    full_len: w.data.len(),
                    written_len,
                });
            } else {
                g.receipt.dropped_unfsynced_writes += 1;
                g.receipt.events.push(FaultEvent::DroppedUnfsynced {
                    file_id: w.file_id,
                    offset: w.offset,
                    len: w.data.len(),
                });
            }
        }
    }

    pub fn inject_bitflip(&self, file_id: u64, offset: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        let bit = g.rng.gen_range(0..8);
        let buf = g.durable_files.get_mut(&file_id).ok_or(FsError::NotFound)?;
        let idx = offset as usize;
        if idx >= buf.len() {
            return Err(FsError::InvalidArgument("bitflip offset past EOF".into()));
        }
        buf[idx] ^= 1u8 << bit;
        g.receipt.bitflips_injected += 1;
        g.receipt.events.push(FaultEvent::BitflipInjected {
            file_id,
            offset,
            bit,
        });
        Ok(())
    }

    pub fn delete_file(&self, file_id: u64) {
        let mut g = self.inner.lock();
        g.durable_files.remove(&file_id);
        g.staged_writes.retain(|w| w.file_id != file_id);
    }
}

impl BlockDevice for FaultInjectingStorage {
    fn write_at(&self, file_id: u64, offset: u64, data: &[u8], reserve: ReserveClass) -> FsResult<()> {
        let mut g = self.inner.lock();
        if let Some(limit) = g.profile.enospc_limit_bytes {
            let current_view = g.current_view(file_id);
            let old_len = current_view.len() as u64;
            let new_end = offset + data.len() as u64;
            let growth = new_end.saturating_sub(old_len);
            let used = StorageInner::total_bytes_for_files(&g.durable_files, &g.staged_writes);
            let projected = used + growth;

            match reserve {
                ReserveClass::User if projected > limit => {
                    g.receipt.enospc_rejections += 1;
                    g.receipt.events.push(FaultEvent::EnospcRejected {
                        file_id,
                        bytes_attempted: data.len(),
                        reserve,
                    });
                    return Err(FsError::NoSpace);
                }
                ReserveClass::Metadata | ReserveClass::Maintenance | ReserveClass::Emergency => {
                    if projected > limit + g.profile.reserve_bytes {
                        g.receipt.enospc_rejections += 1;
                        g.receipt.events.push(FaultEvent::EnospcRejected {
                            file_id,
                            bytes_attempted: data.len(),
                            reserve,
                        });
                        return Err(FsError::NoSpace);
                    }
                    if projected > limit {
                        g.receipt.reserve_writes_allowed += 1;
                        g.receipt.events.push(FaultEvent::ReserveAllowed {
                            file_id,
                            bytes_written: data.len(),
                            reserve,
                        });
                    }
                }
                ReserveClass::User => {}
            }
        }

        let mut payload = data.to_vec();
        let bf_prob = g.profile.bitflip_prob.clamp(0.0, 1.0);
        if bf_prob > 0.0
            && !payload.is_empty()
            && g.rng.gen_bool(bf_prob)
        {
            let byte_idx = g.rng.gen_range(0..payload.len());
            let bit = g.rng.gen_range(0..8);
            payload[byte_idx] ^= 1u8 << bit;
            g.receipt.bitflips_injected += 1;
            g.receipt.events.push(FaultEvent::BitflipInjected {
                file_id,
                offset: offset + byte_idx as u64,
                bit,
            });
        }

        g.staged_writes.push(PendingWrite {
            file_id,
            offset,
            data: payload,
        });
        Ok(())
    }

    fn read_at(&self, file_id: u64, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let g = self.inner.lock();
        let buf = g.current_view(file_id);
        let start = offset as usize;
        if start >= buf.len() {
            return Ok(Vec::new());
        }
        let end = (start + len).min(buf.len());
        Ok(buf[start..end].to_vec())
    }

    fn sync_file(&self, file_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        let mut remaining = Vec::new();
        let staged = std::mem::take(&mut g.staged_writes);
        for w in staged {
            if w.file_id == file_id {
                StorageInner::apply_write_to_durable(&mut g.durable_files, w.file_id, w.offset, &w.data);
            } else {
                remaining.push(w);
            }
        }
        g.staged_writes = remaining;
        Ok(())
    }

    fn sync_all(&self) -> FsResult<()> {
        let mut g = self.inner.lock();
        let staged = std::mem::take(&mut g.staged_writes);
        for w in staged {
            StorageInner::apply_write_to_durable(&mut g.durable_files, w.file_id, w.offset, &w.data);
        }
        Ok(())
    }

    fn truncate(&self, file_id: u64, len: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        // Flush prior writes on this file before truncating, or discard trailing staged bytes.
        let mut remaining = Vec::new();
        let staged = std::mem::take(&mut g.staged_writes);
        for w in staged {
            if w.file_id == file_id {
                StorageInner::apply_write_to_durable(&mut g.durable_files, w.file_id, w.offset, &w.data);
            } else {
                remaining.push(w);
            }
        }
        g.staged_writes = remaining;
        let buf = g.durable_files.entry(file_id).or_default();
        buf.resize(len as usize, 0);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_wrapper_deterministic_power_loss_and_torn_write() {
        let profile = FaultProfile {
            seed: 12345,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 1.0,
            reorder_window: 1,
            enospc_limit_bytes: None,
            reserve_bytes: 0,
            bitflip_prob: 0.0,
        };
        let dev = FaultInjectingStorage::new(profile);
        dev.write_at(1, 0, b"durable", ReserveClass::User).unwrap();
        dev.sync_file(1).unwrap();
        dev.write_at(1, 7, b"unflushed-long-payload", ReserveClass::User).unwrap();
        dev.simulate_power_loss();

        let receipt = dev.receipt();
        assert_eq!(receipt.crashes_simulated, 1);
        assert_eq!(receipt.torn_writes_injected, 1);
        let after = dev.read_at(1, 0, 64).unwrap();
        assert!(after.starts_with(b"durable"));
        assert!(after.len() > 7 && after.len() < 7 + "unflushed-long-payload".len());
    }

    #[test]
    fn fault_wrapper_drops_unfsynced_and_reorders() {
        let profile = FaultProfile {
            seed: 99,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.0,
            reorder_window: 3,
            enospc_limit_bytes: None,
            reserve_bytes: 0,
            bitflip_prob: 0.0,
        };
        let dev = FaultInjectingStorage::new(profile);
        dev.write_at(1, 0, b"AAAA", ReserveClass::User).unwrap();
        dev.write_at(2, 0, b"BBBB", ReserveClass::User).unwrap();
        dev.write_at(3, 0, b"CCCC", ReserveClass::User).unwrap();
        dev.simulate_power_loss();

        let receipt = dev.receipt();
        assert_eq!(receipt.reordered_crashes, 1);
        assert!(receipt.dropped_unfsynced_writes >= 1);
        // Latest write (file 3) persisted while earliest (file 1) was dropped.
        assert_eq!(dev.read_at(1, 0, 16).unwrap(), b"");
        assert_eq!(dev.read_at(3, 0, 16).unwrap(), b"CCCC");
    }

    #[test]
    fn fault_wrapper_enospc_and_reserve_bypass() {
        let profile = FaultProfile {
            seed: 7,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.0,
            reorder_window: 1,
            enospc_limit_bytes: Some(100),
            reserve_bytes: 50,
            bitflip_prob: 0.0,
        };
        let dev = FaultInjectingStorage::new(profile);
        dev.write_at(1, 0, &[1u8; 90], ReserveClass::User).unwrap();
        let err = dev.write_at(2, 0, &[2u8; 20], ReserveClass::User).unwrap_err();
        assert_eq!(err, FsError::NoSpace);

        // Maintenance/Metadata reserve writes succeed up to 150 bytes total.
        dev.write_at(3, 0, &[3u8; 30], ReserveClass::Maintenance).unwrap();
        let over = dev.write_at(4, 0, &[4u8; 40], ReserveClass::Emergency).unwrap_err();
        assert_eq!(over, FsError::NoSpace);

        let receipt = dev.receipt();
        assert_eq!(receipt.enospc_rejections, 2);
        assert_eq!(receipt.reserve_writes_allowed, 1);
    }

    #[test]
    fn fault_wrapper_silent_bitflip() {
        let dev = FaultInjectingStorage::new(FaultProfile::default());
        dev.write_at(1, 0, b"hello world", ReserveClass::User).unwrap();
        dev.sync_all().unwrap();
        dev.inject_bitflip(1, 4).unwrap();
        let data = dev.read_at(1, 0, 11).unwrap();
        assert_ne!(&data, b"hello world");
        assert_eq!(dev.receipt().bitflips_injected, 1);
    }
}
