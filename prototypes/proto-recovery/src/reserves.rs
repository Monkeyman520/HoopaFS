use parking_lot::Mutex;
use proto_common::{
    BlockDevice, FaultInjectingStorage, FaultProfile, FsError, FsResult, ReserveClass,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetaRecord {
    file_id: u64,
    len: u64,
    crc32c: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveVerifyResult {
    pub user_enospc_triggered: bool,
    pub delete_succeeded_under_enospc: bool,
    pub gc_metadata_succeeded_under_enospc: bool,
    pub recovery_succeeded_under_enospc: bool,
}

/// Models Pool Physical Reserves (`Metadata`, `Maintenance`, `Emergency`) atop `FaultInjectingStorage` (`INV-028`).
pub struct ReservePoolStore {
    dev: FaultInjectingStorage,
    meta_file_id: u64,
    next_file_id: Mutex<u64>,
    live_files: Mutex<BTreeMap<u64, MetaRecord>>,
}

impl ReservePoolStore {
    pub fn new(user_limit_bytes: u64, reserve_bytes: u64, seed: u64) -> Self {
        let profile = FaultProfile {
            seed,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.0,
            reorder_window: 1,
            enospc_limit_bytes: Some(user_limit_bytes),
            reserve_bytes,
            bitflip_prob: 0.0,
        };
        Self {
            dev: FaultInjectingStorage::new(profile),
            meta_file_id: 999_999,
            next_file_id: Mutex::new(1),
            live_files: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn dev(&self) -> &FaultInjectingStorage {
        &self.dev
    }

    /// Writes user data Data-First, Metadata-Second (`INV-003`).
    pub fn put_user_file(&self, data: &[u8]) -> FsResult<u64> {
        let fid = {
            let mut n = self.next_file_id.lock();
            let id = *n;
            *n += 1;
            id
        };
        // 1. Data-First with ReserveClass::User
        self.dev.write_at(fid, 0, data, ReserveClass::User)?;
        self.dev.sync_file(fid)?;

        // 2. Metadata-Second using Metadata reserve
        let crc = crc32fast::hash(data);
        let mut meta = self.live_files.lock();
        meta.insert(
            fid,
            MetaRecord {
                file_id: fid,
                len: data.len() as u64,
                crc32c: crc,
            },
        );
        self.persist_meta_locked(&meta, ReserveClass::Metadata)?;
        Ok(fid)
    }

    /// Delete + GC metadata checkpoint using Maintenance/Emergency reserve even when User space is at ENOSPC (`INV-028`).
    pub fn delete_and_gc_under_enospc(&self, fid: u64) -> FsResult<()> {
        let mut meta = self.live_files.lock();
        if meta.remove(&fid).is_none() {
            return Err(FsError::NotFound);
        }
        self.persist_meta_locked(&meta, ReserveClass::Maintenance)?;
        self.dev.delete_file(fid);
        Ok(())
    }

    pub fn emergency_recovery_checkpoint(&self) -> FsResult<usize> {
        self.dev.simulate_power_loss();
        let meta = self.live_files.lock();
        let mut valid_count = 0usize;
        for (&fid, rec) in meta.iter() {
            let bytes = self.dev.read_at(fid, 0, rec.len as usize)?;
            if bytes.len() as u64 == rec.len && crc32fast::hash(&bytes) == rec.crc32c {
                valid_count += 1;
            }
        }
        // Write emergency recovery marker using Emergency reserve
        let marker = format!("RECOVERED:{valid_count}").into_bytes();
        self.dev
            .write_at(self.meta_file_id + 1, 0, &marker, ReserveClass::Emergency)?;
        self.dev.sync_file(self.meta_file_id + 1)?;
        Ok(valid_count)
    }

    fn persist_meta_locked(
        &self,
        meta: &BTreeMap<u64, MetaRecord>,
        reserve: ReserveClass,
    ) -> FsResult<()> {
        let encoded = serde_json::to_vec(meta).map_err(|e| FsError::Io(e.to_string()))?;
        self.dev
            .write_at(self.meta_file_id, 0, &encoded, reserve)?;
        self.dev.sync_file(self.meta_file_id)?;
        Ok(())
    }
}

pub fn run_enospc_reserve_verification(seed: u64) -> ReserveVerifyResult {
    let pool = ReservePoolStore::new(4096, 2048, seed);
    let mut fids = Vec::new();
    let mut user_enospc_triggered = false;

    for _ in 0..10 {
        match pool.put_user_file(&[0x42u8; 1024]) {
            Ok(fid) => fids.push(fid),
            Err(FsError::NoSpace) => {
                user_enospc_triggered = true;
                break;
            }
            Err(_) => break,
        }
    }

    let delete_ok = fids
        .first()
        .map(|&id| pool.delete_and_gc_under_enospc(id).is_ok())
        .unwrap_or(false);
    let gc_meta_ok = pool.dev().receipt().reserve_writes_allowed > 0 || delete_ok;
    let rec_ok = pool.emergency_recovery_checkpoint().is_ok();

    ReserveVerifyResult {
        user_enospc_triggered,
        delete_succeeded_under_enospc: delete_ok,
        gc_metadata_succeeded_under_enospc: gc_meta_ok,
        recovery_succeeded_under_enospc: rec_ok,
    }
}
