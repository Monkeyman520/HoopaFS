use proto_common::{
    BlobId, BlockDevice, BranchId, FaultInjectingStorage, FaultProfile, FsError, LocationGen,
    PhysicalLocation, ReserveClass,
};
use proto_layout::{ObjectIndex, PinGuard};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use crate::gc::{BlobGcRegistry, BlobLifecycleState};
use crate::reserves::run_enospc_reserve_verification;
use crate::rollback::BranchHandleRegistry;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CampaignSummary {
    pub seed: u64,
    pub crash_iterations: usize,
    pub data_first_violations: usize,
    pub orphan_blobs_cleaned: usize,
    pub silent_corruptions_injected: usize,
    pub silent_corruptions_detected: usize,
    pub gc_resurrection_attempts_blocked: usize,
    pub gc_reachable_loss_count: usize,
    pub compaction_pin_violations: usize,
    pub enospc_user_rejected: bool,
    pub enospc_reserve_forward_progress: bool,
    pub same_epoch_unlinked_handle_ok: bool,
    pub rollback_estale_enforced: bool,
    pub dirty_buffers_discarded: bool,
    pub invalidation_hooks_fired: usize,
}

/// Runs deterministic seeded fault-injection campaigns across:
/// 1. Data-First, Metadata-Second crash recovery (power-loss drop, torn write, reorder)
/// 2. Silent bit-flip detection
/// 3. 5-state GC mutual exclusion & zero resurrection
/// 4. Pack Compaction ReaderPin safety
/// 5. ENOSPC Pool Physical Reserves
/// 6. Rollback BranchEpoch ESTALE revocation & same-epoch open-unlinked handles
pub fn run_fault_campaigns(seed: u64, crash_iterations: usize) -> CampaignSummary {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut data_first_violations = 0usize;
    let mut orphan_blobs_cleaned = 0usize;
    let mut silent_corruptions_injected = 0usize;
    let mut silent_corruptions_detected = 0usize;

    // Campaign 1: Data-First, Metadata-Second across power-loss drops, torn writes & reordered flushes
    for iter in 0..crash_iterations {
        let profile = FaultProfile {
            seed: seed.wrapping_add(iter as u64),
            drop_unfsynced_on_crash: true,
            torn_write_prob: if iter % 3 == 0 { 0.4 } else { 0.0 },
            reorder_window: if iter % 2 == 0 { 3 } else { 1 },
            enospc_limit_bytes: None,
            reserve_bytes: 0,
            bitflip_prob: 0.0,
        };
        let dev = FaultInjectingStorage::new(profile);
        let meta_fid = 1_000_000u64;

        // Commit file 1 durably Data-First, Metadata-Second
        let payload1 = format!("durable-blob-iter-{iter}-{}", rng.gen::<u64>()).into_bytes();
        let crc1 = crc32fast::hash(&payload1);
        dev.write_at(1, 0, &payload1, ReserveClass::User).unwrap();
        dev.sync_file(1).unwrap();
        let committed_meta = serde_json::to_vec(&(1u64, payload1.len() as u64, crc1)).unwrap();
        dev.write_at(meta_fid, 0, &committed_meta, ReserveClass::Metadata).unwrap();
        dev.sync_file(meta_fid).unwrap();

        // Start file 2 (Data written, optionally synced or not, metadata NOT committed before crash!)
        let payload2 = format!("inflight-blob-iter-{iter}").into_bytes();
        dev.write_at(2, 0, &payload2, ReserveClass::User).unwrap();
        if iter % 4 == 0 {
            dev.sync_file(2).unwrap(); // orphan staged blob on disk
        }
        // Simulate crash before metadata commits file 2
        dev.simulate_power_loss();

        // Recovery: read durable metadata, verify every referenced blob matches length & CRC32C
        let meta_bytes = dev.read_at(meta_fid, 0, 4096).unwrap();
        let (ref_fid, ref_len, ref_crc): (u64, u64, u32) =
            serde_json::from_slice(&meta_bytes).unwrap();
        let recovered_blob = dev.read_at(ref_fid, 0, ref_len as usize).unwrap();
        if recovered_blob.len() as u64 != ref_len || crc32fast::hash(&recovered_blob) != ref_crc {
            data_first_violations += 1;
        }
        // Clean up any orphan unreferenced file 2
        if dev.durable_file_len(2) > 0 {
            dev.delete_file(2);
            orphan_blobs_cleaned += 1;
        }
    }

    // Campaign 2: Silent bit-flip detection across 32 committed blobs
    {
        let dev = FaultInjectingStorage::new(FaultProfile {
            seed: seed + 999,
            ..Default::default()
        });
        let mut expected_crcs: BTreeMap<u64, (usize, u32)> = BTreeMap::new();
        for fid in 1..=32u64 {
            let data = vec![(fid & 0xff) as u8; 512];
            expected_crcs.insert(fid, (data.len(), crc32fast::hash(&data)));
            dev.write_at(fid, 0, &data, ReserveClass::User).unwrap();
            dev.sync_file(fid).unwrap();
        }
        for fid in (1..=32u64).step_by(2) {
            dev.inject_bitflip(fid, (fid * 7) % 512).unwrap();
            silent_corruptions_injected += 1;
        }
        for (&fid, &(len, exp_crc)) in &expected_crcs {
            let got = dev.read_at(fid, 0, len).unwrap();
            if crc32fast::hash(&got) != exp_crc {
                silent_corruptions_detected += 1;
            }
        }
    }

    // Campaign 3: 5-state GC mutual exclusion & zero resurrection + Compaction ReaderPin
    let index = Arc::new(ObjectIndex::new());
    let gc = BlobGcRegistry::new(Arc::clone(&index));
    let mut gc_resurrection_attempts_blocked = 0usize;
    let mut gc_reachable_loss_count = 0usize;
    let mut compaction_pin_violations = 0usize;

    let mut roots = HashSet::new();
    for i in 1..=20u64 {
        let bid = BlobId(i);
        let loc = PhysicalLocation {
            segment_id: if i <= 10 { 1 } else { 2 },
            offset: i * 64,
            len: 64,
            location_gen: LocationGen(1),
            crc32c: i as u32,
        };
        gc.stage(bid, loc).unwrap();
        gc.publish(bid).unwrap();
        if i <= 10 {
            roots.insert(bid); // blobs 1..=10 reachable via authoritative root
        } else {
            gc.release_ref(bid).unwrap(); // blobs 11..=20 -> Retired
        }
    }
    // Blob 1..=10 also release direct handle ref but remain in authoritative roots!
    for i in 1..=10u64 {
        gc.release_ref(BlobId(i)).unwrap();
    }

    // Acquire ReaderPin on segment 2 while sweeping -> blobs 11..=20 MUST NOT enter Reclaimable yet!
    let pin = PinGuard::acquire(&index, 2, LocationGen(1)).unwrap();
    let swept_with_pin = gc.sweep_to_reclaimable(&roots);
    if !swept_with_pin.is_empty() {
        compaction_pin_violations += 1;
    }
    drop(pin);

    // Sweep after pin release -> only blobs 11..=20 become Reclaimable; 1..=10 stay protected!
    let swept = gc.sweep_to_reclaimable(&roots);
    assert_eq!(swept.len(), 10);
    for i in 1..=10u64 {
        if gc.state_of(BlobId(i)) == Some(BlobLifecycleState::Reclaimable)
            || gc.is_physically_deleted(BlobId(i))
        {
            gc_reachable_loss_count += 1;
        }
    }
    for i in 11..=20u64 {
        if gc.try_acquire_ref(BlobId(i)).is_err() {
            gc_resurrection_attempts_blocked += 1;
        }
        assert!(gc.physical_delete_idempotent(BlobId(i)).unwrap());
        // Second call is idempotent no-op
        assert!(!gc.physical_delete_idempotent(BlobId(i)).unwrap());
        if gc.publish(BlobId(i)).is_err() {
            gc_resurrection_attempts_blocked += 1;
        }
    }

    // Campaign 4: ENOSPC reserves
    let resv = run_enospc_reserve_verification(seed + 55);

    // Campaign 5: Rollback Epoch ESTALE + dirty buffer discard + same-epoch open-unlinked (INV-008 & INV-029)
    let reg = BranchHandleRegistry::new(BranchId(0));
    let hooks_fired = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hooks_c = Arc::clone(&hooks_fired);
    reg.register_invalidation_hook(move |_ev| {
        hooks_c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    });

    let h_keep = reg.create_and_open(BranchId(0), "keep.txt", b"v1-keep").unwrap();
    reg.flush_handle(&h_keep).unwrap();
    reg.snapshot(BranchId(0), 1).unwrap();

    // Unlink within same epoch -> open handle MUST still read & write (INV-008)
    let h_unlinked = reg.create_and_open(BranchId(0), "temp.txt", b"temp-v1").unwrap();
    reg.unlink(BranchId(0), "temp.txt").unwrap();
    reg.write_handle(&h_unlinked, b"temp-v2").unwrap();
    let same_epoch_unlinked_ok = reg.read_handle(&h_unlinked).unwrap() == b"temp-v2";

    // Write dirty buffer on h_keep, then Rollback to snapshot 1!
    reg.write_handle(&h_keep, b"dirty-uncommitted").unwrap();
    assert_eq!(reg.dirty_buffer_count(BranchId(0)), 2);

    let new_epoch = reg.rollback_branch(BranchId(0), 1).unwrap();
    assert_eq!(new_epoch.0, 2);
    let dirty_buffers_discarded = reg.dirty_buffer_count(BranchId(0)) == 0;

    let rollback_estale_enforced = reg.read_handle(&h_keep) == Err(FsError::StaleEpoch)
        && reg.write_handle(&h_keep, b"stale") == Err(FsError::StaleEpoch)
        && reg.flush_handle(&h_keep) == Err(FsError::StaleEpoch)
        && reg.read_handle(&h_unlinked) == Err(FsError::StaleEpoch);

    CampaignSummary {
        seed,
        crash_iterations,
        data_first_violations,
        orphan_blobs_cleaned,
        silent_corruptions_injected,
        silent_corruptions_detected,
        gc_resurrection_attempts_blocked,
        gc_reachable_loss_count,
        compaction_pin_violations,
        enospc_user_rejected: resv.user_enospc_triggered,
        enospc_reserve_forward_progress: resv.delete_succeeded_under_enospc
            && resv.gc_metadata_succeeded_under_enospc
            && resv.recovery_succeeded_under_enospc,
        same_epoch_unlinked_handle_ok: same_epoch_unlinked_ok,
        rollback_estale_enforced,
        dirty_buffers_discarded,
        invalidation_hooks_fired: hooks_fired.load(std::sync::atomic::Ordering::Relaxed),
    }
}
