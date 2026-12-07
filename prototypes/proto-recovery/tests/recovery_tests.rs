use proto_common::{BlobId, LocationGen, PhysicalAllocator, PhysicalLocation};
use proto_layout::ObjectIndex;
use proto_recovery::gc::{BlobGcRegistry, BlobLifecycleState};
use proto_recovery::run_fault_campaigns;
use std::collections::HashSet;
use std::sync::Arc;

#[test]
fn seeded_fault_campaigns_satisfy_all_recovery_and_gc_invariants() {
    let summary = run_fault_campaigns(0xFA01_2026, 200);
    assert_eq!(summary.data_first_violations, 0);
    assert!(summary.orphan_blobs_cleaned > 0);
    assert_eq!(summary.silent_corruptions_injected, 16);
    assert_eq!(
        summary.silent_corruptions_detected,
        summary.silent_corruptions_injected
    );
    assert_eq!(summary.gc_reachable_loss_count, 0);
    assert_eq!(summary.compaction_pin_violations, 0);
    assert_eq!(summary.gc_resurrection_attempts_blocked, 20);
    assert!(summary.enospc_user_rejected);
    assert!(summary.enospc_reserve_forward_progress);
    assert!(summary.same_epoch_unlinked_handle_ok);
    assert!(summary.rollback_estale_enforced);
    assert!(summary.dirty_buffers_discarded);
    assert_eq!(summary.invalidation_hooks_fired, 1);
}

#[test]
fn compaction_location_gen_and_reclaim_order() {
    let index = Arc::new(ObjectIndex::new());
    let gc = BlobGcRegistry::new(Arc::clone(&index));
    let bid = BlobId(42);
    gc.stage(
        bid,
        PhysicalLocation {
            segment_id: 1,
            offset: 0,
            len: 128,
            location_gen: LocationGen(1),
            crc32c: 0x1234,
        },
    )
    .unwrap();
    gc.publish(bid).unwrap();

    let next_gen = gc
        .update_compacted_location(
            bid,
            PhysicalLocation {
                segment_id: 2,
                offset: 512,
                len: 128,
                location_gen: LocationGen(1),
                crc32c: 0x1234,
            },
        )
        .unwrap();
    assert_eq!(next_gen, LocationGen(2));
    assert_eq!(index.get_location(bid).unwrap().segment_id, 2);

    // Release and pin segment 2; sweep must NOT mark Reclaimable while pinned.
    gc.release_ref(bid).unwrap();
    assert_eq!(gc.state_of(bid), Some(BlobLifecycleState::Retired));
    let pin = index.acquire_reader_pin(2, LocationGen(2)).unwrap();
    let empty_roots = HashSet::new();
    assert!(gc.sweep_to_reclaimable(&empty_roots).is_empty());
    index.release_reader_pin(pin);
    assert_eq!(gc.sweep_to_reclaimable(&empty_roots), vec![bid]);
}
