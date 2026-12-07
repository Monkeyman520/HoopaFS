use fs_core::{DurabilityDevice, FsError, PoolReservesConfig, ReserveClass};
use fs_storage::{FaultInjectingDevice, FaultProfile, PoolLock};
use tempfile::tempdir;

#[test]
fn pool_lock_rejects_concurrent_open_and_releases_on_drop() {
    let dir = tempdir().unwrap();
    let lock_path = dir.path().join("pool.lock");
    let lock1 = PoolLock::acquire(&lock_path).expect("first lock succeeds");
    let err = PoolLock::acquire(&lock_path).unwrap_err();
    assert!(matches!(err, FsError::PoolLocked(_)));
    drop(lock1);
    let _lock2 = PoolLock::acquire(&lock_path).expect("reacquire after drop succeeds");
}

#[test]
fn fault_device_deterministic_crash_enospc_and_bitflip() {
    let reserves = PoolReservesConfig {
        total_capacity_bytes: 1000,
        metadata_reserve_bytes: 100,
        maintenance_reserve_bytes: 100,
        emergency_reserve_bytes: 100,
    };
    let dev = FaultInjectingDevice::new(FaultProfile {
        seed: 42,
        drop_unfsynced_on_crash: true,
        torn_write_prob: 0.0,
        reorder_window: 2,
        bit_flip_prob: 0.0,
        drop_commit_ack_prob: 0.0,
        reserves: Some(reserves),
    });

    dev.write_at(1, 0, &[1u8; 400], ReserveClass::UserWrite).unwrap();
    dev.sync_data(1).unwrap();

    // Unsynced writes dropped on crash
    dev.write_at(1, 400, &[2u8; 200], ReserveClass::UserWrite).unwrap();
    dev.write_at(1, 600, &[3u8; 50], ReserveClass::UserWrite).unwrap();
    dev.simulate_power_loss();
    assert!(dev.receipt().crashes_simulated == 1);

    // Reserve protection: user write > 700 fails with NoSpace, MaintenanceReserve up to 900 succeeds
    let err = dev.write_at(2, 0, &[9u8; 400], ReserveClass::UserWrite).unwrap_err();
    assert_eq!(err, FsError::NoSpace);
    dev.write_at(2, 0, &[9u8; 150], ReserveClass::MaintenanceReserve).unwrap();
    dev.sync_all().unwrap();
    dev.inject_bit_flip(2, 10).unwrap();
    let data = dev.read_at(2, 0, 20).unwrap();
    assert_eq!(data[10], 9 ^ 0x01);
}
