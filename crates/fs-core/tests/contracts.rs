use fs_core::{
    BackendCapabilities, DualTrackQuota, FilesystemProfile, FormatHeader, FsError, QuotaConfig,
    WorkspaceId, CURRENT_FORMAT_VERSION, FORMAT_HEADER_LEN, MAGIC_PACK, MAGIC_WAL,
};
use std::sync::Arc;

#[test]
fn fs_core_has_zero_forbidden_dependencies() {
    let manifest = include_str!("../Cargo.toml");
    for forbidden in ["redb", "rusqlite", "tokio", "axum", "rmcp", "fuser", "opendal"] {
        assert!(
            !manifest.contains(forbidden),
            "fs-core Cargo.toml must never depend on {forbidden} (ADR-0001)"
        );
    }
}

#[test]
fn format_header_roundtrip_and_incompat_rejection() {
    let hdr = FormatHeader::new(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0b01, 0b10, 0b100);
    let bytes = hdr.encode();
    assert_eq!(bytes.len(), FORMAT_HEADER_LEN);
    let decoded = FormatHeader::decode(&bytes).expect("decode header");
    assert_eq!(decoded, hdr);
    decoded
        .validate(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0b10)
        .expect("known incompat accepted");

    let err = decoded
        .validate(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0)
        .unwrap_err();
    assert!(matches!(err, FsError::IncompatibleFormat(_)));

    let err_magic = decoded
        .validate(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0b10)
        .unwrap_err();
    assert!(matches!(err_magic, FsError::IncompatibleFormat(_)));

    let mut corrupted = bytes;
    corrupted[10] ^= 0xff;
    let err_crc = FormatHeader::decode(&corrupted).unwrap_err();
    assert!(matches!(err_crc, FsError::CorruptionDetected(_)));
}

#[test]
fn filesystem_profile_rejects_durable_on_volatile_backend() {
    let volatile = BackendCapabilities {
        durable_persistence: false,
        ..Default::default()
    };
    let durable = BackendCapabilities::default();

    assert!(FilesystemProfile::EphemeralAgent
        .validate(&volatile, &volatile)
        .is_ok());
    let err = FilesystemProfile::DurableStorage
        .validate(&volatile, &durable)
        .unwrap_err();
    assert!(matches!(err, FsError::CapabilityUnsupported(_)));
    let err2 = FilesystemProfile::PortableWorkspace
        .validate(&durable, &volatile)
        .unwrap_err();
    assert!(matches!(err2, FsError::CapabilityUnsupported(_)));
}

#[test]
fn dual_track_quota_per_workspace_concurrency_does_not_starve_siblings() {
    let quota = Arc::new(DualTrackQuota::new(8));
    let ws1 = WorkspaceId(1);
    let ws2 = WorkspaceId(2);

    quota.register_workspace(
        ws1,
        QuotaConfig {
            max_concurrent_ops: 2,
            ..Default::default()
        },
    );
    quota.register_workspace(
        ws2,
        QuotaConfig {
            max_concurrent_ops: 4,
            ..Default::default()
        },
    );

    let p1a = quota.acquire_workspace_op_permit(ws1).unwrap();
    let p1b = quota.acquire_workspace_op_permit(ws1).unwrap();
    let err = quota.acquire_workspace_op_permit(ws1).err().expect("ws1 limit hit");
    assert!(matches!(err, FsError::QuotaExceeded(_)));

    // Sibling workspace ws2 is unaffected and can still run concurrently
    let p2a = quota.acquire_workspace_op_permit(ws2).unwrap();
    let p2b = quota.acquire_workspace_op_permit(ws2).unwrap();
    assert_eq!(quota.in_flight_ops_for(ws1), 2);
    assert_eq!(quota.in_flight_ops_for(ws2), 2);
    assert_eq!(quota.total_in_flight_ops(), 4);

    drop(p1a);
    assert_eq!(quota.in_flight_ops_for(ws1), 1);
    let _p1c = quota.acquire_workspace_op_permit(ws1).unwrap();
    drop(p1b);
    drop(p2a);
    drop(p2b);
}

#[test]
fn io_throttle_fast_bypass_and_token_buckets() {
    use fs_core::{IoThrottle, ThrottleConfig, ThrottleMode};
    use std::time::Duration;

    let throttle = IoThrottle::new();
    let ws = WorkspaceId(7);

    // Unconfigured: single-atomic fast bypass
    assert!(!throttle.is_active());
    assert!(throttle.check_sync(ws, false, 4096).is_ok());
    assert!(throttle.check_sync(ws, true, 4096).is_ok());

    // Configure IOPS + bandwidth with small burst
    throttle.register_workspace(
        ws,
        ThrottleConfig {
            read_iops: Some(2),
            write_iops: Some(1),
            total_iops: Some(3),
            read_bps: Some(1024),
            write_bps: Some(512),
            total_bps: Some(2048),
            burst_ops: Some(2),
            burst_bytes: Some(1024),
            mode: ThrottleMode::Reject,
        },
    );
    assert!(throttle.is_active());

    // Burst allows 2 small reads (512B each = 1024B total), 3rd hits rate limit without blocking
    assert!(throttle.check_sync(ws, false, 512).is_ok());
    assert!(throttle.check_sync(ws, false, 512).is_ok());
    let err = throttle.check_sync(ws, false, 512).unwrap_err();
    assert!(matches!(err, FsError::RateLimited(_)));

    // Write bucket has burst_ops=2 vs write_iops=1 -> capacity = max(2, 1) = 2 ops, bytes capacity = max(1024, 512) = 1024
    assert!(throttle.check_sync(ws, true, 512).is_ok());
    let wait = throttle.reserve_or_wait_duration(ws, true, 1024);
    assert!(matches!(wait, Err(d) if d > Duration::ZERO));

    // Clearing workspace restores fast bypass
    throttle.clear_workspace(ws);
    assert!(!throttle.is_active());
    assert!(throttle.check_sync(ws, false, 65536).is_ok());
}

#[test]
fn advisory_lock_manager_flock_fcntl_and_release_hooks() {
    use fs_core::{
        AdvisoryLockKind, AdvisoryLockManager, BranchId, Generation, HandleId, InodeId,
        PosixLockRange,
    };

    let mgr = AdvisoryLockManager::new();
    let br = BranchId(1);
    let ino = InodeId(10);
    let h1 = HandleId(101);
    let h2 = HandleId(102);

    // Shared flock allows multiple handles; exclusive conflicts
    mgr.flock(br, ino, h1, AdvisoryLockKind::Shared, true).unwrap();
    mgr.flock(br, ino, h2, AdvisoryLockKind::Shared, true).unwrap();
    let err = mgr.flock(br, ino, h1, AdvisoryLockKind::Exclusive, true).unwrap_err();
    assert!(matches!(err, FsError::WouldBlock(_)));

    // Unlock h2, upgrade h1 to exclusive
    mgr.flock(br, ino, h2, AdvisoryLockKind::Unlock, true).unwrap();
    mgr.flock(br, ino, h1, AdvisoryLockKind::Exclusive, true).unwrap();
    assert!(matches!(
        mgr.flock(br, ino, h2, AdvisoryLockKind::Shared, true).unwrap_err(),
        FsError::WouldBlock(_)
    ));

    // Byte-range fcntl locks: owner 1 locks [0..100), splits [20..40) unlocked, owner 2 probes
    mgr.setlk(
        br,
        ino,
        h1,
        PosixLockRange {
            kind: AdvisoryLockKind::Exclusive,
            start: 0,
            len: Some(100),
            owner_id: 1,
            pid: 1001,
        },
    )
    .unwrap();
    mgr.setlk(
        br,
        ino,
        h1,
        PosixLockRange {
            kind: AdvisoryLockKind::Unlock,
            start: 20,
            len: Some(20),
            owner_id: 1,
            pid: 1001,
        },
    )
    .unwrap();

    // Owner 2 succeeds in punched [20..40) gap, conflicts in [0..20)
    mgr.setlk(
        br,
        ino,
        h2,
        PosixLockRange {
            kind: AdvisoryLockKind::Exclusive,
            start: 20,
            len: Some(20),
            owner_id: 2,
            pid: 1002,
        },
    )
    .unwrap();
    let conflict = mgr
        .getlk(
            br,
            ino,
            PosixLockRange {
                kind: AdvisoryLockKind::Shared,
                start: 10,
                len: Some(20),
                owner_id: 2,
                pid: 1002,
            },
        )
        .unwrap()
        .expect("should report conflict at [0..20)");
    assert_eq!(conflict.start, 0);
    assert_eq!(conflict.len, Some(20));

    // Handle release drops h1's flock + fcntl locks; branch release drops remaining locks
    mgr.release_handle(br, ino, h1);
    mgr.flock(br, ino, h2, AdvisoryLockKind::Exclusive, true).unwrap();
    assert!(mgr.active_lock_count(br, ino) >= 2);
    mgr.release_branch(br);
    assert_eq!(mgr.active_lock_count(br, ino), 0);

    // HandleRegistry automatically wires release on close and branch rollback
    let reg = fs_core::HandleRegistry::new();
    let ws = WorkspaceId(1);
    let sess = fs_core::SessionId(1);
    let open = reg.open(
        ws,
        sess,
        br,
        fs_core::BranchEpoch(1),
        ino,
        Generation(1),
        fs_core::OpenFlags::read_write(),
        fs_core::CapabilitySet::read_write(),
    );
    reg.locks()
        .flock(br, ino, open.id, AdvisoryLockKind::Exclusive, true)
        .unwrap();
    assert_eq!(reg.locks().active_lock_count(br, ino), 1);
    reg.close(open.id).unwrap();
    assert_eq!(reg.locks().active_lock_count(br, ino), 0);
}

#[test]
fn inode_meta_and_capabilities_serde_backward_compatible() {
    use fs_core::InodeMeta;

    // Pre-Stage-4 JSON without `xattrs` deserializes cleanly
    let mut legacy = serde_json::to_value(InodeMeta::new_file(
        fs_core::InodeId(42),
        fs_core::Generation(1),
        0o644,
        10,
    ))
    .unwrap();
    legacy.as_object_mut().unwrap().remove("xattrs");
    let decoded: InodeMeta = serde_json::from_value(legacy).unwrap();
    assert!(decoded.xattrs.is_empty());
    assert_eq!(decoded.nlink, 1);
}
