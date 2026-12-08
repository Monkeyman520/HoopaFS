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

    let mut legacy_caps = serde_json::to_value(BackendCapabilities::default()).unwrap();
    legacy_caps.as_object_mut().unwrap().remove("supports_full_encryption");
    legacy_caps.as_object_mut().unwrap().remove("supports_keychain");
    let caps: BackendCapabilities = serde_json::from_value(legacy_caps).unwrap();
    assert!(!caps.supports_full_encryption);
    assert!(!caps.supports_keychain);
}

#[test]
fn secure_workspace_rejects_unencrypted_backends_honestly() {
    use fs_core::{EncryptionPolicy, EncryptionScope};

    let unencrypted = BackendCapabilities::default();
    let encrypted = BackendCapabilities {
        supports_full_encryption: true,
        ..Default::default()
    };
    let err = FilesystemProfile::SecureWorkspace
        .validate_encryption(&EncryptionPolicy::default(), &encrypted, &encrypted)
        .unwrap_err();
    assert!(matches!(err, FsError::CapabilityUnsupported(_)));

    let err2 = FilesystemProfile::SecureWorkspace
        .validate_encryption(&EncryptionPolicy::full_default(), &unencrypted, &encrypted)
        .unwrap_err();
    assert!(matches!(err2, FsError::CapabilityUnsupported(_)));

    assert!(FilesystemProfile::SecureWorkspace
        .validate_encryption(&EncryptionPolicy::full_default(), &encrypted, &encrypted)
        .is_ok());
    assert_eq!(
        EncryptionPolicy::full_default().scope,
        EncryptionScope::FullEncryption
    );
}

#[test]
fn change_feed_hub_filters_lags_and_notifies_rollback() {
    use fs_core::{
        BranchEpoch, BranchId, ChangeFeedEntry, ChangeFeedFilter, ChangeFeedHub, ChangeFeedNotice,
        ChangeSummary, CommitId,
    };

    let hub = ChangeFeedHub::new();
    let br = BranchId(10);
    let sub_src = hub.subscribe(
        br,
        ChangeFeedFilter {
            path_prefixes: vec!["/src/".into()],
            event_kinds: vec!["modify".into()],
        },
        8,
    );
    let sub_lag = hub.subscribe(br, ChangeFeedFilter::default(), 2);

    hub.publish_entry(&ChangeFeedEntry {
        seq: 1,
        branch_id: br,
        epoch: BranchEpoch(1),
        commit_id: CommitId(100),
        summary: ChangeSummary {
            modified: 1,
            touched_paths: vec!["/docs/readme.md".into()],
            ..Default::default()
        },
        created_ns: 1,
    });
    hub.publish_entry(&ChangeFeedEntry {
        seq: 2,
        branch_id: br,
        epoch: BranchEpoch(1),
        commit_id: CommitId(101),
        summary: ChangeSummary {
            modified: 1,
            touched_paths: vec!["/src/lib.rs".into()],
            ..Default::default()
        },
        created_ns: 2,
    });
    hub.publish_entry(&ChangeFeedEntry {
        seq: 3,
        branch_id: br,
        epoch: BranchEpoch(1),
        commit_id: CommitId(102),
        summary: ChangeSummary {
            created: 1,
            touched_paths: vec!["/src/new.rs".into()],
            ..Default::default()
        },
        created_ns: 3,
    });

    // Filtered subscriber receives only seq=2 (/src/ + modify)
    let got_src = hub.poll_subscription(sub_src, 10).unwrap();
    assert_eq!(got_src.len(), 1);
    assert!(matches!(
        &got_src[0],
        ChangeFeedNotice::Entry(e) if e.seq == 2
    ));

    // Capacity=2 subscriber overflowed on seq=3 -> ResyncRequired
    let got_lag = hub.poll_subscription(sub_lag, 10).unwrap();
    assert_eq!(got_lag.len(), 1);
    assert!(matches!(
        &got_lag[0],
        ChangeFeedNotice::ResyncRequired {
            branch_id,
            new_epoch: None,
            ..
        } if *branch_id == br
    ));

    // Rollback notifies active subscribers with ResyncRequired + new_epoch
    hub.notify_rollback(br, BranchEpoch(2));
    let got_rb = hub.poll_subscription(sub_src, 10).unwrap();
    assert_eq!(got_rb.len(), 1);
    assert!(matches!(
        &got_rb[0],
        ChangeFeedNotice::ResyncRequired {
            branch_id,
            new_epoch: Some(BranchEpoch(2)),
            ..
        } if *branch_id == br
    ));
}

#[test]
fn stage6_capabilities_policies_and_serde_compat() {
    use fs_core::{
        CompressionAlgorithm, CompressionPolicy, DedupPolicy, EncryptionPolicy, ObjectRecord,
        BlobId, BlobState, LocationGeneration, PhysicalLocation, SecurityDomainId, StorageTier,
    };

    // Legacy BackendCapabilities without Stage 6 fields deserializes cleanly.
    let mut legacy_caps = serde_json::to_value(BackendCapabilities::default()).unwrap();
    for k in [
        "supports_compression",
        "supports_dedup",
        "supports_tiering",
        "supports_remote_blob",
        "supports_registered_io",
        "supports_fuse_passthrough",
    ] {
        legacy_caps.as_object_mut().unwrap().remove(k);
    }
    let decoded_caps: BackendCapabilities = serde_json::from_value(legacy_caps).unwrap();
    assert!(!decoded_caps.supports_remote_blob);
    assert!(!decoded_caps.supports_compression);
    assert!(!decoded_caps.supports_dedup);

    // Legacy ObjectRecord without Stage 6 fields deserializes cleanly.
    let mut legacy_obj = serde_json::to_value(ObjectRecord {
        blob_id: BlobId(1),
        state: BlobState::Published,
        location: PhysicalLocation {
            segment_id: 1,
            offset: 0,
            len: 12,
            location_gen: LocationGeneration(1),
            crc32c: 0,
        },
        size: 12,
        exclusive_workspace_id: None,
        created_rev: 1,
        storage_tier: StorageTier::Hot,
        content_hash: None,
        security_domain: None,
    })
    .unwrap();
    for k in ["storage_tier", "content_hash", "security_domain"] {
        legacy_obj.as_object_mut().unwrap().remove(k);
    }
    let decoded_obj: ObjectRecord = serde_json::from_value(legacy_obj).unwrap();
    assert_eq!(decoded_obj.storage_tier, StorageTier::Hot);
    assert!(decoded_obj.content_hash.is_none());

    // RemoteWorkspace rejects non-remote backends (INV-025).
    let local_caps = BackendCapabilities::default();
    let remote_caps = BackendCapabilities {
        supports_remote_blob: true,
        supports_compression: true,
        supports_dedup: true,
        supports_full_encryption: true,
        ..Default::default()
    };
    let err = FilesystemProfile::RemoteWorkspace
        .validate_stage6(
            &local_caps,
            &local_caps,
            &EncryptionPolicy::default(),
            &CompressionPolicy::default(),
            &DedupPolicy::default(),
        )
        .unwrap_err();
    assert!(matches!(err, FsError::CapabilityUnsupported(_)));

    // FullEncryption disables dedup by default unless explicitly opted in.
    let full_enc = EncryptionPolicy::full_default();
    let dedup_default = DedupPolicy::for_domain(SecurityDomainId(42));
    assert!(!dedup_default.is_effective(&full_enc));
    let err_dedup = FilesystemProfile::RemoteWorkspace
        .validate_stage6(
            &remote_caps,
            &remote_caps,
            &full_enc,
            &CompressionPolicy::zstd(3),
            &dedup_default,
        )
        .unwrap_err();
    assert!(matches!(err_dedup, FsError::CapabilityUnsupported(_)));

    let mut dedup_opt_in = dedup_default.clone();
    dedup_opt_in.allow_under_full_encryption = true;
    assert!(dedup_opt_in.is_effective(&full_enc));
    let needs_audit = FilesystemProfile::RemoteWorkspace
        .validate_stage6(
            &remote_caps,
            &remote_caps,
            &full_enc,
            &CompressionPolicy {
                algorithm: CompressionAlgorithm::Lz4,
                ..Default::default()
            },
            &dedup_opt_in,
        )
        .unwrap();
    assert!(needs_audit);
}

#[test]
fn registered_buffer_pool_and_io_ring_enforce_bounds() {
    use fs_core::{
        IoOp, IoSubmissionRing, RegisteredBufferConfig, RegisteredBufferPool,
    };

    let pool = RegisteredBufferPool::new(RegisteredBufferConfig {
        slot_count: 2,
        slot_size: 4096,
    })
    .unwrap();

    let mut b1 = pool.acquire().unwrap();
    b1.as_mut_slice()[..4].copy_from_slice(b"test");
    let b2 = pool.acquire().unwrap();
    assert!(matches!(pool.acquire().unwrap_err(), FsError::WouldBlock(_)));
    drop(b1);
    drop(b2);
    let b3 = pool.acquire().unwrap();
    let stats = pool.stats();
    assert_eq!(stats.acquisitions, 3);
    assert_eq!(stats.pool_reuses, 1);
    assert_eq!(stats.bytes_reused, 4096);

    let ring = IoSubmissionRing::new(1).unwrap();
    assert_eq!(ring.max_depth(), 1);
    assert_eq!(ring.pending(), 0);
    ring.enqueue(IoOp::Read {
        handle_id: fs_core::HandleId(1),
        offset: 0,
        len: 4,
        buffer: b3,
    })
    .unwrap();
    assert_eq!(ring.pending(), 1);
    let err = ring
        .enqueue(IoOp::Stat {
            handle_id: fs_core::HandleId(1),
        })
        .unwrap_err();
    assert!(matches!(err, FsError::WouldBlock(_)));
}


#[test]
fn stage7_capabilities_backward_compat_and_fail_closed_validation() {
    use fs_core::{
        AutoSyncPolicy, BranchEpoch, BranchId, ConflictPolicy, DurabilityMode, FencingToken,
        LeaseGrant, LeaseId, MetaOp, MutationBounds, MutationPlan, NodeId, OperationId,
        ReadConsistency, ShardEpoch, ShardId, Stage7ClusterRequirements,
    };

    // Legacy Stage 1-6 JSON without Stage 7 fields deserializes cleanly with false defaults.
    let mut legacy_caps = serde_json::to_value(BackendCapabilities::default()).unwrap();
    for k in [
        "supports_remote_metadata",
        "supports_leases_and_fencing",
        "supports_consensus_ha",
        "supports_sharding",
        "supports_quorum_data",
    ] {
        legacy_caps.as_object_mut().unwrap().remove(k);
    }
    let decoded: BackendCapabilities = serde_json::from_value(legacy_caps).unwrap();
    assert!(!decoded.supports_remote_metadata);
    assert!(!decoded.supports_leases_and_fencing);
    assert!(!decoded.supports_consensus_ha);
    assert!(!decoded.supports_sharding);
    assert!(!decoded.supports_quorum_data);

    // Single-node capabilities fail closed when Stage 7 features are requested (INV-025).
    let reqs = Stage7ClusterRequirements {
        require_remote_metadata: true,
        require_leases_and_fencing: true,
        require_consensus_ha: true,
        require_sharding: true,
        require_quorum_data: true,
    };
    let err = FilesystemProfile::DurableStorage
        .validate_stage7(&decoded, &decoded, &reqs)
        .unwrap_err();
    assert!(matches!(err, FsError::CapabilityUnsupported(_)));

    let cluster_caps = BackendCapabilities {
        supports_remote_metadata: true,
        supports_leases_and_fencing: true,
        supports_consensus_ha: true,
        supports_sharding: true,
        supports_quorum_data: true,
        ..Default::default()
    };
    assert!(
        FilesystemProfile::RemoteWorkspace
            .validate_stage7(&cluster_caps, &cluster_caps, &reqs)
            .is_ok()
    );

    // MutationBounds enforces max_ops and max_bytes.
    let bounds = MutationBounds {
        max_ops: 1,
        max_bytes: 4096,
        max_duration_ms: 1000,
    };
    let op = MetaOp::DeleteDentry {
        parent: fs_core::InodeId(1),
        name: "a".into(),
    };
    let oversized = MutationPlan {
        op_id: OperationId(1),
        payload_digest: [0; 32],
        branch_id: BranchId(1),
        expected_epoch: BranchEpoch(1),
        durability: DurabilityMode::Durable,
        checks: vec![],
        ops: vec![op.clone(), op],
    };
    assert!(matches!(
        bounds.validate_plan(&oversized),
        Err(FsError::InvalidArgument(_))
    ));

    // Error & type serde round-trip checks
    let err_stale = FsError::StaleLease {
        lease_id: 7,
        fencing_token: 42,
        reason: "superseded".into(),
    };
    assert!(err_stale.to_string().contains("42"));
    let err_xdev = FsError::CrossShardNotSupported("vol 1 != vol 2".into());
    assert!(err_xdev.to_string().contains("EXDEV"));

    let lease = LeaseGrant {
        lease_id: LeaseId(7),
        branch_id: BranchId(1),
        holder: NodeId(2),
        fencing_token: FencingToken(42),
        issued_at_ns: 10,
        expires_at_ns: 20,
        revoked: false,
    };
    let round: LeaseGrant =
        serde_json::from_slice(&serde_json::to_vec(&lease).unwrap()).unwrap();
    assert_eq!(round, lease);
    assert_eq!(ReadConsistency::default(), ReadConsistency::Linearizable);
    assert_eq!(ConflictPolicy::default(), ConflictPolicy::FailAndStage);
    assert_eq!(AutoSyncPolicy::default().conflict_policy, ConflictPolicy::FailAndStage);
    assert_eq!(ShardId(1).0, 1);
    assert_eq!(ShardEpoch(2).0, 2);
}
