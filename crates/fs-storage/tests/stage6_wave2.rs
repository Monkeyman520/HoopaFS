use fs_core::{
    AuditAction, AuditSink, BlobState, BlobStore, CompressionAlgorithm, CompressionPolicy,
    DedupPolicy, DurabilityMode, EncryptionPolicy, FsError, ObjectRecord, PoolId,
    PoolReservesConfig, ReaderPinRegistry, ReserveClass, SecurityDomainId, SharedAuditSink,
    SharedBlobStore, SharedMetadataStore, StorageTier, TieringPolicy,
};
use fs_crypto::MemoryAuditSink;
use fs_storage::{
    CompressedBlobStore, DedupBlobStore, MemoryBlobStore, MemoryMetadataStore, MockS3Server,
    OpenDalBlobStore, OpenDalConfig, PackConfig, PackSegmentStore, TieredBlobStore,
    compress_then_encrypt, decrypt_then_decompress,
};
use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn segment_compression_incompressible_skip_and_compress_then_encrypt() {
    let dir = tempdir().unwrap();
    let pack = Arc::new(
        PackSegmentStore::open_dir(&dir.path().join("pack"), PackConfig::default()).unwrap(),
    );
    let comp_store =
        CompressedBlobStore::new(Arc::clone(&pack), CompressionPolicy::zstd(3)).unwrap();
    assert!(comp_store.capabilities().supports_compression);

    // 1. Repetitive payload compresses significantly
    let repetitive = vec![b'H'; 32 * 1024];
    let bid1 = comp_store.allocate_blob_id();
    let loc1 = comp_store
        .write_blob(bid1, &repetitive, ReserveClass::UserWrite)
        .unwrap();
    assert!(loc1.len < repetitive.len() as u64 / 4);
    assert_eq!(comp_store.read_blob(&loc1).unwrap().as_ref(), repetitive.as_slice());
    assert_eq!(
        comp_store.read_blob_range(&loc1, 100, 16).unwrap().as_ref(),
        &repetitive[100..116]
    );

    // 2. Random incompressible payload skips compression automatically
    let mut random_buf = vec![0u8; 8192];
    ChaCha8Rng::seed_from_u64(42).fill_bytes(&mut random_buf);
    let bid2 = comp_store.allocate_blob_id();
    let loc2 = comp_store
        .write_blob(bid2, &random_buf, ReserveClass::UserWrite)
        .unwrap();
    assert_eq!(loc2.len, random_buf.len() as u64);
    assert_eq!(comp_store.read_blob(&loc2).unwrap().as_ref(), random_buf.as_slice());

    let tel = comp_store.telemetry();
    assert_eq!(tel.compressed_blobs, 1);
    assert_eq!(tel.skipped_incompressible, 1);
    assert!(tel.compression_ratio() > 1.2);

    // 3. Compress-then-Encrypt with LZ4 + XChaCha20-Poly1305
    let key = [0x33u8; 32];
    let nonce = [0x11u8; 24];
    let aad = b"stage6-aad";
    let enc = EncryptionPolicy::full_default();
    let (ct, algo, skipped) = compress_then_encrypt(
        &repetitive,
        &CompressionPolicy::lz4(),
        &enc,
        &key,
        &nonce,
        aad,
    )
    .unwrap();
    assert_eq!(algo, CompressionAlgorithm::Lz4);
    assert!(!skipped);
    assert!(ct.len() < repetitive.len() / 4);
    let pt = decrypt_then_decompress(&ct, Some(enc.cipher), Some(&key), &nonce, aad).unwrap();
    assert_eq!(pt.as_ref(), repetitive.as_slice());
}

#[test]
fn same_security_domain_dedup_isolation_and_full_encryption_audit() {
    let mem = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let domain_a = SecurityDomainId(10);
    let domain_b = SecurityDomainId(20);

    // Unencrypted pool: same-domain dedup active
    let dedup = DedupBlobStore::new(
        Arc::clone(&mem),
        PoolId(1),
        DedupPolicy::for_domain(domain_a),
        &EncryptionPolicy::default(),
        None,
    )
    .unwrap();
    assert!(dedup.is_effective_enabled());
    assert!(dedup.capabilities().supports_dedup);

    let payload = b"shared-agent-toolchain-artifact-0123456789";
    let b1 = dedup.allocate_blob_id();
    let b2 = dedup.allocate_blob_id();
    let b3 = dedup.allocate_blob_id();

    let loc1 = dedup
        .write_blob_in_domain(domain_a, b1, payload, ReserveClass::UserWrite)
        .unwrap();
    let loc2 = dedup
        .write_blob_in_domain(domain_a, b2, payload, ReserveClass::UserWrite)
        .unwrap();
    // Same domain shares physical location while keeping distinct BlobIds
    assert_ne!(b1, b2);
    assert_eq!(loc1, loc2);
    assert_eq!(dedup.ref_count_for_blob(b1), 2);

    // Different SecurityDomainId in same pool MUST NOT share physical location
    let loc3 = dedup
        .write_blob_in_domain(domain_b, b3, payload, ReserveClass::UserWrite)
        .unwrap();
    assert_ne!(loc1, loc3);

    // INV-022: releasing b1 leaves b2 readable; releasing b2 reclaims physical blob and forbids resurrection
    dedup.release_blob_ref(b1).unwrap();
    assert_eq!(dedup.read_blob(&loc2).unwrap().as_ref(), payload);
    dedup.release_blob_ref(b2).unwrap();
    assert!(matches!(dedup.read_blob(&loc2), Err(FsError::NotFound)));

    // FullEncryption disables dedup by default
    let enc = EncryptionPolicy::full_default();
    let sink_concrete = Arc::new(MemoryAuditSink::new(64));
    let sink: SharedAuditSink = sink_concrete.clone();
    let dedup_default_off = DedupBlobStore::new(
        Arc::clone(&mem),
        PoolId(1),
        DedupPolicy::for_domain(domain_a),
        &enc,
        Some(&sink),
    )
    .unwrap();
    assert!(!dedup_default_off.is_effective_enabled());
    assert!(sink_concrete.recent(10).unwrap().is_empty());

    // Explicit opt-in enables dedup under FullEncryption AND emits AuditAction::DedupEncryptedOptIn warning
    let mut opt_in = DedupPolicy::for_domain(domain_a);
    opt_in.allow_under_full_encryption = true;
    let dedup_opt_in =
        DedupBlobStore::new(Arc::clone(&mem), PoolId(1), opt_in, &enc, Some(&sink)).unwrap();
    assert!(dedup_opt_in.is_effective_enabled());
    let events = sink_concrete.recent(10).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].action, AuditAction::DedupEncryptedOptIn);
}

#[test]
fn tiered_blob_store_demotes_with_reader_pin_and_location_gen() {
    let dir = tempdir().unwrap();
    let mock_s3 = MockS3Server::start().unwrap();
    let hot: SharedBlobStore = Arc::new(
        PackSegmentStore::open_dir(
            &dir.path().join("hot_pack"),
            PackConfig {
                durability: DurabilityMode::Writeback,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let cold: SharedBlobStore = Arc::new(
        OpenDalBlobStore::open(OpenDalConfig::s3(
            "tier-bucket",
            mock_s3.endpoint_url(),
            "us-east-1",
            "cold",
            "ak",
            "sk",
            1024 * 1024,
            PoolReservesConfig::default(),
        ))
        .unwrap(),
    );
    let meta: SharedMetadataStore = Arc::new(MemoryMetadataStore::new(PoolId(1)));
    let pins = Arc::new(ReaderPinRegistry::new());
    let sink_concrete = Arc::new(MemoryAuditSink::new(64));
    let sink: SharedAuditSink = sink_concrete.clone();

    let policy = TieringPolicy {
        hot_high_watermark_bytes: 100,
        hot_low_watermark_bytes: 50,
        cold_age_ns: 0,
        cache_on_cold_read: true,
        max_cold_cache_bytes: 4096,
    };
    let tiered = TieredBlobStore::new(
        Arc::clone(&hot),
        Arc::clone(&cold),
        Some(Arc::clone(&meta)),
        Arc::clone(&pins),
        policy,
        Some(sink),
    )
    .unwrap();
    assert!(tiered.capabilities().supports_tiering);
    assert!(tiered.capabilities().supports_remote_blob);

    let b1 = tiered.allocate_blob_id();
    let p1 = vec![0xABu8; 80];
    let loc1 = tiered.write_blob(b1, &p1, ReserveClass::UserWrite).unwrap();
    meta.put_object(ObjectRecord {
        blob_id: b1,
        state: BlobState::Published,
        location: loc1.clone(),
        size: p1.len() as u64,
        exclusive_workspace_id: None,
        created_rev: 1,
        storage_tier: StorageTier::Hot,
        content_hash: None,
        security_domain: None,
    })
    .unwrap();

    let b2 = tiered.allocate_blob_id();
    let p2 = vec![0xCDu8; 80];
    let loc2 = tiered.write_blob(b2, &p2, ReserveClass::UserWrite).unwrap();

    // Hold active ReaderPin on hot segment while demotion runs (INV-022 / INV-023)
    let active_pin = pins.pin(loc1.segment_id);
    let moved = tiered.demote_to_low_watermark().unwrap();
    assert!(moved >= 1);
    assert_eq!(tiered.blob_tier(b1), Some(StorageTier::Cold));
    // Old hot location stays queued for reclaim until pin drops
    assert!(tiered.telemetry().deferred_reclaims >= 1);

    let updated_obj = meta.get_object(b1).unwrap().unwrap();
    assert!(updated_obj.location.location_gen.0 > loc1.location_gen.0);

    drop(active_pin);
    let reclaimed = tiered.reclaim_unpinned().unwrap();
    assert!(reclaimed >= 1);
    assert_eq!(tiered.telemetry().deferred_reclaims, 0);

    // Cold read populates bounded cache on miss, then hits cache on repeat
    tiered.clear_cold_cache();
    let gets_before = mock_s3.get_count();
    assert_eq!(tiered.read_blob(&loc1).unwrap().as_ref(), p1.as_slice());
    assert_eq!(mock_s3.get_count(), gets_before + 1);
    assert_eq!(tiered.read_blob(&loc1).unwrap().as_ref(), p1.as_slice());
    assert_eq!(mock_s3.get_count(), gets_before + 1);
    assert!(tiered.telemetry().cold_cache_hits >= 1);

    // Promote back to Hot
    assert!(tiered.promote_blob(b1).unwrap());
    assert_eq!(tiered.blob_tier(b1), Some(StorageTier::Hot));
    assert_eq!(tiered.read_blob(&loc2).unwrap().as_ref(), p2.as_slice());
    assert!(sink_concrete
        .recent(10)
        .unwrap()
        .iter()
        .any(|e| e.action == AuditAction::TierMigrate));
}
