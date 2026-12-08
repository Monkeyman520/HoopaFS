use flate2::Compression;
use flate2::write::GzEncoder;
use fs_core::{
    BlobStore, CapabilityRegistry, CapabilitySet, DirtyBufferManager, DualTrackQuota,
    DurabilityMode, FileLayoutEngine, FilesystemProfile, FilesystemProvider, FrozenLower, FsError,
    HandleFastPath, HandleRegistry, IoCompletionResult, IoOp, IoSubmissionRing,
    L1ImmutableBlobCache, LayoutConfig, ManagedProvider, MetadataStore, Namespace, OpenFlags,
    OperationId, OverlayCopyUpMode, OverlayProvider, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, ReaderPinRegistry, RegisteredBufferConfig,
    RegisteredBufferPool, ReserveClass, Session, SessionId, TxgConfig, TxgCoordinator, VolumeId,
    Workspace, WorkspaceId, now_unix_ns,
};
use fs_storage::{
    ExternalMountBackend, ExternalMountFrozenLower, ExternalMountProtocol,
    FaultInjectionRemoteWrapper, MemoryMetadataStore, MockS3Server, OpenDalBlobStore,
    OpenDalConfig, PackConfig, PackSegmentStore, RemoteFaultProfile, RouteDMetadataStore,
    TarFrozenLower, ZipFrozenLower,
};
use std::io::Write;
use std::sync::Arc;
use tempfile::tempdir;
use zip::write::SimpleFileOptions;

#[test]
fn opendal_memory_fs_and_mock_s3_with_cache_and_fault_idempotency() {
    // 1. OpenDAL Memory
    let mem_store = OpenDalBlobStore::open(OpenDalConfig::memory(
        1024 * 1024,
        PoolReservesConfig::default(),
    ))
    .unwrap();
    assert!(!mem_store.capabilities().durable_persistence);
    assert!(mem_store.capabilities().supports_remote_blob);
    let bid = mem_store.allocate_blob_id();
    let loc = mem_store
        .write_blob(bid, b"opendal-memory-payload", ReserveClass::UserWrite)
        .unwrap();
    assert_eq!(
        mem_store.read_blob_range(&loc, 8, 6).unwrap().as_ref(),
        b"memory"
    );

    // 2. OpenDAL Fs
    let dir = tempdir().unwrap();
    let fs_store = OpenDalBlobStore::open(OpenDalConfig::fs(
        dir.path().join("od_fs"),
        1024 * 1024,
        PoolReservesConfig::default(),
    ))
    .unwrap();
    assert!(fs_store.capabilities().durable_persistence);
    let bid_fs = fs_store.allocate_blob_id();
    let loc_fs = fs_store
        .write_blob(bid_fs, b"opendal-fs-durable", ReserveClass::UserWrite)
        .unwrap();
    fs_store.verify_blob(&loc_fs).unwrap();

    // 3. Offline MockS3Server + bounded LRU cache + FaultInjectionRemoteWrapper (INV-024)
    let mock_s3 = MockS3Server::start().unwrap();
    let s3_store = Arc::new(
        OpenDalBlobStore::open(OpenDalConfig::s3(
            "test-bucket",
            mock_s3.endpoint_url(),
            "us-east-1",
            "pool-a",
            "test-ak",
            "test-sk",
            1024 * 1024,
            PoolReservesConfig::default(),
        ))
        .unwrap(),
    );
    assert!(s3_store.capabilities().durable_persistence);
    assert!(s3_store.capabilities().supports_remote_blob);

    let b1 = s3_store.allocate_blob_id();
    let payload = b"mock-s3-object-payload-0123456789abcdef";
    let loc_s3 = s3_store
        .write_blob(b1, payload, ReserveClass::UserWrite)
        .unwrap();
    let puts_after_write = mock_s3.put_count();
    assert!(puts_after_write >= 1);

    // Warm cache hit avoids S3 GET
    let gets_before = mock_s3.get_count();
    let got_cached = s3_store.read_blob(&loc_s3).unwrap();
    assert_eq!(got_cached.as_ref(), payload);
    assert_eq!(mock_s3.get_count(), gets_before);

    // Clear cache -> remote GET + range GET + repopulate cache
    s3_store.clear_cache();
    let got_range = s3_store.read_blob_range(&loc_s3, 8, 6).unwrap();
    assert_eq!(got_range.as_ref(), b"object");
    assert_eq!(mock_s3.get_count(), gets_before + 1);

    let got_full = s3_store.read_blob(&loc_s3).unwrap();
    assert_eq!(got_full.as_ref(), payload);
    assert_eq!(mock_s3.get_count(), gets_before + 2);

    // Next read hits local cache again without S3 GET
    let got_cached2 = s3_store.read_blob(&loc_s3).unwrap();
    assert_eq!(got_cached2.as_ref(), payload);
    assert_eq!(mock_s3.get_count(), gets_before + 2);

    // FaultInjectionRemoteWrapper UnknownOutcome + OperationId idempotent retry (INV-024)
    let fault_remote = FaultInjectionRemoteWrapper::new(
        Arc::clone(&s3_store),
        RemoteFaultProfile {
            seed: 99,
            latency_ms_min: 10,
            latency_ms_max: 15,
            transient_fail_prob: 0.0,
            unknown_outcome_prob: 1.0,
        },
    );
    let op_id = OperationId(777);
    let b2 = fault_remote.allocate_blob_id();
    let err = fault_remote
        .write_blob_with_op(op_id, b2, b"idempotent-remote-data", ReserveClass::UserWrite)
        .unwrap_err();
    assert!(matches!(err, FsError::UnknownOutcome(id) if id == op_id));
    let puts_after_unknown = mock_s3.put_count();

    // Retry with same OperationId resolves from status without duplicate remote PUT
    let resolved_loc = fault_remote
        .write_blob_with_op(op_id, b2, b"idempotent-remote-data", ReserveClass::UserWrite)
        .unwrap();
    assert_eq!(mock_s3.put_count(), puts_after_unknown);
    assert_eq!(
        fault_remote.read_blob(&resolved_loc).unwrap().as_ref(),
        b"idempotent-remote-data"
    );
    assert_eq!(fault_remote.receipt().unknown_outcomes, 1);
    assert_eq!(fault_remote.receipt().idempotent_hits, 1);
}

#[test]
fn opendal_live_s3_env_gated() {
    let Ok(endpoint) = std::env::var("HOOPA_TEST_S3_ENDPOINT") else {
        return;
    };
    let bucket = std::env::var("HOOPA_TEST_S3_BUCKET").unwrap_or_else(|_| "hoopafs-test".into());
    let region = std::env::var("HOOPA_TEST_S3_REGION").unwrap_or_else(|_| "us-east-1".into());
    let ak = std::env::var("HOOPA_TEST_S3_ACCESS_KEY").unwrap_or_default();
    let sk = std::env::var("HOOPA_TEST_S3_SECRET_KEY").unwrap_or_default();

    let store = OpenDalBlobStore::open(OpenDalConfig::s3(
        bucket,
        endpoint,
        region,
        "live-test",
        ak,
        sk,
        1024 * 1024,
        PoolReservesConfig::default(),
    ))
    .unwrap();
    let bid = store.allocate_blob_id();
    let loc = store
        .write_blob(bid, b"live-s3-smoke", ReserveClass::UserWrite)
        .unwrap();
    store.verify_blob(&loc).unwrap();
    store.delete_blob(&loc).unwrap();
}

#[test]
fn zip_and_tar_frozen_lowers_overlay_and_traversal_rejection() {
    let dir = tempdir().unwrap();

    // Build valid ZIP (Stored + Deflate)
    let zip_path = dir.path().join("bundle.zip");
    {
        let f = std::fs::File::create(&zip_path).unwrap();
        let mut zw = zip::ZipWriter::new(f);
        let stored_opts =
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
        let deflate_opts =
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
        zw.start_file("src/main.rs", deflate_opts).unwrap();
        zw.write_all(b"fn main() { println!(\"from zip\"); }\n")
            .unwrap();
        zw.start_file("raw.bin", stored_opts).unwrap();
        zw.write_all(b"0123456789abcdef").unwrap();
        zw.finish().unwrap();
    }

    // Build malicious ZIP with ../ escape
    let bad_zip_path = dir.path().join("evil.zip");
    {
        let f = std::fs::File::create(&bad_zip_path).unwrap();
        let mut zw = zip::ZipWriter::new(f);
        let opts = SimpleFileOptions::default();
        zw.start_file("../escape.txt", opts).unwrap();
        zw.write_all(b"evil").unwrap();
        zw.finish().unwrap();
    }
    assert!(matches!(
        ZipFrozenLower::open(&bad_zip_path),
        Err(FsError::NamespaceEscape(_))
    ));

    // Build valid .tar.gz and .tar.zst
    let tgz_path = dir.path().join("bundle.tar.gz");
    {
        let f = std::fs::File::create(&tgz_path).unwrap();
        let gz = GzEncoder::new(f, Compression::default());
        let mut tb = tar::Builder::new(gz);
        let data = b"hello from tar gz!";
        let mut hdr = tar::Header::new_gnu();
        hdr.set_size(data.len() as u64);
        hdr.set_mode(0o644);
        hdr.set_cksum();
        tb.append_data(&mut hdr, "docs/readme.txt", &data[..])
            .unwrap();
        tb.finish().unwrap();
    }

    let tzst_path = dir.path().join("bundle.tar.zst");
    {
        let f = std::fs::File::create(&tzst_path).unwrap();
        let zst = zstd::stream::Encoder::new(f, 3).unwrap().auto_finish();
        let mut tb = tar::Builder::new(zst);
        let data = b"hello from tar zst!";
        let mut hdr = tar::Header::new_gnu();
        hdr.set_size(data.len() as u64);
        hdr.set_mode(0o644);
        hdr.set_cksum();
        tb.append_data(&mut hdr, "assets/info.txt", &data[..])
            .unwrap();
        tb.finish().unwrap();
    }

    let zip_lower = Arc::new(ZipFrozenLower::open(&zip_path).unwrap());
    let src_ino = zip_lower
        .lookup(zip_lower.root_inode(), "src")
        .unwrap()
        .unwrap();
    let main_ino = zip_lower.lookup(src_ino, "main.rs").unwrap().unwrap();
    assert_eq!(
        zip_lower.read_range(main_ino, 0, 100).unwrap().as_ref(),
        b"fn main() { println!(\"from zip\"); }\n"
    );

    let tgz_lower = TarFrozenLower::open(&tgz_path).unwrap();
    let docs_ino = tgz_lower
        .lookup(tgz_lower.root_inode(), "docs")
        .unwrap()
        .unwrap();
    let readme_ino = tgz_lower.lookup(docs_ino, "readme.txt").unwrap().unwrap();
    assert_eq!(
        tgz_lower.read_range(readme_ino, 0, 64).unwrap().as_ref(),
        b"hello from tar gz!"
    );

    let tzst_lower = TarFrozenLower::open(&tzst_path).unwrap();
    let assets_ino = tzst_lower
        .lookup(tzst_lower.root_inode(), "assets")
        .unwrap()
        .unwrap();
    let info_ino = tzst_lower.lookup(assets_ino, "info.txt").unwrap().unwrap();
    assert_eq!(
        tzst_lower.read_range(info_ino, 0, 64).unwrap().as_ref(),
        b"hello from tar zst!"
    );

    // Compose ZipFrozenLower with FrozenLowerOverlay CoW writes
    let meta = Arc::new(MemoryMetadataStore::new(PoolId(1)));
    let pack = Arc::new(
        PackSegmentStore::open_dir(&dir.path().join("pack"), PackConfig::default()).unwrap(),
    );
    let txg = Arc::new(
        TxgCoordinator::new(
            meta.clone(),
            pack.clone(),
            TxgConfig {
                profile: FilesystemProfile::EphemeralAgent,
                default_durability: DurabilityMode::Writeback,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let quota = Arc::new(DualTrackQuota::new(16));
    let caps = Arc::new(CapabilityRegistry::new());
    let dirty = Arc::new(DirtyBufferManager::new(quota.clone()));
    let cache = Arc::new(L1ImmutableBlobCache::default());
    let pins = Arc::new(ReaderPinRegistry::new());
    let layout = Arc::new(
        FileLayoutEngine::new(LayoutConfig::default(), meta.clone(), pack, cache, pins).unwrap(),
    );
    let handles = Arc::new(HandleRegistry::new());
    let fast_path = Arc::new(HandleFastPath::new(
        meta.clone(),
        txg.clone(),
        layout.clone(),
        dirty.clone(),
        caps.clone(),
        quota.clone(),
        handles.clone(),
    ));
    let (br, _) = meta.init_volume(VolumeId(1), 0o755, 1).unwrap();
    let overlay = OverlayProvider::new(
        meta,
        txg,
        layout,
        fast_path,
        dirty,
        caps,
        quota.clone(),
        handles,
        zip_lower,
        OverlayCopyUpMode::ExtentCopyUp,
    );
    let ws_id = WorkspaceId(1);
    quota.register_workspace(ws_id, QuotaConfig::default());
    let ws = Workspace {
        id: ws_id,
        volume_id: VolumeId(1),
        branch_id: br,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Portable),
        capabilities: CapabilitySet::read_write(),
        quota: QuotaConfig::default(),
        ephemeral: false,
    };
    let sess = Session {
        id: SessionId(1),
        workspace_id: ws_id,
        caller_identity: "zip-overlay".into(),
    };
    let h = overlay
        .open(&ws, &sess, "/raw.bin", OpenFlags::read_write(), 0o644, 10)
        .unwrap();
    overlay.write_at_scoped(&ws, &sess, h.id, 0, b"XXXX").unwrap();
    let content = overlay.read_at_scoped(&ws, &sess, h.id, 0, 16).unwrap();
    assert_eq!(content.as_ref(), b"XXXX456789abcdef");
    overlay.close_scoped(&ws, &sess, h.id, 11).unwrap();
}

#[test]
fn external_mount_backend_probes_and_fails_closed() {
    let dir = tempdir().unwrap();
    let missing = dir.path().join("unmounted_smb_share");
    let err = ExternalMountBackend::open(
        &missing,
        ExternalMountProtocol::Smb,
        DurabilityMode::Writeback,
        PoolReservesConfig::default(),
        false,
    )
    .err()
    .expect("missing mount must fail closed");
    assert!(matches!(err, FsError::CapabilityUnsupported(_)));

    let mounted = dir.path().join("mounted_nfs");
    std::fs::create_dir_all(&mounted).unwrap();
    std::fs::write(mounted.join("seed.txt"), b"external-seed").unwrap();

    // Requiring actual OS network fs when dir is local fails closed (INV-025)
    let err_net = ExternalMountBackend::open(
        &mounted,
        ExternalMountProtocol::Nfs,
        DurabilityMode::Writeback,
        PoolReservesConfig::default(),
        true,
    )
    .err()
    .expect("non-network path fails when require_network_share=true");
    assert!(matches!(err_net, FsError::CapabilityUnsupported(_)));

    let ext = ExternalMountBackend::open(
        &mounted,
        ExternalMountProtocol::PosixMount,
        DurabilityMode::Durable,
        PoolReservesConfig::default(),
        false,
    )
    .unwrap();
    assert!(ext.capabilities().supports_remote_blob);
    assert!(!ext.capabilities().shared_transaction_domain);
    let bid = ext.allocate_blob_id();
    let loc = ext
        .write_blob(bid, b"ext-blob-data", ReserveClass::UserWrite)
        .unwrap();
    ext.verify_blob(&loc).unwrap();
    assert_eq!(
        ext.read_blob_range(&loc, 4, 4).unwrap().as_ref(),
        b"blob"
    );

    let lower = ExternalMountFrozenLower::open(&ext).unwrap();
    let seed_ino = lower.lookup(lower.root_inode(), "seed.txt").unwrap().unwrap();
    assert_eq!(
        lower.read_range(seed_ino, 0, 32).unwrap().as_ref(),
        b"external-seed"
    );
}

#[test]
fn io_submission_ring_enforces_inv021_quota_and_inv029_epoch() {
    let dir = tempdir().unwrap();
    let meta = Arc::new(
        RouteDMetadataStore::open_dir(&dir.path().join("meta"), PoolId(1), DurabilityMode::Writeback, 64)
            .unwrap(),
    );
    let pack = Arc::new(
        PackSegmentStore::open_dir(
            &dir.path().join("pack"),
            PackConfig {
                durability: DurabilityMode::Writeback,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let txg = Arc::new(
        TxgCoordinator::new(
            meta.clone(),
            pack.clone(),
            TxgConfig {
                profile: FilesystemProfile::DurableStorage,
                default_durability: DurabilityMode::Writeback,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let quota = Arc::new(DualTrackQuota::new(32));
    let caps = Arc::new(CapabilityRegistry::new());
    let dirty = Arc::new(DirtyBufferManager::new(quota.clone()));
    let cache = Arc::new(L1ImmutableBlobCache::default());
    let pins = Arc::new(ReaderPinRegistry::new());
    let layout = Arc::new(
        FileLayoutEngine::new(LayoutConfig::default(), meta.clone(), pack, cache, pins).unwrap(),
    );
    let handles = Arc::new(HandleRegistry::new());
    let fast_path = Arc::new(HandleFastPath::new(
        meta.clone(),
        txg.clone(),
        layout.clone(),
        dirty.clone(),
        caps.clone(),
        quota.clone(),
        handles.clone(),
    ));
    let provider = ManagedProvider::new(
        meta.clone(),
        txg,
        layout,
        fast_path.clone(),
        dirty,
        caps,
        quota.clone(),
        handles,
    );

    let (br, base_commit) = meta.init_volume(VolumeId(1), 0o755, 1).unwrap();
    let ws_id = WorkspaceId(9);
    let qcfg = QuotaConfig {
        max_logical_bytes: Some(1024),
        max_inodes: Some(16),
        max_exclusive_write_bytes: Some(1024),
        max_dirty_bytes: 1024,
        max_concurrent_ops: 16,
    };
    quota.register_workspace(ws_id, qcfg.clone());
    let ws = Workspace {
        id: ws_id,
        volume_id: VolumeId(1),
        branch_id: br,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Native),
        capabilities: CapabilitySet::read_write(),
        quota: qcfg,
        ephemeral: false,
    };
    let sess = Session {
        id: SessionId(9),
        workspace_id: ws_id,
        caller_identity: "ring-tester".into(),
    };
    provider.create_file(&ws, &sess, "/ring.bin", 0o644, 10).unwrap();
    let h = provider
        .open(&ws, &sess, "/ring.bin", OpenFlags::read_write(), 0o644, 11)
        .unwrap();

    let pool = RegisteredBufferPool::new(RegisteredBufferConfig {
        slot_count: 3,
        slot_size: 2048,
    })
    .unwrap();
    let ring = IoSubmissionRing::new(4).unwrap();

    // Batch 1: write 512 bytes + read back + exceed 1024-byte quota mid-batch
    let mut wbuf1 = pool.acquire().unwrap();
    wbuf1.as_mut_slice()[..512].fill(b'A');
    let rbuf = pool.acquire().unwrap();
    let mut wbuf2 = pool.acquire().unwrap();
    wbuf2.as_mut_slice()[..1024].fill(b'B');

    ring.enqueue(IoOp::Write {
        handle_id: h.id,
        offset: 0,
        data_len: 512,
        buffer: wbuf1,
    })
    .unwrap();
    ring.enqueue(IoOp::Read {
        handle_id: h.id,
        offset: 0,
        len: 512,
        buffer: rbuf,
    })
    .unwrap();
    ring.enqueue(IoOp::Write {
        handle_id: h.id,
        offset: 512,
        data_len: 1024,
        buffer: wbuf2,
    })
    .unwrap();

    let res = ring.submit_and_drain(&fast_path, Some((ws.id, sess.id)));
    assert_eq!(res.len(), 3);
    assert!(matches!(res[0].result, Ok(IoCompletionResult::Written(512))));
    match &res[1].result {
        Ok(IoCompletionResult::Read { bytes_read, buffer }) => {
            assert_eq!(*bytes_read, 512);
            assert!(buffer.as_slice()[..512].iter().all(|&b| b == b'A'));
        }
        other => panic!("unexpected read result: {:?}", other),
    }
    assert!(matches!(
        res[2].result,
        Err(FsError::QuotaExceeded(_))
    ));

    // Rollback branch -> ring ops using stale handle MUST return StaleEpoch (INV-029)
    meta.rollback_branch(br, base_commit, now_unix_ns()).unwrap();
    let rbuf_stale = pool.acquire().unwrap();
    ring.enqueue(IoOp::Read {
        handle_id: h.id,
        offset: 0,
        len: 64,
        buffer: rbuf_stale,
    })
    .unwrap();
    let stale_res = ring.submit_and_drain(&fast_path, Some((ws.id, sess.id)));
    assert!(matches!(stale_res[0].result, Err(FsError::StaleEpoch)));
    assert!(pool.stats().pool_reuses >= 1);
}
