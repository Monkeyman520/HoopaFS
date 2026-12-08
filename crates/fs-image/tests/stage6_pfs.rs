use fs_core::{
    AuditAction, AuditSink, CapabilitySet, CipherSuite, CompressionAlgorithm, CompressionPolicy,
    DurabilityMode, EncryptionPolicy, EncryptionScope, FilesystemProfile, FilesystemProvider,
    FrozenLower, FsError, KdfParams, LayoutConfig, OverlayCopyUpMode, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId, VolumeId, WorkspaceId,
};
use fs_crypto::{MemoryAuditSink, PassphraseKeyProvider};
use fs_image::{
    DiskBlockCache, ExportOptions, FEATURE_P1_COMPRESSED, FEATURE_P1_ENCRYPTED, HttpRangeSource,
    ImageViewSelector, OpenDalRangeSource, PFS_BLOCK_SIZE, PfsByteSource, PortableImageLower,
    RestoreOptions, export_directory, inspect_image, inspect_image_with_keys,
    restore_to_directory, verify_image, verify_image_with_keys,
};
use fs_storage::{MockS3Server, OpenDalServiceConfig, PoolOpenOptions, StorageBackendKind, open_pool};
use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::fs;
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn pfs_lz4_zstd_plain_and_compress_then_encrypt_with_legacy_compat() {
    let tmp = tempdir().unwrap();
    let src_dir = tmp.path().join("src");
    fs::create_dir_all(src_dir.join("nested")).unwrap();

    // Multi-block compressible payload + random incompressible block + tiny inline file
    let compressible = b"HoopaFS Stage 6 compressed PFS deterministic payload line!\n"
        .iter()
        .copied()
        .cycle()
        .take(160 * 1024)
        .collect::<Vec<u8>>();
    let mut random_data = vec![0u8; 80 * 1024];
    ChaCha8Rng::seed_from_u64(42).fill_bytes(&mut random_data);

    fs::write(src_dir.join("nested/logs.txt"), &compressible).unwrap();
    fs::write(src_dir.join("random.bin"), &random_data).unwrap();
    fs::write(src_dir.join("tiny.txt"), b"hello-stage6").unwrap();

    // 1. Legacy Stage 3-5 uncompressed export still sets no P1_COMPRESSED bit
    let legacy_pfs = tmp.path().join("legacy.pfs");
    let leg_res = export_directory(&src_dir, &legacy_pfs, &ExportOptions::default()).unwrap();
    assert!(!leg_res.header.is_compressed());
    assert!(verify_image(&legacy_pfs).unwrap().blocks_verified >= 1);
    let leg_restore = tmp.path().join("leg_restore");
    restore_to_directory(&legacy_pfs, &leg_restore, &RestoreOptions::default()).unwrap();
    assert_eq!(fs::read(leg_restore.join("nested/logs.txt")).unwrap(), compressible);

    // 2. LZ4 and Zstd plain compressed export/verify/restore + skip heuristic
    for policy in [CompressionPolicy::lz4(), CompressionPolicy::zstd(3)] {
        let comp_pfs = tmp.path().join(format!("comp_{:?}.pfs", policy.algorithm));
        let exp = export_directory(
            &src_dir,
            &comp_pfs,
            &ExportOptions {
                compression: Some(policy.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(exp.header.is_compressed());
        assert_ne!(exp.header.incompat_features & FEATURE_P1_COMPRESSED, 0);
        assert!(
            exp.header.data_len < exp.manifest.total_unique_data_bytes,
            "compressed data_len {} should be smaller than raw {}",
            exp.header.data_len,
            exp.manifest.total_unique_data_bytes
        );
        assert!(
            exp.manifest
                .compressed_blocks
                .iter()
                .any(|b| b.algorithm == CompressionAlgorithm::None),
            "incompressible random block should automatically fall back to CompressionAlgorithm::None"
        );
        assert!(
            exp.manifest
                .compressed_blocks
                .iter()
                .any(|b| b.algorithm == policy.algorithm)
        );

        let ins = inspect_image(&comp_pfs).unwrap();
        assert_eq!(ins.header.data_len, exp.header.data_len);
        let ver = verify_image(&comp_pfs).unwrap();
        assert_eq!(ver.blocks_verified, exp.manifest.compressed_blocks.len());

        let restored = tmp.path().join(format!("restored_{:?}", policy.algorithm));
        restore_to_directory(&comp_pfs, &restored, &RestoreOptions::default()).unwrap();
        assert_eq!(fs::read(restored.join("nested/logs.txt")).unwrap(), compressible);
        assert_eq!(fs::read(restored.join("random.bin")).unwrap(), random_data);
        assert_eq!(fs::read(restored.join("tiny.txt")).unwrap(), b"hello-stage6");
    }

    // 3. Compress-then-Encrypt (Zstd + XChaCha20Poly1305)
    let enc_comp_pfs = tmp.path().join("enc_comp.pfs");
    let kp = Arc::new(PassphraseKeyProvider::with_kdf(
        "stage6-secret",
        KdfParams::fast_for_tests(),
    ));
    let enc_res = export_directory(
        &src_dir,
        &enc_comp_pfs,
        &ExportOptions {
            compression: Some(CompressionPolicy::zstd(3)),
            encryption: Some(EncryptionPolicy {
                scope: EncryptionScope::FullEncryption,
                cipher: CipherSuite::XChaCha20Poly1305,
                kdf: KdfParams::fast_for_tests(),
                block_size: PFS_BLOCK_SIZE,
            }),
            key_providers: vec![kp.clone()],
            ..Default::default()
        },
    )
    .unwrap();
    assert!(enc_res.header.is_compressed());
    assert!(enc_res.header.is_encrypted());
    assert_ne!(
        enc_res.header.incompat_features & (FEATURE_P1_COMPRESSED | FEATURE_P1_ENCRYPTED),
        0
    );

    // Locked inspect succeeds without revealing tree; locked verify fails closed
    let locked_ins = inspect_image(&enc_comp_pfs).unwrap();
    assert!(locked_ins.encrypted && !locked_ins.unlocked);
    assert!(matches!(verify_image(&enc_comp_pfs), Err(FsError::KeyLocked(_))));

    let unlocked_ins = inspect_image_with_keys(&enc_comp_pfs, &[kp.clone()], None).unwrap();
    assert!(unlocked_ins.unlocked);
    let ver = verify_image_with_keys(&enc_comp_pfs, &[kp.clone()], None).unwrap();
    assert!(ver.decrypted_verified);
    assert_eq!(ver.blocks_verified, enc_res.manifest.compressed_blocks.len());

    let enc_restored = tmp.path().join("enc_restored");
    restore_to_directory(
        &enc_comp_pfs,
        &enc_restored,
        &RestoreOptions {
            key_providers: vec![kp.clone()],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(fs::read(enc_restored.join("nested/logs.txt")).unwrap(), compressible);
    assert_eq!(fs::read(enc_restored.join("random.bin")).unwrap(), random_data);
}

#[test]
fn remote_pfs_http_and_opendal_range_read_merkle_verify_cache_and_overlay() {
    let tmp = tempdir().unwrap();
    let src_dir = tmp.path().join("remote_src");
    fs::create_dir_all(&src_dir).unwrap();

    // Generate 3 distinct files > 64 KiB each so reading file C only fetches a bounded subset of blocks.
    let a_bytes = vec![b'A'; 140 * 1024];
    let b_bytes = vec![b'B'; 140 * 1024];
    let c_bytes = b"Target C unique content block payload!\n"
        .iter()
        .copied()
        .cycle()
        .take(70 * 1024)
        .collect::<Vec<u8>>();
    fs::write(src_dir.join("alpha.dat"), &a_bytes).unwrap();
    fs::write(src_dir.join("beta.dat"), &b_bytes).unwrap();
    fs::write(src_dir.join("gamma.dat"), &c_bytes).unwrap();

    let pfs_path = tmp.path().join("remote.pfs");
    let kp = Arc::new(PassphraseKeyProvider::with_kdf(
        "remote-secret",
        KdfParams::fast_for_tests(),
    ));
    let exp = export_directory(
        &src_dir,
        &pfs_path,
        &ExportOptions {
            compression: Some(CompressionPolicy::lz4()),
            encryption: Some(EncryptionPolicy {
                scope: EncryptionScope::FullEncryption,
                cipher: CipherSuite::Aes256Gcm,
                kdf: KdfParams::fast_for_tests(),
                block_size: PFS_BLOCK_SIZE,
            }),
            key_providers: vec![kp.clone()],
            ..Default::default()
        },
    )
    .unwrap();
    let raw_pfs = fs::read(&pfs_path).unwrap();

    let mock_s3 = MockS3Server::start().unwrap();
    mock_s3.put_raw("images", "stage6/remote.pfs", raw_pfs.clone());
    let disk_cache = Arc::new(DiskBlockCache::open(tmp.path().join("disk_cache")).unwrap());

    // 1. Mount via HttpRangeSource against MockS3Server (zero bulk data bytes fetched at mount)
    let url = format!("{}/images/stage6/remote.pfs", mock_s3.endpoint_url());
    let http_src: Arc<dyn PfsByteSource> = Arc::new(HttpRangeSource::open(&url).unwrap());
    let http_lower = PortableImageLower::open_source(
        http_src,
        ImageViewSelector::Default,
        1024 * 1024,
        Some(Arc::clone(&disk_cache)),
        &[kp.clone()],
        None,
    )
    .unwrap();
    assert_eq!(http_lower.telemetry().data_bytes_read, 0);

    // Reading only gamma.dat fetches far fewer data bytes than full unique data
    let gamma_ino = http_lower.lookup(ROOT_INODE_ID, "gamma.dat").unwrap().unwrap();
    let got_gamma = http_lower.read_range(gamma_ino, 0, c_bytes.len()).unwrap();
    assert_eq!(got_gamma.as_ref(), c_bytes.as_slice());
    let tel = http_lower.telemetry();
    assert!(tel.data_bytes_read > 0);
    assert!(tel.data_bytes_read < exp.manifest.total_unique_data_bytes);
    assert!(tel.block_verifications >= 1);
    assert!(disk_cache.writes() >= 1);

    // 2. Remount via OpenDalRangeSource (S3 config) sharing DiskBlockCache -> 0 new remote data GETs for gamma!
    let s3_cfg = OpenDalServiceConfig::S3 {
        bucket: "images".into(),
        endpoint: mock_s3.endpoint_url(),
        region: "us-east-1".into(),
        root: "stage6".into(),
        access_key_id: "ak".into(),
        secret_access_key: "sk".into(),
    };
    let opendal_src: Arc<dyn PfsByteSource> =
        Arc::new(OpenDalRangeSource::from_config(&s3_cfg, "remote.pfs").unwrap());
    let sink_concrete = Arc::new(MemoryAuditSink::new(64));
    let opendal_lower = Arc::new(
        PortableImageLower::open_source(
            opendal_src,
            ImageViewSelector::Default,
            1024 * 1024,
            Some(Arc::clone(&disk_cache)),
            &[kp.clone()],
            Some(sink_concrete.clone()),
        )
        .unwrap(),
    );
    let gets_before = mock_s3.get_count();
    let got_gamma2 = opendal_lower
        .read_range(
            opendal_lower.lookup(ROOT_INODE_ID, "gamma.dat").unwrap().unwrap(),
            0,
            c_bytes.len(),
        )
        .unwrap();
    assert_eq!(got_gamma2.as_ref(), c_bytes.as_slice());
    assert_eq!(mock_s3.get_count(), gets_before);
    assert_eq!(opendal_lower.telemetry().data_bytes_read, 0);

    // 3. FrozenLowerOverlay CoW writes on top of remote .pfs
    let core = open_pool(
        StorageBackendKind::Memory,
        PoolOpenOptions {
            pool_id: PoolId(1),
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Volatile,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig::default(),
            l1_cache_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        br,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(1), WorkspaceId(1), "overlay-user");
    let dyn_lower: Arc<dyn FrozenLower> = opendal_lower.clone();
    let ov = core.open_overlay_provider(br, dyn_lower, OverlayCopyUpMode::ExtentCopyUp);
    ov.write_file(&ws, &sess, "/gamma.dat", b"PATCHED", 2)
        .unwrap();
    let patched = ov.read_file(&ws, &sess, "/gamma.dat").unwrap();
    assert_eq!(&patched[..7], b"PATCHED");

    // 4. Tampering 1 byte inside data region on remote S3 is caught in O(log N) by Merkle verify BEFORE decrypt/decompress
    let first_blk_offset = exp.header.data_offset as usize + 2;
    mock_s3
        .tamper_byte("images", "stage6/remote.pfs", first_blk_offset)
        .unwrap();
    let empty_disk_cache = Arc::new(DiskBlockCache::open(tmp.path().join("disk_cache2")).unwrap());
    let opendal_src2: Arc<dyn PfsByteSource> =
        Arc::new(OpenDalRangeSource::from_config(&s3_cfg, "remote.pfs").unwrap());
    let tampered_lower = PortableImageLower::open_source(
        opendal_src2,
        ImageViewSelector::Default,
        1024 * 1024,
        Some(empty_disk_cache),
        &[kp],
        Some(sink_concrete.clone()),
    )
    .unwrap();
    let alpha_ino = tampered_lower.lookup(ROOT_INODE_ID, "alpha.dat").unwrap().unwrap();
    let res = tampered_lower.read_range(alpha_ino, 0, 1024);
    assert!(matches!(res, Err(FsError::CorruptionDetected(_))));
    assert!(
        sink_concrete
            .recent(16)
            .unwrap()
            .iter()
            .any(|e| e.action == AuditAction::IntegrityTamper)
    );
}
