use fs_core::{
    AuditAction, AuditOutcome, AuditSink, BlobStore, CapabilitySet, CipherSuite, CommitOutcome,
    DurabilityDevice, DurabilityMode, EncryptionPolicy, EncryptionScope, FilesystemProfile,
    FilesystemProvider, FsError, Generation, InodeId, InodeMeta, KdfParams, MetaOp,
    MetadataStore, MutationPlan, OpenFlags, OperationId, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, ReadCheck, ReserveClass, SessionId,
    SharedKeyProvider, VolumeId, WorkspaceId, XattrSetFlags,
};
use fs_crypto::{
    FileEnvelopeKmsProvider, InMemoryNonceAuditRecorder, KmsKeyProvider, MemoryAuditSink,
    OsKeychainProvider, PassphraseKeyProvider,
};
use fs_storage::builder::open_pool_with_crypto;
use fs_storage::live_image::LiveImageCryptoConfig;
use fs_storage::{
    DualRegionContainer, FaultInjectingDevice, FaultProfile, MetadataBackendKind, PoolOpenOptions,
    RedbSingleFileStore, StorageBackendKind, open_pool,
};
use std::sync::Arc;
use tempfile::tempdir;

fn make_passphrase_cfg(
    pass: &str,
    cipher: CipherSuite,
    audit: Option<Arc<MemoryAuditSink>>,
    nonce_rec: Option<Arc<InMemoryNonceAuditRecorder>>,
) -> LiveImageCryptoConfig {
    let provider: SharedKeyProvider = Arc::new(PassphraseKeyProvider::with_kdf(
        pass,
        KdfParams::fast_for_tests(),
    ));
    LiveImageCryptoConfig {
        policy: EncryptionPolicy {
            scope: EncryptionScope::FullEncryption,
            cipher,
            kdf: KdfParams::fast_for_tests(),
            ..Default::default()
        },
        key_providers: vec![provider],
        audit: audit.map(|a| a as _),
        nonce_recorder: nonce_rec.map(|r| r as _),
    }
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

#[derive(Clone, Copy, Debug)]
enum EngineKind {
    DualRegion,
    RedbSingle,
}

#[test]
fn encrypted_live_images_full_crud_snapshot_branch_rollback_and_zero_plaintext_leak() {
    for engine in [EngineKind::DualRegion, EngineKind::RedbSingle] {
        for cipher in [CipherSuite::XChaCha20Poly1305, CipherSuite::Aes256Gcm] {
            let dir = tempdir().unwrap();
            let img_path = dir.path().join("work.img");
            let audit = Arc::new(MemoryAuditSink::new(128));
            let nonce_rec = Arc::new(InMemoryNonceAuditRecorder::new());

            let kind = match engine {
                EngineKind::DualRegion => StorageBackendKind::DualRegionImage {
                    path: img_path.clone(),
                },
                EngineKind::RedbSingle => StorageBackendKind::RedbSingleFile {
                    path: img_path.clone(),
                    inline_threshold: Some(1024),
                },
            };

            let opts = PoolOpenOptions {
                pool_id: PoolId(77),
                profile: FilesystemProfile::SecureWorkspace,
                durability: DurabilityMode::Durable,
                reserves: PoolReservesConfig::default(),
                layout: Default::default(),
                l1_cache_bytes: 4 * 1024 * 1024,
            };

            let cfg = make_passphrase_cfg(
                "correct-horse-battery-staple",
                cipher,
                Some(audit.clone()),
                Some(nonce_rec.clone()),
            );

            let core = open_pool_with_crypto(kind.clone(), opts.clone(), Some(cfg)).unwrap();
            assert!(core.meta().capabilities().supports_full_encryption);
            assert!(core.blob().capabilities().supports_full_encryption);

            let vol = VolumeId(1);
            let (main_br, init_commit) = core.init_volume(vol, 0o755).unwrap();
            let ws = core.open_workspace(
                WorkspaceId(1),
                vol,
                main_br,
                ROOT_INODE_ID,
                PortabilityProfile::Native,
                CapabilitySet::read_write(),
                QuotaConfig::default(),
                false,
            );
            let sess = core.new_session(SessionId(1), ws.id, "alice");
            let fs = core.fs();

            fs.mkdir(&ws, &sess, "/secrets", 0o755, 1).unwrap();

            // Inline file
            fs.create_file(&ws, &sess, "/secrets/inline_token.txt", 0o600, 2)
                .unwrap();
            let inline_secret = b"SECRET_INLINE_CREDENTIAL_999";
            fs.write_file(&ws, &sess, "/secrets/inline_token.txt", inline_secret, 3)
                .unwrap();

            // Large blob file (> 128 KiB)
            fs.create_file(&ws, &sess, "/secrets/vault_blob.bin", 0o600, 4)
                .unwrap();
            let mut large_payload = vec![0xA5u8; 131_072];
            let blob_marker = b"CONFIDENTIAL_BLOB_SECRET_XYZ_123";
            large_payload[0..blob_marker.len()].copy_from_slice(blob_marker);
            large_payload[65_536..65_536 + blob_marker.len()].copy_from_slice(blob_marker);
            fs.write_file(&ws, &sess, "/secrets/vault_blob.bin", &large_payload, 5)
                .unwrap();

            // Symlink & Xattr
            fs.symlink(
                &ws,
                &sess,
                "/secrets/alias_link",
                "/target/secret_symlink_destination",
                6,
            )
            .unwrap();
            fs.setxattr(
                &ws,
                &sess,
                "/secrets/inline_token.txt",
                "user.secret_xattr_key",
                b"SECRET_XATTR_PAYLOAD_ABC",
                XattrSetFlags::Default,
                7,
            )
            .unwrap();

            let snap = core
                .ver()
                .create_snapshot(vol, main_br, "snap1".into(), true, 8)
                .unwrap();
            let feat_br = core
                .ver()
                .create_branch(vol, "feature".into(), snap.commit_id, 9)
                .unwrap();

            // Mutate feature branch & rollback main branch
            let ws_feat = core.open_workspace(
                WorkspaceId(2),
                vol,
                feat_br.id,
                ROOT_INODE_ID,
                PortabilityProfile::Native,
                CapabilitySet::read_write(),
                QuotaConfig::default(),
                false,
            );
            let sess_feat = core.new_session(SessionId(2), ws_feat.id, "bob");
            fs.create_file(&ws_feat, &sess_feat, "/secrets/branch_only.txt", 0o644, 10)
                .unwrap();
            fs.write_file(
                &ws_feat,
                &sess_feat,
                "/secrets/branch_only.txt",
                b"BRANCH_SECRET_DATA",
                11,
            )
            .unwrap();

            let _ = core.ver().rollback(main_br, init_commit, 12).unwrap();
            assert!(matches!(
                fs.lookup(&ws, &sess, "/secrets/inline_token.txt"),
                Err(FsError::NotFound)
            ));

            core.blob().sync_staged().unwrap();
            core.meta().sync_durable().unwrap();
            drop(core);

            // Binary disk scan of work.img: ZERO plaintext filenames, symlink targets, xattrs, or file content!
            let raw_disk = std::fs::read(&img_path).unwrap();
            assert!(!raw_disk.is_empty());
            let forbidden: &[&[u8]] = &[
                b"secrets",
                b"inline_token.txt",
                b"vault_blob.bin",
                b"alias_link",
                b"branch_only.txt",
                b"SECRET_INLINE_CREDENTIAL_999",
                b"CONFIDENTIAL_BLOB_SECRET_XYZ_123",
                b"/target/secret_symlink_destination",
                b"user.secret_xattr_key",
                b"SECRET_XATTR_PAYLOAD_ABC",
                b"BRANCH_SECRET_DATA",
                b"snap1",
                b"feature",
                b"st005_state",
                b"st005_blobs",
            ];
            for needle in forbidden {
                assert!(
                    !contains_subslice(&raw_disk, needle),
                    "plaintext leak detected in {:?} ({:?}): {:?}",
                    engine,
                    cipher,
                    String::from_utf8_lossy(needle)
                );
            }

            // Reopen encrypted pool and verify snapshots + feature branch intact
            let cfg2 = make_passphrase_cfg(
                "correct-horse-battery-staple",
                cipher,
                Some(audit.clone()),
                Some(nonce_rec.clone()),
            );
            let reopened = open_pool_with_crypto(kind, opts, Some(cfg2)).unwrap();
            let branches = reopened.meta().list_branches(vol).unwrap();
            let feat_meta = branches.iter().find(|b| b.name == "feature").unwrap();
            let ws2 = reopened.open_workspace(
                WorkspaceId(3),
                vol,
                feat_meta.id,
                ROOT_INODE_ID,
                PortabilityProfile::Native,
                CapabilitySet::read_write(),
                QuotaConfig::default(),
                false,
            );
            let sess2 = reopened.new_session(SessionId(3), ws2.id, "alice");
            let fs2 = reopened.fs();

            assert_eq!(
                fs2.read_file(&ws2, &sess2, "/secrets/inline_token.txt")
                    .unwrap()
                    .as_ref(),
                inline_secret
            );
            assert_eq!(
                fs2.read_file(&ws2, &sess2, "/secrets/branch_only.txt")
                    .unwrap()
                    .as_ref(),
                b"BRANCH_SECRET_DATA"
            );

            let rh_blob = fs2
                .open(
                    &ws2,
                    &sess2,
                    "/secrets/vault_blob.bin",
                    OpenFlags::read_only(),
                    0o600,
                    20,
                )
                .unwrap();
            assert_eq!(
                fs2.fast_path()
                    .read_at(rh_blob.id, 0, blob_marker.len())
                    .unwrap()
                    .as_ref(),
                blob_marker
            );
            assert_eq!(
                fs2.fast_path()
                    .read_at(rh_blob.id, 65_536, blob_marker.len())
                    .unwrap()
                    .as_ref(),
                blob_marker
            );
            fs2.close(rh_blob.id, 21).unwrap();

            assert_eq!(
                fs2.readlink(&ws2, &sess2, "/secrets/alias_link").unwrap(),
                "/target/secret_symlink_destination"
            );
            assert_eq!(
                fs2.getxattr(
                    &ws2,
                    &sess2,
                    "/secrets/inline_token.txt",
                    "user.secret_xattr_key"
                )
                .unwrap(),
                b"SECRET_XATTR_PAYLOAD_ABC"
            );

            audit.verify_chain().unwrap();
            assert!(nonce_rec.recorded_count() > 0);
        }
    }
}

fn run_crash_campaign<S, F>(
    engine: EngineKind,
    cipher: CipherSuite,
    dev: Arc<FaultInjectingDevice>,
    nonce_rec: Arc<InMemoryNonceAuditRecorder>,
    audit: Arc<MemoryAuditSink>,
    open_fn: F,
) where
    S: MetadataStore + BlobStore,
    F: Fn() -> (S, u64),
{
    let vol = VolumeId(1);
    let mut committed_blobs = Vec::new();
    let (store, ep1) = open_fn();
    assert_eq!(ep1, 1);
    let (br, _) = store.init_volume(vol, 0o755, 1).unwrap();
    drop(store);

    let mut expected_epoch = 1u64;

    for cycle in 1..=3u64 {
        let (store, ep) = open_fn();
        expected_epoch += 1;
        assert_eq!(
            ep, expected_epoch,
            "recovery must atomically bump key_epoch on {:?} ({:?})",
            engine, cipher
        );

        for (idx, loc) in committed_blobs.iter().enumerate() {
            let expected_name = format!("durable_{}.bin", idx + 1);
            assert!(
                store
                    .lookup_dentry(br, ROOT_INODE_ID, &expected_name)
                    .unwrap()
                    .is_some(),
                "missing durable file {expected_name} after crash cycle {cycle}"
            );
            let got = store.read_blob(loc).unwrap();
            assert_eq!(got.as_ref(), vec![(idx as u8) + 0x10; 4096].as_slice());
        }
        for prev in 1..cycle {
            let uncomm = format!("uncommitted_{prev}.bin");
            assert_eq!(
                store.lookup_dentry(br, ROOT_INODE_ID, &uncomm).unwrap(),
                None,
                "uncommitted file {uncomm} leaked across crash!"
            );
        }

        // Commit durable blob + metadata
        let b_id = store.allocate_blob_id();
        let payload = vec![(cycle as u8) + 0x10 - 1; 4096];
        let loc = store
            .write_blob(b_id, &payload, ReserveClass::UserWrite)
            .unwrap();
        store.sync_staged().unwrap();

        let bmeta = store.get_branch(br).unwrap().unwrap();
        let ino = InodeId(store.allocate_ids(1).unwrap());
        let mut fmeta = InodeMeta::new_file(ino, Generation(1), 0o644, 100 + cycle);
        fmeta.size = payload.len() as u64;
        let fname = format!("durable_{cycle}.bin");
        let ops = vec![
            MetaOp::PutInode(fmeta),
            MetaOp::PutDentry {
                parent: ROOT_INODE_ID,
                name: fname.clone(),
                target: ino,
            },
        ];
        let checks = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, fname)];
        let digest = MutationPlan::compute_digest(br, bmeta.epoch, &checks, &ops);
        let out = store
            .apply_plan(MutationPlan {
                op_id: OperationId(cycle * 100),
                payload_digest: digest,
                branch_id: br,
                expected_epoch: bmeta.epoch,
                durability: DurabilityMode::Durable,
                checks,
                ops,
            })
            .unwrap();
        assert!(matches!(out, CommitOutcome::Committed { .. }));
        store.sync_durable().unwrap();
        committed_blobs.push(loc);

        // Uncommitted Writeback + staged blob WITHOUT syncing!
        let ub_id = store.allocate_blob_id();
        let _uloc = store
            .write_blob(ub_id, &[0xEE; 8192], ReserveClass::UserWrite)
            .unwrap();
        let bmeta2 = store.get_branch(br).unwrap().unwrap();
        let uino = InodeId(store.allocate_ids(1).unwrap());
        let ufmeta = InodeMeta::new_file(uino, Generation(1), 0o644, 200 + cycle);
        let ufname = format!("uncommitted_{cycle}.bin");
        let uops = vec![
            MetaOp::PutInode(ufmeta),
            MetaOp::PutDentry {
                parent: ROOT_INODE_ID,
                name: ufname,
                target: uino,
            },
        ];
        let udigest = MutationPlan::compute_digest(br, bmeta2.epoch, &[], &uops);
        store
            .apply_plan(MutationPlan {
                op_id: OperationId(cycle * 100 + 1),
                payload_digest: udigest,
                branch_id: br,
                expected_epoch: bmeta2.epoch,
                durability: DurabilityMode::Writeback,
                checks: vec![],
                ops: uops,
            })
            .unwrap();

        // Simulate abrupt power loss BEFORE Drop runs (so Database::drop never flushes uncommitted writes)
        dev.simulate_power_loss();
        std::mem::forget(store);
    }

    let (store, ep_final) = open_fn();
    assert_eq!(ep_final, expected_epoch + 1);
    for (idx, loc) in committed_blobs.iter().enumerate() {
        let expected_name = format!("durable_{}.bin", idx + 1);
        assert!(
            store
                .lookup_dentry(br, ROOT_INODE_ID, &expected_name)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store.read_blob(loc).unwrap().as_ref(),
            vec![(idx as u8) + 0x10; 4096].as_slice()
        );
    }
    assert_eq!(
        store
            .lookup_dentry(br, ROOT_INODE_ID, "uncommitted_3.bin")
            .unwrap(),
        None
    );

    let receipt = dev.receipt();
    assert_eq!(receipt.crashes_simulated, 3);
    assert!(
        receipt.torn_writes + receipt.reordered_writes + receipt.dropped_writes > 0,
        "fault harness should have injected faults: {receipt:?}"
    );
    assert!(nonce_rec.recorded_count() > 0);
    audit.verify_chain().unwrap();
}

#[test]
fn fault_injection_torn_write_reorder_crash_recovery_and_nonce_uniqueness() {
    for cipher in [CipherSuite::XChaCha20Poly1305, CipherSuite::Aes256Gcm] {
        let dev_dual = Arc::new(FaultInjectingDevice::new(FaultProfile {
            seed: 20261208,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.45,
            reorder_window: 3,
            bit_flip_prob: 0.0,
            drop_commit_ack_prob: 0.0,
            reserves: None,
        }));
        let nonce_dual = Arc::new(InMemoryNonceAuditRecorder::new());
        let audit_dual = Arc::new(MemoryAuditSink::new(256));
        run_crash_campaign(
            EngineKind::DualRegion,
            cipher,
            dev_dual.clone(),
            nonce_dual.clone(),
            audit_dual.clone(),
            || {
                let cfg = make_passphrase_cfg(
                    "crash-recovery-secret",
                    cipher,
                    Some(audit_dual.clone()),
                    Some(nonce_dual.clone()),
                );
                let s = DualRegionContainer::open_with_device_encrypted(
                    PoolId(99),
                    dev_dual.clone(),
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    cfg,
                )
                .unwrap();
                let ep = s.key_epoch().unwrap();
                (s, ep)
            },
        );

        let dev_redb = Arc::new(FaultInjectingDevice::new(FaultProfile {
            seed: 20261208,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.45,
            reorder_window: 3,
            bit_flip_prob: 0.0,
            drop_commit_ack_prob: 0.0,
            reserves: None,
        }));
        let nonce_redb = Arc::new(InMemoryNonceAuditRecorder::new());
        let audit_redb = Arc::new(MemoryAuditSink::new(256));
        run_crash_campaign(
            EngineKind::RedbSingle,
            cipher,
            dev_redb.clone(),
            nonce_redb.clone(),
            audit_redb.clone(),
            || {
                let cfg = make_passphrase_cfg(
                    "crash-recovery-secret",
                    cipher,
                    Some(audit_redb.clone()),
                    Some(nonce_redb.clone()),
                );
                let s = RedbSingleFileStore::open_with_device_encrypted(
                    PoolId(99),
                    dev_redb.clone(),
                    None,
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    cfg,
                )
                .unwrap();
                let ep = s.key_epoch().unwrap();
                (s, ep)
            },
        );
    }
}

#[test]
fn wrong_credentials_tamper_detection_and_multi_slot_rotation() {
    for engine in [EngineKind::DualRegion, EngineKind::RedbSingle] {
        let dir = tempdir().unwrap();
        let img_path = dir.path().join("work.img");
        let audit = Arc::new(MemoryAuditSink::new(128));
        let kms = Arc::new(FileEnvelopeKmsProvider::in_memory());
        kms.create_key("kek-1").unwrap();
        let kms_provider = KmsKeyProvider::new(kms.clone(), "kek-1");

        let cfg_init = make_passphrase_cfg(
            "initial-passphrase",
            CipherSuite::XChaCha20Poly1305,
            Some(audit.clone()),
            None,
        );

        let blob_loc = match engine {
            EngineKind::DualRegion => {
                let store = DualRegionContainer::open_file_encrypted(
                    &img_path,
                    PoolId(5),
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    cfg_init,
                )
                .unwrap();
                let bid = store.allocate_blob_id();
                let loc = store
                    .write_blob(bid, b"tamper-protected-payload", ReserveClass::UserWrite)
                    .unwrap();
                store.sync_staged().unwrap();
                store.sync_durable().unwrap();

                let slot2 = store.add_key_slot(&kms_provider, "kms-backup").unwrap();
                assert_eq!(slot2.slot_id, 2);
                store.revoke_key_slot(1).unwrap();
                loc
            }
            EngineKind::RedbSingle => {
                let store = RedbSingleFileStore::open_file_encrypted(
                    &img_path,
                    PoolId(5),
                    None,
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    cfg_init,
                )
                .unwrap();
                let bid = store.allocate_blob_id();
                let loc = store
                    .write_blob(bid, b"tamper-protected-payload", ReserveClass::UserWrite)
                    .unwrap();
                store.sync_staged().unwrap();
                store.sync_durable().unwrap();

                let slot2 = store.add_key_slot(&kms_provider, "kms-backup").unwrap();
                assert_eq!(slot2.slot_id, 2);
                store.revoke_key_slot(1).unwrap();
                loc
            }
        };

        // Old passphrase (slot 1) was revoked -> fails closed!
        let bad_cfg = make_passphrase_cfg(
            "initial-passphrase",
            CipherSuite::XChaCha20Poly1305,
            Some(audit.clone()),
            None,
        );
        let err = match engine {
            EngineKind::DualRegion => DualRegionContainer::open_file_encrypted(
                &img_path,
                PoolId(5),
                DurabilityMode::Durable,
                PoolReservesConfig::default(),
                bad_cfg,
            )
            .err()
            .unwrap(),
            EngineKind::RedbSingle => RedbSingleFileStore::open_file_encrypted(
                &img_path,
                PoolId(5),
                None,
                DurabilityMode::Durable,
                PoolReservesConfig::default(),
                bad_cfg,
            )
            .err()
            .unwrap(),
        };
        assert!(matches!(err, FsError::KeyLocked(_)));

        // Headless OS keychain provider fails closed with CapabilityUnsupported (INV-025)
        let headless_cfg = LiveImageCryptoConfig {
            policy: EncryptionPolicy::full_default(),
            key_providers: vec![Arc::new(OsKeychainProvider::headless())],
            audit: Some(audit.clone()),
            nonce_recorder: None,
        };
        let hc_err = match engine {
            EngineKind::DualRegion => DualRegionContainer::open_file_encrypted(
                &dir.path().join("headless_dual.img"),
                PoolId(6),
                DurabilityMode::Durable,
                PoolReservesConfig::default(),
                headless_cfg,
            )
            .err()
            .unwrap(),
            EngineKind::RedbSingle => RedbSingleFileStore::open_file_encrypted(
                &dir.path().join("headless_redb.img"),
                PoolId(6),
                None,
                DurabilityMode::Durable,
                PoolReservesConfig::default(),
                headless_cfg,
            )
            .err()
            .unwrap(),
        };
        assert!(matches!(hc_err, FsError::CapabilityUnsupported(_)));

        // Reopen with KMS provider (slot 2) succeeds & can rotate slot 2 -> new passphrase slot 3!
        let kms_cfg = LiveImageCryptoConfig {
            policy: EncryptionPolicy::full_default(),
            key_providers: vec![Arc::new(kms_provider.clone())],
            audit: Some(audit.clone()),
            nonce_recorder: None,
        };
        let rotated_pass = PassphraseKeyProvider::with_kdf(
            "rotated-passphrase",
            KdfParams::fast_for_tests(),
        );
        match engine {
            EngineKind::DualRegion => {
                let store = DualRegionContainer::open_file_encrypted(
                    &img_path,
                    PoolId(5),
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    kms_cfg,
                )
                .unwrap();
                assert_eq!(
                    store.read_blob(&blob_loc).unwrap().as_ref(),
                    b"tamper-protected-payload"
                );
                let s3 = store
                    .rotate_key_slot(2, &rotated_pass, "rotated-pass")
                    .unwrap();
                assert_eq!(s3.slot_id, 3);
            }
            EngineKind::RedbSingle => {
                let store = RedbSingleFileStore::open_file_encrypted(
                    &img_path,
                    PoolId(5),
                    None,
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    kms_cfg,
                )
                .unwrap();
                assert_eq!(
                    store.read_blob(&blob_loc).unwrap().as_ref(),
                    b"tamper-protected-payload"
                );
                let s3 = store
                    .rotate_key_slot(2, &rotated_pass, "rotated-pass")
                    .unwrap();
                assert_eq!(s3.slot_id, 3);
            }
        }

        // Wrong passphrase on rotated slot 3 -> DecryptionFailed
        let wrong_pass_cfg = make_passphrase_cfg(
            "wrong-passphrase",
            CipherSuite::XChaCha20Poly1305,
            Some(audit.clone()),
            None,
        );
        let wp_err = match engine {
            EngineKind::DualRegion => DualRegionContainer::open_file_encrypted(
                &img_path,
                PoolId(5),
                DurabilityMode::Durable,
                PoolReservesConfig::default(),
                wrong_pass_cfg,
            )
            .err()
            .unwrap(),
            EngineKind::RedbSingle => RedbSingleFileStore::open_file_encrypted(
                &img_path,
                PoolId(5),
                None,
                DurabilityMode::Durable,
                PoolReservesConfig::default(),
                wrong_pass_cfg,
            )
            .err()
            .unwrap(),
        };
        assert!(matches!(wp_err, FsError::DecryptionFailed(_)));

        // Tamper 1 byte of ciphertext on disk via FaultInjectingDevice and verify AEAD rejection
        let dev = Arc::new(FaultInjectingDevice::new(FaultProfile::default()));
        let t_cfg = make_passphrase_cfg(
            "tamper-key",
            CipherSuite::XChaCha20Poly1305,
            Some(audit.clone()),
            None,
        );
        match engine {
            EngineKind::DualRegion => {
                let store = DualRegionContainer::open_with_device_encrypted(
                    PoolId(10),
                    dev.clone(),
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    t_cfg,
                )
                .unwrap();
                let bid = store.allocate_blob_id();
                let loc = store
                    .write_blob(bid, b"auth-tag-must-catch-flip", ReserveClass::UserWrite)
                    .unwrap();
                store.sync_staged().unwrap();
                dev.inject_bit_flip(1, loc.offset + 36 + 24 + 3).unwrap();
                let err = store.read_blob(&loc).unwrap_err();
                assert!(matches!(err, FsError::DecryptionFailed(_)));
            }
            EngineKind::RedbSingle => {
                let store = RedbSingleFileStore::open_with_device_encrypted(
                    PoolId(10),
                    dev.clone(),
                    None,
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    t_cfg,
                )
                .unwrap();
                let _ = store.init_volume(VolumeId(1), 0o755, 1).unwrap();
                store.sync_durable().unwrap();
                drop(store);
                let flen = dev.file_len(1).unwrap();
                assert!(flen > 139_264 + 4144 + 100);
                dev.inject_bit_flip(1, 139_264 + 64).unwrap();
                dev.inject_bit_flip(1, 139_264 + 4144 + 64).unwrap();
                let t_cfg2 = make_passphrase_cfg(
                    "tamper-key",
                    CipherSuite::XChaCha20Poly1305,
                    Some(audit.clone()),
                    None,
                );
                let err = RedbSingleFileStore::open_with_device_encrypted(
                    PoolId(10),
                    dev.clone(),
                    None,
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    t_cfg2,
                )
                .err()
                .unwrap();
                assert!(matches!(
                    err,
                    FsError::DecryptionFailed(_) | FsError::CorruptionDetected(_)
                ));
            }
        }

        let events = audit.recent(100).unwrap();
        assert!(events
            .iter()
            .any(|e| e.action == AuditAction::KeyUnlock && e.outcome == AuditOutcome::Success));
        assert!(events
            .iter()
            .any(|e| e.action == AuditAction::KeyUnlock && e.outcome == AuditOutcome::Denied));
        assert!(events
            .iter()
            .any(|e| e.action == AuditAction::DecryptionError && e.outcome == AuditOutcome::Failed));
        audit.verify_chain().unwrap();
    }
}

#[test]
fn secure_workspace_profile_and_cross_mode_rejection_inv025() {
    let dir = tempdir().unwrap();

    let secure_opts = PoolOpenOptions {
        pool_id: PoolId(1),
        profile: FilesystemProfile::SecureWorkspace,
        durability: DurabilityMode::Durable,
        reserves: PoolReservesConfig::default(),
        layout: Default::default(),
        l1_cache_bytes: 1024 * 1024,
    };

    let unenc_kinds = [
        StorageBackendKind::Memory,
        StorageBackendKind::Pack {
            path: dir.path().join("pack"),
            meta_kind: MetadataBackendKind::RouteD { checkpoint_every: 10 },
            segment_size_bytes: 0,
        },
        StorageBackendKind::LocalDir {
            path: dir.path().join("ldir"),
            meta_kind: MetadataBackendKind::RouteD { checkpoint_every: 10 },
        },
        StorageBackendKind::DualRegionImage {
            path: dir.path().join("unenc_dual.img"),
        },
        StorageBackendKind::RedbSingleFile {
            path: dir.path().join("unenc_redb.img"),
            inline_threshold: None,
        },
    ];

    for kind in unenc_kinds {
        let err = open_pool(kind, secure_opts.clone()).err().unwrap();
        assert!(matches!(err, FsError::CapabilityUnsupported(_)));
    }
    assert!(!dir.path().join("unenc_dual.img").exists());
    assert!(!dir.path().join("unenc_redb.img").exists());

    let enc_cfg = make_passphrase_cfg("pw", CipherSuite::XChaCha20Poly1305, None, None);
    let err = open_pool_with_crypto(
        StorageBackendKind::Pack {
            path: dir.path().join("pack_enc"),
            meta_kind: MetadataBackendKind::RouteD { checkpoint_every: 10 },
            segment_size_bytes: 0,
        },
        secure_opts.clone(),
        Some(enc_cfg.clone()),
    )
    .err()
    .unwrap();
    assert!(matches!(err, FsError::CapabilityUnsupported(_)));

    let data_only_cfg = LiveImageCryptoConfig {
        policy: EncryptionPolicy {
            scope: EncryptionScope::DataOnly,
            ..EncryptionPolicy::full_default()
        },
        key_providers: enc_cfg.key_providers.clone(),
        audit: None,
        nonce_recorder: None,
    };
    let do_err = open_pool_with_crypto(
        StorageBackendKind::DualRegionImage {
            path: dir.path().join("do_dual.img"),
        },
        PoolOpenOptions::default(),
        Some(data_only_cfg),
    )
    .err()
    .unwrap();
    assert!(matches!(do_err, FsError::CapabilityUnsupported(_)));

    let dual_enc = dir.path().join("enc_dual.img");
    drop(
        DualRegionContainer::open_file_encrypted(
            &dual_enc,
            PoolId(1),
            DurabilityMode::Durable,
            PoolReservesConfig::default(),
            enc_cfg.clone(),
        )
        .unwrap(),
    );
    assert!(matches!(
        DualRegionContainer::open_file(
            &dual_enc,
            PoolId(1),
            DurabilityMode::Durable,
            PoolReservesConfig::default()
        )
        .err()
        .unwrap(),
        FsError::IncompatibleFormat(_)
    ));

    let redb_enc = dir.path().join("enc_redb.img");
    drop(
        RedbSingleFileStore::open_file_encrypted(
            &redb_enc,
            PoolId(1),
            None,
            DurabilityMode::Durable,
            PoolReservesConfig::default(),
            enc_cfg.clone(),
        )
        .unwrap(),
    );
    assert!(matches!(
        RedbSingleFileStore::open_file(
            &redb_enc,
            PoolId(1),
            None,
            DurabilityMode::Durable,
            PoolReservesConfig::default()
        )
        .err()
        .unwrap(),
        FsError::IncompatibleFormat(_)
    ));

    let dual_plain = dir.path().join("plain_dual.img");
    drop(
        DualRegionContainer::open_file(
            &dual_plain,
            PoolId(1),
            DurabilityMode::Durable,
            PoolReservesConfig::default(),
        )
        .unwrap(),
    );
    assert!(matches!(
        DualRegionContainer::open_file_encrypted(
            &dual_plain,
            PoolId(1),
            DurabilityMode::Durable,
            PoolReservesConfig::default(),
            enc_cfg.clone(),
        )
        .err()
        .unwrap(),
        FsError::IncompatibleFormat(_)
    ));

    let redb_plain = dir.path().join("plain_redb.img");
    drop(
        RedbSingleFileStore::open_file(
            &redb_plain,
            PoolId(1),
            None,
            DurabilityMode::Durable,
            PoolReservesConfig::default(),
        )
        .unwrap(),
    );
    assert!(matches!(
        RedbSingleFileStore::open_file_encrypted(
            &redb_plain,
            PoolId(1),
            None,
            DurabilityMode::Durable,
            PoolReservesConfig::default(),
            enc_cfg,
        )
        .err()
        .unwrap(),
        FsError::IncompatibleFormat(_)
    ));
}
