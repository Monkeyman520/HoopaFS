use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use fs_core::{
    AuditAction, AuditSink, BlobStore, CapabilitySet, ChangeSummary, CipherSuite, CommitOutcome,
    DurabilityMode, EncryptionPolicy, EncryptionScope, FilesystemProfile, FilesystemProvider,
    FrozenLower, FsError, FsResult, Generation, HoopaCore, InodeId, InodeMeta, KdfParams,
    KeyProvider, KmsProvider, LayoutConfig, MetaOp, MetadataStore, MountKind, MutationPlan,
    OperationId, PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID,
    ReadCheck, ReserveClass, SessionId, SharedAuditSink, SharedKeyProvider, StagedMergeStatus,
    VolumeId, WorkspaceId, XattrSetFlags, now_unix_ns,
};
use fs_crypto::{
    AeadCipher, EpochNonceAllocator, FileEnvelopeKmsProvider, InMemoryNonceAuditRecorder,
    JsonlAuditSink, KmsKeyProvider, MasterKey, MemoryAuditSink, OsKeychainProvider,
    PassphraseKeyProvider, build_aad,
};
use fs_image::{
    CRYPTO_FLAG_FULL_ENCRYPTION, ExportOptions, FEATURE_P1_ENCRYPTED, ImageViewSelector,
    PFS_BLOCK_SIZE, PFS_ENCRYPTED_BLOCK_STRIDE, PFS_HEADER_SIZE, PortableImageLower,
    RestoreOptions, export_pool, inspect_image_with_keys, restore_to_directory,
    rotate_pfs_key_slots, verify_image, verify_image_with_keys,
};
use fs_platform::mount::{DesktopMountManager, MountRequest};
use fs_platform::nfs::{
    MOUNT_PROG, MOUNT_VERS, NFS_PROG, NFS_VERS, NfsV3Config, NfsV3Server, PMAP_PROG, PMAP_VERS,
    XdrDecoder, XdrEncoder, send_rpc_call,
};
use fs_platform::sandbox::{
    SandboxLauncher, SandboxMode, SandboxPolicy, generate_seatbelt_profile,
    probe_sandbox_capabilities,
};
use fs_platform::winfsp::{
    FILE_ATTRIBUTE_NORMAL, FILE_NON_DIRECTORY_FILE, FILE_READ_DATA, FILE_WRITE_DATA,
    WinFspDispatcher, probe_winfsp,
};
use fs_server::mcp::JsonRpcResponse;
use fs_server::{
    CreateManagedWorkspaceReq, DaemonState, HttpSyncTransport, ServerConfig, build_router,
};
use fs_storage::builder::open_pool_with_crypto;
use fs_storage::live_image::LiveImageCryptoConfig;
use fs_storage::{
    DualRegionContainer, FaultInjectingDevice, FaultProfile, MetadataBackendKind, PoolOpenOptions,
    RedbSingleFileStore, StorageBackendKind, open_pool,
};
use fs_sync::{
    ConflictResolution, DeltaMode, FaultInjectingSyncTransport, FileSyncCheckpointStore,
    LocalPoolSyncTransport, MergeDriver, MergeDriverOutcome, MergeEngine, SyncEngine, SyncMode,
    SyncOptions, compute_branch_diff,
};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tower::ServiceExt;

fn open_pack_core(dir: &Path, pool_id: u64) -> Arc<HoopaCore> {
    Arc::new(
        open_pool(
            StorageBackendKind::Pack {
                path: dir.to_path_buf(),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 32,
                },
                segment_size_bytes: 16 * 1024 * 1024,
            },
            PoolOpenOptions {
                pool_id: PoolId(pool_id),
                profile: FilesystemProfile::DurableStorage,
                durability: DurabilityMode::Durable,
                reserves: PoolReservesConfig::default(),
                layout: LayoutConfig::default(),
                l1_cache_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap(),
    )
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

fn pass_provider(pass: &str) -> SharedKeyProvider {
    Arc::new(PassphraseKeyProvider::with_kdf(
        pass,
        KdfParams::fast_for_tests(),
    ))
}

struct JsonPreferSourceOnConflict;

impl MergeDriver for JsonPreferSourceOnConflict {
    fn driver_name(&self) -> &str {
        "json_prefer_source"
    }

    fn merge_content(
        &self,
        _path: &str,
        _base: Option<&[u8]>,
        target: Option<&[u8]>,
        source: Option<&[u8]>,
    ) -> FsResult<MergeDriverOutcome> {
        let t = String::from_utf8_lossy(target.unwrap_or_default());
        let s = String::from_utf8_lossy(source.unwrap_or_default());
        Ok(MergeDriverOutcome::Merged(
            format!("{{\"merged\":true,\"target\":{},\"source\":{}}}", t.trim(), s.trim())
                .into_bytes(),
        ))
    }
}

#[test]
fn stage5_exit_gate_01_encrypted_pfs_merkle_rotation_and_audit() {
    for suite in [CipherSuite::XChaCha20Poly1305, CipherSuite::Aes256Gcm] {
        let tmp = tempdir().unwrap();
        let audit_path = tmp.path().join("pfs-audit.jsonl");
        let audit: SharedAuditSink = Arc::new(JsonlAuditSink::open(&audit_path, 256).unwrap());

        let core = open_pack_core(&tmp.path().join("src_pool"), 101);
        let (main_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            main_br,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(1), WorkspaceId(1), "pfs-gate");

        let sentinel = b"CONFIDENTIAL-PFS-PAYLOAD-BLOCK-ALPHA-01";
        let mut large_payload = Vec::with_capacity(PFS_BLOCK_SIZE * 2 + 1024);
        large_payload.extend_from_slice(sentinel);
        large_payload.resize(PFS_BLOCK_SIZE * 2 + 1024, b'Z');

        core.fs().mkdir(&ws, &sess, "/docs", 0o755, 10).unwrap();
        core.fs()
            .write_file(&ws, &sess, "/docs/secret.bin", &large_payload, 11)
            .unwrap();
        core.fs()
            .as_ref()
            .setxattr(
                &ws,
                &sess,
                "/docs/secret.bin",
                "user.classification",
                b"restricted",
                XattrSetFlags::Create,
                12,
            )
            .unwrap();
        core.ver()
            .publish_commit(main_br, Some("seed".into()), ChangeSummary::default(), 13)
            .unwrap();

        let pfs_path = tmp.path().join("encrypted.pfs");
        let export_opts = ExportOptions {
            portability: PortabilityProfile::Portable,
            strict_git: false,
            now_ns: 20,
            encryption: Some(EncryptionPolicy {
                scope: EncryptionScope::FullEncryption,
                cipher: suite,
                kdf: KdfParams::fast_for_tests(),
                block_size: PFS_BLOCK_SIZE,
            }),
            key_providers: vec![pass_provider("pass-initial")],
            audit: Some(Arc::clone(&audit)),
            ..Default::default()
        };
        let export_res = export_pool(&core, &pfs_path, &export_opts).unwrap();
        assert_ne!(
            export_res.header.incompat_features & FEATURE_P1_ENCRYPTED,
            0,
            "encrypted .pfs must set FEATURE_P1_ENCRYPTED"
        );
        assert_ne!(
            export_res.header.crypto_bootstrap_flags & CRYPTO_FLAG_FULL_ENCRYPTION,
            0,
            "encrypted .pfs must set CRYPTO_FLAG_FULL_ENCRYPTION"
        );

        // Plaintext secret must not appear anywhere in the .pfs file
        let raw = fs::read(&pfs_path).unwrap();
        assert!(!contains_subslice(&raw, sentinel));

        // verify_image_with_keys with wrong passphrase or missing keys fails closed
        let wrong_res =
            verify_image_with_keys(&pfs_path, &[pass_provider("wrong-pass")], None);
        assert!(wrong_res.is_err());

        // Inspect & verify with correct passphrase passes
        let inspected = inspect_image_with_keys(
            &pfs_path,
            &[pass_provider("pass-initial")],
            Some(Arc::clone(&audit)),
        )
        .unwrap();
        assert!(inspected.encrypted);
        assert!(inspected.unlocked);
        assert_eq!(inspected.header.data_len, export_res.header.data_len);
        let full_v = verify_image_with_keys(
            &pfs_path,
            &[pass_provider("pass-initial")],
            Some(Arc::clone(&audit)),
        )
        .unwrap();
        assert!(full_v.decrypted_verified);

        // Unkeyed verify_image validates Encrypt-then-Merkle ciphertext integrity without unlocking
        let ct_v = verify_image(&pfs_path).unwrap();
        assert!(ct_v.encrypted);
        assert!(!ct_v.decrypted_verified);

        // Key-slot rotation: old passphrase fails, new passphrase works
        let old_p = pass_provider("pass-initial");
        let new_p = pass_provider("pass-rotated");
        rotate_pfs_key_slots(
            &pfs_path,
            old_p.as_ref(),
            new_p.as_ref(),
            "rotated-slot",
            Some(Arc::clone(&audit)),
        )
        .unwrap();
        assert!(
            verify_image_with_keys(&pfs_path, &[pass_provider("pass-initial")], None).is_err()
        );
        verify_image_with_keys(&pfs_path, &[pass_provider("pass-rotated")], None).unwrap();

        // Lazy RO mount via PortableImageLower::open_encrypted
        let lower = PortableImageLower::open_encrypted(
            &pfs_path,
            ImageViewSelector::Default,
            vec![pass_provider("pass-rotated")],
            Some(Arc::clone(&audit)),
        )
        .unwrap();
        let docs_ino = lower.lookup(ROOT_INODE_ID, "docs").unwrap().unwrap();
        let sec_ino = lower.lookup(docs_ino, "secret.bin").unwrap().unwrap();
        let tail_slice = lower.read_range(sec_ino, 0, sentinel.len()).unwrap();
        assert_eq!(tail_slice.as_ref(), sentinel);

        // Restore to directory succeeds & preserves content
        let restore_dir = tmp.path().join("restored_dir");
        restore_to_directory(
            &pfs_path,
            &restore_dir,
            &RestoreOptions {
                key_providers: vec![pass_provider("pass-rotated")],
                audit: Some(Arc::clone(&audit)),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(fs::read(restore_dir.join("docs/secret.bin")).unwrap(), large_payload);

        // INV-031 Encrypt-then-Merkle: flip 1 byte inside block 0 and confirm tamper detection
        let mut tampered_pfs = raw.clone();
        let tamper_offset = PFS_HEADER_SIZE + (PFS_ENCRYPTED_BLOCK_STRIDE / 2);
        if tamper_offset < tampered_pfs.len() {
            tampered_pfs[tamper_offset] ^= 0x55;
            let bad_pfs = tmp.path().join("tampered.pfs");
            fs::write(&bad_pfs, &tampered_pfs).unwrap();
            assert!(
                verify_image_with_keys(&bad_pfs, &[pass_provider("pass-rotated")], None).is_err(),
                "1-byte ciphertext tamper must trigger Encrypt-then-Merkle / AEAD failure (INV-031)"
            );
        }

        // Verify tamper-evident hash-chained audit file
        let count = JsonlAuditSink::verify_file(&audit_path).unwrap();
        assert!(count >= 2);
    }
}

#[test]
fn stage5_exit_gate_02_live_image_full_encryption_crash_recovery_nonce_and_audit_inv017() {
    #[derive(Clone, Copy)]
    enum Engine {
        DualRegion,
        RedbSingle,
    }

    // 1. OS Keychain headless fail-closed (INV-025) & FileEnvelopeKmsProvider
    let kms_dir = tempdir().unwrap();
    let kms_path = kms_dir.path().join("kms.json");
    let kms = Arc::new(FileEnvelopeKmsProvider::open(&kms_path).unwrap());
    kms.create_key("kek-gate").unwrap();
    let master = MasterKey::random();
    let wrapped = kms.wrap_dek("kek-gate", master.as_bytes()).unwrap();
    assert_eq!(kms.unwrap_dek("kek-gate", &wrapped).unwrap(), *master.as_bytes());
    let kms_provider: SharedKeyProvider = Arc::new(KmsKeyProvider::new(kms.clone(), "kek-gate"));

    let headless = OsKeychainProvider::headless();
    assert!(!headless.is_available());
    assert!(matches!(
        headless.wrap_master_key(1, "gate", 1, master.as_bytes(), 1),
        Err(FsError::CapabilityUnsupported(_))
    ));

    // Check Nonce uniqueness across EpochNonceAllocator epochs
    let mut alloc1 = EpochNonceAllocator::new(CipherSuite::XChaCha20Poly1305, 1).unwrap();
    let mut seen_nonces = HashSet::new();
    for seq in 0..64u64 {
        let n = alloc1.next_nonce(b"live", seq).unwrap();
        assert!(seen_nonces.insert((1u64, n)));
    }
    let mut alloc2 = EpochNonceAllocator::new(CipherSuite::XChaCha20Poly1305, 2).unwrap();
    let n2 = alloc2.next_nonce(b"live", 0).unwrap();
    assert!(seen_nonces.insert((2u64, n2)));
    let _ = AeadCipher::new(CipherSuite::XChaCha20Poly1305);
    let _ = build_aad(b"live", b"ctx");

    // 2. Live Image Full Encryption + Crash Recovery on BOTH DualRegionContainer & RedbSingleFileStore
    for engine in [Engine::DualRegion, Engine::RedbSingle] {
        let tmp = tempdir().unwrap();
        let img_path = tmp.path().join("live_sec.img");
        let audit_path = tmp.path().join("live-audit.jsonl");
        let audit_jsonl = Arc::new(JsonlAuditSink::open(&audit_path, 256).unwrap());
        let nonce_rec = Arc::new(InMemoryNonceAuditRecorder::new());

        let kind = match engine {
            Engine::DualRegion => StorageBackendKind::DualRegionImage {
                path: img_path.clone(),
            },
            Engine::RedbSingle => StorageBackendKind::RedbSingleFile {
                path: img_path.clone(),
                inline_threshold: Some(1024),
            },
        };

        let opts = PoolOpenOptions {
            pool_id: PoolId(202),
            profile: FilesystemProfile::SecureWorkspace,
            durability: DurabilityMode::Durable,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig::default(),
            l1_cache_bytes: 4 * 1024 * 1024,
        };

        // SecureWorkspace WITHOUT encryption MUST fail closed (INV-025)
        assert!(
            matches!(
                open_pool_with_crypto(kind.clone(), opts.clone(), None),
                Err(FsError::CapabilityUnsupported(_)) | Err(FsError::KeyLocked(_))
            ),
            "SecureWorkspace without encryption config must fail closed"
        );

        let cfg = LiveImageCryptoConfig {
            policy: EncryptionPolicy {
                scope: EncryptionScope::FullEncryption,
                cipher: CipherSuite::XChaCha20Poly1305,
                kdf: KdfParams::fast_for_tests(),
                ..Default::default()
            },
            key_providers: vec![pass_provider("live-gate-pass"), Arc::clone(&kms_provider)],
            audit: Some(audit_jsonl.clone() as SharedAuditSink),
            nonce_recorder: Some(nonce_rec.clone()),
        };

        let core = open_pool_with_crypto(kind.clone(), opts.clone(), Some(cfg)).unwrap();
        assert!(core.meta().capabilities().supports_full_encryption);
        let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(1), WorkspaceId(1), "live-crypt");
        let secret = b"TOP-SECRET-LIVE-IMAGE-PLAINTEXT-SENTINEL-2026";
        core.fs()
            .write_file(&ws, &sess, "/key.txt", secret, 10)
            .unwrap();
        let c1 = core
            .ver()
            .publish_commit(br, Some("secret-commit".into()), ChangeSummary::default(), 11)
            .unwrap();
        drop(core);

        // Scan raw image on disk -> 0 plaintext leaks
        let disk_bytes = fs::read(&img_path).unwrap();
        assert!(
            !contains_subslice(&disk_bytes, secret),
            "plaintext leaked to encrypted Live Image on disk"
        );

        // Wrong passphrase on reopen fails closed
        let wrong_cfg = LiveImageCryptoConfig {
            policy: EncryptionPolicy {
                scope: EncryptionScope::FullEncryption,
                cipher: CipherSuite::XChaCha20Poly1305,
                kdf: KdfParams::fast_for_tests(),
                ..Default::default()
            },
            key_providers: vec![pass_provider("wrong-passphrase")],
            audit: Some(Arc::new(MemoryAuditSink::new(16))),
            nonce_recorder: None,
        };
        assert!(open_pool_with_crypto(kind.clone(), opts.clone(), Some(wrong_cfg)).is_err());

        // Reopen with valid passphrase & verify file persistence
        let reopen_cfg = LiveImageCryptoConfig {
            policy: EncryptionPolicy {
                scope: EncryptionScope::FullEncryption,
                cipher: CipherSuite::XChaCha20Poly1305,
                kdf: KdfParams::fast_for_tests(),
                ..Default::default()
            },
            key_providers: vec![pass_provider("live-gate-pass")],
            audit: Some(audit_jsonl.clone() as SharedAuditSink),
            nonce_recorder: Some(nonce_rec.clone()),
        };
        let reopened = open_pool_with_crypto(kind, opts, Some(reopen_cfg)).unwrap();
        let ws2 = reopened.open_workspace(
            WorkspaceId(2),
            VolumeId(1),
            br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess2 = reopened.new_session(SessionId(2), WorkspaceId(2), "live-reopen");
        assert_eq!(reopened.fs().read_file(&ws2, &sess2, "/key.txt").unwrap().as_ref(), secret);
        reopened
            .fs()
            .write_file(&ws2, &sess2, "/after_reopen.txt", b"post-epoch-bump", 20)
            .unwrap();
        let c2 = reopened
            .ver()
            .publish_commit(br, Some("after-reopen".into()), ChangeSummary::default(), 21)
            .unwrap();
        assert_ne!(c1.id, c2.id);

        // Verify fault-injected power loss recovery + key_epoch increment + 0 nonce reuse (INV-017)
        let crash_dev = Arc::new(FaultInjectingDevice::new(FaultProfile {
            seed: 9999,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.35,
            reorder_window: 2,
            bit_flip_prob: 0.0,
            drop_commit_ack_prob: 0.0,
            reserves: None,
        }));
        let crash_nonce_rec = Arc::new(InMemoryNonceAuditRecorder::new());
        let crash_cfg = LiveImageCryptoConfig {
            policy: EncryptionPolicy {
                scope: EncryptionScope::FullEncryption,
                cipher: CipherSuite::XChaCha20Poly1305,
                kdf: KdfParams::fast_for_tests(),
                ..Default::default()
            },
            key_providers: vec![pass_provider("crash-pass")],
            audit: Some(Arc::new(MemoryAuditSink::new(64))),
            nonce_recorder: Some(crash_nonce_rec.clone()),
        };

        let open_faulted = || -> (fs_core::BranchId, u64) {
            match engine {
                Engine::DualRegion => {
                    let s = DualRegionContainer::open_with_device_encrypted(
                        PoolId(203),
                        crash_dev.clone(),
                        DurabilityMode::Durable,
                        PoolReservesConfig::default(),
                        crash_cfg.clone(),
                    )
                    .unwrap();
                    let (cbr, _) = s.init_volume(VolumeId(2), 0o755, 1).unwrap();
                    let bid = s.allocate_blob_id();
                    let _loc = s.write_blob(bid, &[0xAB; 4096], ReserveClass::UserWrite).unwrap();
                    let bmeta = s.get_branch(cbr).unwrap().unwrap();
                    let ino = InodeId(s.allocate_ids(1).unwrap());
                    let ops = vec![
                        MetaOp::PutInode(InodeMeta::new_file(ino, Generation(1), 0o644, 10)),
                        MetaOp::PutDentry {
                            parent: ROOT_INODE_ID,
                            name: "durable_crash.bin".into(),
                            target: ino,
                        },
                    ];
                    let checks = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, "durable_crash.bin".into())];
                    let digest = MutationPlan::compute_digest(cbr, bmeta.epoch, &checks, &ops);
                    assert!(matches!(
                        s.apply_plan(MutationPlan {
                            op_id: OperationId(1),
                            payload_digest: digest,
                            branch_id: cbr,
                            expected_epoch: bmeta.epoch,
                            durability: DurabilityMode::Durable,
                            checks,
                            ops,
                        })
                        .unwrap(),
                        CommitOutcome::Committed { .. }
                    ));
                    s.sync_durable().unwrap();
                    let ep = s.key_epoch().unwrap();
                    crash_dev.simulate_power_loss();
                    std::mem::forget(s);
                    (cbr, ep)
                }
                Engine::RedbSingle => {
                    let s = RedbSingleFileStore::open_with_device_encrypted(
                        PoolId(203),
                        crash_dev.clone(),
                        Some(1024),
                        DurabilityMode::Durable,
                        PoolReservesConfig::default(),
                        crash_cfg.clone(),
                    )
                    .unwrap();
                    let (cbr, _) = s.init_volume(VolumeId(2), 0o755, 1).unwrap();
                    let bid = s.allocate_blob_id();
                    let _loc = s.write_blob(bid, &[0xCD; 4096], ReserveClass::UserWrite).unwrap();
                    let bmeta = s.get_branch(cbr).unwrap().unwrap();
                    let ino = InodeId(s.allocate_ids(1).unwrap());
                    let ops = vec![
                        MetaOp::PutInode(InodeMeta::new_file(ino, Generation(1), 0o644, 10)),
                        MetaOp::PutDentry {
                            parent: ROOT_INODE_ID,
                            name: "durable_crash.bin".into(),
                            target: ino,
                        },
                    ];
                    let checks = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, "durable_crash.bin".into())];
                    let digest = MutationPlan::compute_digest(cbr, bmeta.epoch, &checks, &ops);
                    assert!(matches!(
                        s.apply_plan(MutationPlan {
                            op_id: OperationId(1),
                            payload_digest: digest,
                            branch_id: cbr,
                            expected_epoch: bmeta.epoch,
                            durability: DurabilityMode::Durable,
                            checks,
                            ops,
                        })
                        .unwrap(),
                        CommitOutcome::Committed { .. }
                    ));
                    s.sync_durable().unwrap();
                    let ep = s.key_epoch().unwrap();
                    crash_dev.simulate_power_loss();
                    std::mem::forget(s);
                    (cbr, ep)
                }
            }
        };

        let (crash_br, epoch_before) = open_faulted();
        let epoch_after = match engine {
            Engine::DualRegion => {
                let s = DualRegionContainer::open_with_device_encrypted(
                    PoolId(203),
                    crash_dev.clone(),
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    crash_cfg.clone(),
                )
                .unwrap();
                assert!(s.lookup_dentry(crash_br, ROOT_INODE_ID, "durable_crash.bin").unwrap().is_some());
                s.key_epoch().unwrap()
            }
            Engine::RedbSingle => {
                let s = RedbSingleFileStore::open_with_device_encrypted(
                    PoolId(203),
                    crash_dev.clone(),
                    Some(1024),
                    DurabilityMode::Durable,
                    PoolReservesConfig::default(),
                    crash_cfg.clone(),
                )
                .unwrap();
                assert!(s.lookup_dentry(crash_br, ROOT_INODE_ID, "durable_crash.bin").unwrap().is_some());
                s.key_epoch().unwrap()
            }
        };
        assert_eq!(epoch_after, epoch_before + 1);
        assert!(crash_nonce_rec.recorded_count() > 0);
        assert!(nonce_rec.recorded_count() > 0);
        assert!(JsonlAuditSink::verify_file(&audit_path).unwrap() > 0);

        // Tamper 1 character in JSONL audit file and verify fail-closed chain detection
        let mut bad_file = OpenOptions::new().read(true).write(true).open(&audit_path).unwrap();
        bad_file.seek(SeekFrom::Start(5)).unwrap();
        bad_file.write_all(b"X").unwrap();
        bad_file.sync_all().unwrap();
        assert!(matches!(
            JsonlAuditSink::verify_file(&audit_path),
            Err(FsError::CorruptionDetected(_))
        ));
    }
}

#[tokio::test]
async fn stage5_exit_gate_03_cross_device_local_and_http_sync_delta_resume_and_inv015() {
    let tmp = tempdir().unwrap();
    let src_core = open_pack_core(&tmp.path().join("src"), 301);
    let dst_core = open_pack_core(&tmp.path().join("dst"), 302);
    let audit = Arc::new(MemoryAuditSink::new(128));

    let (src_br, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (dst_br, _) = dst_core.init_volume(VolumeId(1), 0o755).unwrap();

    let src_ws = src_core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        src_br,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let src_sess = src_core.new_session(SessionId(1), WorkspaceId(1), "src");

    let mut payload_v1 = vec![b'A'; 192 * 1024];
    payload_v1[4096] = b'1';
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/model.bin", &payload_v1, 10)
        .unwrap();
    let extra_blob = vec![b'E'; 128 * 1024];
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/extra.bin", &extra_blob, 10)
        .unwrap();
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/notes.md", b"initial notes\n", 11)
        .unwrap();
    let _c1 = src_core
        .ver()
        .publish_commit(src_br, Some("c1".into()), ChangeSummary::default(), 12)
        .unwrap();

    // 1. Local Transport with FaultInjection mid-sync + Checkpoint Resume (SYN-006)
    let cp_dir = tmp.path().join("checkpoints");
    let cp_store = Arc::new(FileSyncCheckpointStore::open_dir(&cp_dir).unwrap());
    let local_dst_core = open_pack_core(&tmp.path().join("local_dst"), 303);
    let (local_dst_br, _) = local_dst_core.init_volume(VolumeId(1), 0o755).unwrap();

    let local_t = Arc::new(LocalPoolSyncTransport::new(
        local_dst_core.meta().clone(),
        local_dst_core.blob().clone(),
    ));
    let faulty_t = FaultInjectingSyncTransport::new(local_t);
    faulty_t.set_fail_after_blobs(Some(1));

    let sync_engine = SyncEngine::new(src_core.meta().clone(), src_core.blob().clone())
        .with_checkpoint_store(cp_store.clone())
        .with_audit_sink(audit.clone());

    let err = sync_engine
        .sync_branch(
            src_br,
            &faulty_t,
            local_dst_br,
            SyncOptions {
                sync_id: "gate-resume".into(),
                mode: SyncMode::Full,
                delta_mode: DeltaMode::None,
                anchor_label: Some("local-anchor".into()),
                max_concurrency: 2,
                ..Default::default()
            },
            20,
        )
        .unwrap_err();
    assert!(matches!(err, FsError::Io(_)));

    faulty_t.clear_faults();
    let resumed = sync_engine
        .sync_branch(
            src_br,
            &faulty_t,
            local_dst_br,
            SyncOptions {
                sync_id: "gate-resume".into(),
                mode: SyncMode::Auto,
                delta_mode: DeltaMode::None,
                anchor_label: Some("local-anchor".into()),
                resume: true,
                max_bytes_per_sec: Some(64 * 1024 * 1024),
                ..Default::default()
            },
            21,
        )
        .unwrap();
    assert!(resumed.resumed_from_checkpoint);

    // 2. Real HTTP SyncTransport Full -> Snapshot Incremental (FastCDC) -> INV-015 Divergence
    let dst_state =
        DaemonState::new_with_audit(dst_core.clone(), &ServerConfig::default(), audit.clone());
    let dst_entry = dst_state
        .workspaces
        .create_managed(CreateManagedWorkspaceReq {
            workspace_id: Some(1),
            volume_id: 1,
            branch_id: dst_br.0,
            portability: PortabilityProfile::Portable,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();
    let token = dst_state
        .tokens
        .issue(dst_entry.workspace.id, CapabilitySet::read_write(), "http-sync")
        .secret;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let router = build_router(dst_state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let transport = Arc::new(HttpSyncTransport::new(format!("http://{}", addr), token).unwrap());
    let src_meta = src_core.meta().clone();
    let src_blob = src_core.blob().clone();

    let full_r = tokio::task::spawn_blocking({
        let t = transport.clone();
        let meta = src_meta.clone();
        let blob = src_blob.clone();
        let aud = audit.clone();
        move || {
            let eng = SyncEngine::new(meta, blob).with_audit_sink(aud);
            eng.sync_branch(
                src_br,
                t.as_ref(),
                dst_br,
                SyncOptions {
                    sync_id: "http-full".into(),
                    mode: SyncMode::Full,
                    anchor_label: Some("http-gate".into()),
                    ..Default::default()
                },
                30,
            )
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(full_r.mode_used, SyncMode::Full);

    // Mutate small region & create named snapshot -> sync via Incremental + FastCdc
    let mut payload_v2 = payload_v1.clone();
    payload_v2[65_536] = b'X';
    payload_v2[65_537] = b'Y';
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/model.bin", &payload_v2, 31)
        .unwrap();
    let _c2 = src_core
        .ver()
        .publish_commit(src_br, Some("c2".into()), ChangeSummary::default(), 32)
        .unwrap();
    let snap = src_core
        .ver()
        .create_snapshot(VolumeId(1), src_br, "snap-c2".into(), true, 33)
        .unwrap();

    let inc_r = tokio::task::spawn_blocking({
        let t = transport.clone();
        let meta = src_meta.clone();
        let blob = src_blob.clone();
        let aud = audit.clone();
        let snap_id = snap.id;
        move || {
            let eng = SyncEngine::new(meta, blob).with_audit_sink(aud);
            eng.sync_snapshot(
                snap_id,
                t.as_ref(),
                dst_br,
                SyncOptions {
                    sync_id: "http-inc".into(),
                    mode: SyncMode::Incremental,
                    delta_mode: DeltaMode::FastCdc,
                    anchor_label: Some("http-gate".into()),
                    ..Default::default()
                },
                34,
            )
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(inc_r.mode_used, SyncMode::Incremental);
    assert_eq!(inc_r.delta_mode_used, DeltaMode::FastCdc);

    let dst_sess = dst_core.new_session(SessionId(9), dst_entry.workspace.id, "verify-dst");
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_entry.workspace, &dst_sess, "/model.bin")
            .unwrap()
            .as_ref(),
        payload_v2.as_slice()
    );

    // Mutate another region & verify Incremental + Rsync delta mode (SYN-008)
    let mut payload_v2b = payload_v2.clone();
    payload_v2b[131_072] = b'R';
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/model.bin", &payload_v2b, 35)
        .unwrap();
    let c2b = src_core
        .ver()
        .publish_commit(src_br, Some("c2b-rsync".into()), ChangeSummary::default(), 36)
        .unwrap();
    let snap_rsync = src_core
        .ver()
        .create_snapshot(VolumeId(1), src_br, "snap-rsync".into(), true, 37)
        .unwrap();
    let rsync_r = tokio::task::spawn_blocking({
        let t = transport.clone();
        let meta = src_meta.clone();
        let blob = src_blob.clone();
        let aud = audit.clone();
        let snap_id = snap_rsync.id;
        move || {
            let eng = SyncEngine::new(meta, blob).with_audit_sink(aud);
            eng.sync_snapshot(
                snap_id,
                t.as_ref(),
                dst_br,
                SyncOptions {
                    sync_id: "http-rsync".into(),
                    mode: SyncMode::Incremental,
                    delta_mode: DeltaMode::Rsync,
                    anchor_label: Some("http-gate".into()),
                    ..Default::default()
                },
                38,
            )
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rsync_r.mode_used, SyncMode::Incremental);
    assert_eq!(rsync_r.delta_mode_used, DeltaMode::Rsync);
    assert_ne!(c2b.id, _c1.id);
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_entry.workspace, &dst_sess, "/model.bin")
            .unwrap()
            .as_ref(),
        payload_v2b.as_slice()
    );

    // Trigger Divergence between negotiate/stage and HTTP /v1/sync/publish -> must abort cleanly (INV-015)
    let http_fault = Arc::new(FaultInjectingSyncTransport::new(transport.clone()));
    http_fault.set_fail_before_publish(true);
    let http_cp_dir = tmp.path().join("http_checkpoints");
    let http_cp_store = Arc::new(FileSyncCheckpointStore::open_dir(&http_cp_dir).unwrap());

    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/notes.md", b"v3-src\n", 42)
        .unwrap();
    src_core
        .ver()
        .publish_commit(src_br, Some("c3".into()), ChangeSummary::default(), 43)
        .unwrap();

    let pre_err = tokio::task::spawn_blocking({
        let t = http_fault.clone();
        let meta = src_meta.clone();
        let blob = src_blob.clone();
        let aud = audit.clone();
        let cp = http_cp_store.clone();
        move || {
            let eng = SyncEngine::new(meta, blob)
                .with_checkpoint_store(cp)
                .with_audit_sink(aud);
            eng.sync_branch(
                src_br,
                t.as_ref(),
                dst_br,
                SyncOptions {
                    sync_id: "http-diverge".into(),
                    mode: SyncMode::Incremental,
                    anchor_label: Some("http-gate".into()),
                    ..Default::default()
                },
                44,
            )
        }
    })
    .await
    .unwrap();
    assert!(pre_err.is_err());
    http_fault.clear_faults();

    // Concurrently advance target HEAD while sync checkpoint holds prior expected_target_head
    dst_core
        .fs()
        .write_file(&dst_entry.workspace, &dst_sess, "/local_only.txt", b"diverge", 45)
        .unwrap();
    let diverged_head = dst_core
        .ver()
        .publish_commit(dst_br, Some("target-diverge".into()), ChangeSummary::default(), 46)
        .unwrap();

    let div_res = tokio::task::spawn_blocking({
        let t = http_fault.clone();
        let meta = src_meta.clone();
        let blob = src_blob.clone();
        let aud = audit.clone();
        let cp = http_cp_store.clone();
        move || {
            let eng = SyncEngine::new(meta, blob)
                .with_checkpoint_store(cp)
                .with_audit_sink(aud);
            eng.sync_branch(
                src_br,
                t.as_ref(),
                dst_br,
                SyncOptions {
                    sync_id: "http-diverge".into(),
                    mode: SyncMode::Incremental,
                    anchor_label: Some("http-gate".into()),
                    resume: true,
                    ..Default::default()
                },
                47,
            )
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(div_res, Err(FsError::SyncDiverged(_)) | Err(FsError::StaleEpoch)),
        "expected SyncDiverged/StaleEpoch on diverged target branch, got {:?}",
        div_res
    );
    // Target HEAD must remain unchanged on failed publish (INV-015)
    assert_eq!(
        dst_core.meta().get_branch(dst_br).unwrap().unwrap().head_commit,
        diverged_head.id
    );
    assert!(audit.recent(50).unwrap().iter().any(|e| {
        matches!(
            e.action,
            AuditAction::SyncNegotiate | AuditAction::SyncPublish | AuditAction::SyncAbort
        )
    }));
    server.abort();
}

#[test]
fn stage5_exit_gate_04_three_way_merge_custom_driver_and_inv016() {
    let tmp = tempdir().unwrap();
    let audit = Arc::new(MemoryAuditSink::new(128));
    let core = open_pack_core(&tmp.path().join("merge_pool"), 401);
    let (main_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let main_ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        main_br,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let main_sess = core.new_session(SessionId(1), WorkspaceId(1), "main");

    core.fs().mkdir(&main_ws, &main_sess, "/cfg", 0o755, 1).unwrap();
    core.fs()
        .write_file(&main_ws, &main_sess, "/cfg/app.json", b"\"v0\"", 2)
        .unwrap();
    core.fs()
        .write_file(&main_ws, &main_sess, "/cfg/readme.txt", b"line1\nline2\n", 3)
        .unwrap();
    let c_base = core
        .ver()
        .publish_commit(main_br, Some("base".into()), ChangeSummary::default(), 4)
        .unwrap();

    let side_br = core
        .ver()
        .create_branch(VolumeId(1), "feature".into(), c_base.id, 5)
        .unwrap()
        .id;
    let side_ws = core.open_workspace(
        WorkspaceId(2),
        VolumeId(1),
        side_br,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let side_sess = core.new_session(SessionId(2), WorkspaceId(2), "feature");

    core.fs()
        .write_file(&side_ws, &side_sess, "/cfg/app.json", b"\"side\"", 6)
        .unwrap();
    core.fs()
        .write_file(&side_ws, &side_sess, "/cfg/readme.txt", b"side-readme\nline2\n", 7)
        .unwrap();
    core.fs()
        .write_file(&side_ws, &side_sess, "/cfg/added.txt", b"from-feature\n", 8)
        .unwrap();
    let c_side = core
        .ver()
        .publish_commit(side_br, Some("side".into()), ChangeSummary::default(), 9)
        .unwrap();

    core.fs()
        .write_file(&main_ws, &main_sess, "/cfg/app.json", b"\"main\"", 10)
        .unwrap();
    core.fs()
        .write_file(&main_ws, &main_sess, "/cfg/readme.txt", b"main-readme\nline2\n", 11)
        .unwrap();
    let c_main = core
        .ver()
        .publish_commit(main_br, Some("main".into()), ChangeSummary::default(), 12)
        .unwrap();

    // Diff check (VER-008)
    let diff =
        compute_branch_diff(core.meta().as_ref(), core.blob().as_ref(), main_br, side_br).unwrap();
    assert!(!diff.is_empty());

    // Register custom .json MergeDriver
    let mut engine = MergeEngine::new(core.meta().clone(), core.blob().clone())
        .with_audit_sink(audit.clone());
    engine
        .drivers_mut()
        .register_driver(Arc::new(JsonPreferSourceOnConflict));
    engine
        .drivers_mut()
        .bind_extension("json", "json_prefer_source");

    // 1. begin_merge -> app.json auto-merged by custom driver; readme.txt remains conflict;
    //    main HEAD stays untouched (INV-016)!
    let staged = engine.begin_merge(main_br, c_side.id, 20).unwrap();
    assert_eq!(staged.status, StagedMergeStatus::InProgress);
    assert_eq!(staged.conflicts.len(), 1);
    assert_eq!(staged.conflicts[0].path, "/cfg/readme.txt");
    assert_eq!(
        core.meta().get_branch(main_br).unwrap().unwrap().head_commit,
        c_main.id
    );
    assert_eq!(
        core.fs().read_file(&main_ws, &main_sess, "/cfg/readme.txt").unwrap().as_ref(),
        b"main-readme\nline2\n"
    );

    // 2. Abort leaves target cleanly unchanged
    engine.abort_merge(staged.session_id, 21).unwrap();
    assert_eq!(
        core.meta().get_branch(main_br).unwrap().unwrap().head_commit,
        c_main.id
    );

    // 3. Re-begin, resolve manual conflict, commit -> creates merge commit with 2 parents
    let staged2 = engine.begin_merge(main_br, c_side.id, 22).unwrap();
    engine
        .resolve_conflict(
            staged2.session_id,
            "/cfg/readme.txt",
            ConflictResolution::ManualBytes(b"resolved-readme\nline2\n".to_vec()),
        )
        .unwrap();
    let merge_commit = engine
        .commit_merge(staged2.session_id, Some("merge feature".into()), 24)
        .unwrap();
    assert_eq!(merge_commit.parents.len(), 2);
    assert_eq!(
        core.meta().get_branch(main_br).unwrap().unwrap().head_commit,
        merge_commit.id
    );
    assert_eq!(
        core.fs().read_file(&main_ws, &main_sess, "/cfg/added.txt").unwrap().as_ref(),
        b"from-feature\n"
    );
    assert_eq!(
        core.fs().read_file(&main_ws, &main_sess, "/cfg/app.json").unwrap().as_ref(),
        b"{\"merged\":true,\"target\":\"main\",\"source\":\"side\"}"
    );
    assert_eq!(
        core.fs().read_file(&main_ws, &main_sess, "/cfg/readme.txt").unwrap().as_ref(),
        b"resolved-readme\nline2\n"
    );
    assert!(audit.recent(20).unwrap().iter().any(|e| e.action == AuditAction::MergeCommit));
}

#[tokio::test]
async fn stage5_exit_gate_05_push_change_feed_http_sse_and_mcp_sse_inv027_inv029() {
    let tmp = tempdir().unwrap();
    let core = open_pack_core(&tmp.path().join("feed_pool"), 501);
    let (main_br, base_c) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let state = DaemonState::new(core.clone(), &ServerConfig::default());

    let entry = state
        .workspaces
        .create_managed(CreateManagedWorkspaceReq {
            workspace_id: Some(1),
            volume_id: 1,
            branch_id: main_br.0,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();
    let token = state
        .tokens
        .issue(entry.workspace.id, CapabilitySet::read_write(), "feed-gate")
        .secret;

    let app = build_router(state.clone());

    // 1. MCP subscribe_feed (buffer=2) -> overflow -> ResyncRequired (INV-027) -> ack_feed_resync
    let sub_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {}", token))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "subscribe_feed",
                            "arguments": { "path_prefixes": ["/watch/"], "buffer": 2 }
                        }
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sub_resp.status(), StatusCode::OK);
    let sub_body = axum::body::to_bytes(sub_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let rpc: JsonRpcResponse = serde_json::from_slice(&sub_body).unwrap();
    let sub_txt = rpc.result.unwrap()["content"][0]["text"].as_str().unwrap().to_string();
    let sub_val: Value = serde_json::from_str(&sub_txt).unwrap();
    let sub_id = sub_val["subscription_id"].as_u64().unwrap();

    for i in 1..=5u64 {
        core.ver()
            .publish_commit(
                main_br,
                Some(format!("c-{}", i)),
                ChangeSummary {
                    created: 1,
                    touched_paths: vec![format!("/watch/f{}.txt", i)],
                    ..Default::default()
                },
                100 + i,
            )
            .unwrap();
    }

    let poll_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {}", token))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "poll_feed",
                            "arguments": { "subscription_id": sub_id }
                        }
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let poll_txt = serde_json::from_slice::<JsonRpcResponse>(
        &axum::body::to_bytes(poll_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap()
    .result
    .unwrap()["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        poll_txt.contains("resync_required"),
        "lagged feed subscriber must observe resync_required (INV-027): {}",
        poll_txt
    );

    // Ack resync then trigger rollback -> BranchEpoch bump & ResyncRequired notice (INV-029)
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {}", token))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "ack_feed_resync",
                            "arguments": { "subscription_id": sub_id }
                        }
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    core.ver().rollback(main_br, base_c, 200).unwrap();

    // 2. Real TCP HTTP SSE (/v1/version/commits/stream) AND MCP SSE (GET /mcp) receive live commit AFTER rollback!
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_app = build_router(state.clone());
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, srv_app).await;
    });

    let before_subs = state.core.feed_hub().subscriber_count();
    let token_http = token.clone();
    let http_sse_task = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET /v1/version/commits/stream?max_events=1 HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\n\r\n",
            addr, token_http
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut buf)).await;
        String::from_utf8_lossy(&buf).into_owned()
    });

    let token_mcp = token.clone();
    let mcp_sse_task = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET /mcp?max_events=1 HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\n\r\n",
            addr, token_mcp
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut buf)).await;
        String::from_utf8_lossy(&buf).into_owned()
    });

    for _ in 0..100 {
        if state.core.feed_hub().subscriber_count() >= before_subs + 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(state.core.feed_hub().subscriber_count() >= before_subs + 2);

    core.ver()
        .publish_commit(
            main_br,
            Some("post-rollback-live".into()),
            ChangeSummary {
                created: 1,
                touched_paths: vec!["/watch/post_rb.txt".into()],
                ..Default::default()
            },
            now_unix_ns(),
        )
        .unwrap();

    let http_sse = http_sse_task.await.unwrap();
    let mcp_sse = mcp_sse_task.await.unwrap();
    assert!(http_sse.contains("event: change"), "HTTP SSE: {}", http_sse);
    assert!(http_sse.contains("post_rb.txt"), "HTTP SSE: {}", http_sse);
    assert!(
        mcp_sse.contains("notifications/hoopafs/change_feed"),
        "MCP SSE: {}",
        mcp_sse
    );
    assert!(mcp_sse.contains("post_rb.txt"), "MCP SSE: {}", mcp_sse);
    srv.abort();
}

#[test]
fn stage5_exit_gate_06_desktop_mounts_winfsp_nfsv3_sandbox_and_inv025() {
    let tmp = tempdir().unwrap();
    let audit_path = tmp.path().join("platform-audit.jsonl");
    let audit = Arc::new(JsonlAuditSink::open(&audit_path, 256).unwrap());
    let mgr = DesktopMountManager::with_audit_sink(audit.clone() as SharedAuditSink);

    let caps = mgr.probe_all();
    assert!(caps.iter().any(|c| c.kind == MountKind::WinFsp));
    assert!(caps.iter().any(|c| c.kind == MountKind::NfsV3Loopback));

    let winfsp_caps = probe_winfsp();
    let core = open_pack_core(&tmp.path().join("mount_pool"), 601);
    let (br, base_commit) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(1), WorkspaceId(1), "mount-gate");
    let provider: Arc<dyn FilesystemProvider> = core.fs().clone();

    // 1. Dynamic WinFsp: if DLL absent on this host, must fail closed with CapabilityUnsupported (INV-025)
    if !winfsp_caps.supported {
        let err = mgr
            .mount(
                MountKind::WinFsp,
                Arc::clone(&core),
                Arc::clone(&provider),
                ws.clone(),
                sess.clone(),
                MountRequest::new("H:\\"),
            )
            .unwrap_err();
        assert!(matches!(err, FsError::CapabilityUnsupported(_)));
    }

    // Exercise WinFspDispatcher directly (platform-independent WinFsp semantics + ESTALE)
    let disp = WinFspDispatcher::new(
        Arc::clone(&core),
        Arc::clone(&provider),
        ws.clone(),
        sess.clone(),
        "HoopaGate",
        false,
    );
    let (fh, _) = disp
        .create(
            "\\hello_winfsp.txt",
            FILE_NON_DIRECTORY_FILE,
            FILE_READ_DATA | FILE_WRITE_DATA,
            FILE_ATTRIBUTE_NORMAL,
            0,
        )
        .unwrap();
    let (written, _) = disp.write(fh, 0, b"winfsp-disp-ok", false, false).unwrap();
    assert_eq!(written, 14);
    let read_back = disp.read(fh, 0, 32).unwrap();
    assert_eq!(read_back.as_slice(), b"winfsp-disp-ok");
    disp.cleanup(fh, None, 0).unwrap();
    disp.close(fh).unwrap();

    // 2. Cross-platform loopback NFSv3 RPC server E2E
    let nfs = NfsV3Server::start(
        Arc::clone(&core),
        Arc::clone(&provider),
        ws.clone(),
        sess.clone(),
        NfsV3Config::default(),
    )
    .unwrap();
    let addr = nfs.local_addr();
    let mut stream = TcpStream::connect(addr).unwrap();
    let mut pm_args = XdrEncoder::new();
    pm_args.write_u32(NFS_PROG);
    pm_args.write_u32(NFS_VERS);
    pm_args.write_u32(6);
    pm_args.write_u32(0);
    let pm_rep = send_rpc_call(&mut stream, 1, PMAP_PROG, PMAP_VERS, 3, pm_args.as_slice()).unwrap();
    let port = XdrDecoder::new(&pm_rep).read_u32().unwrap();
    assert_eq!(port, u32::from(addr.port()));

    let mut mnt_args = XdrEncoder::new();
    mnt_args.write_string("/hoopafs");
    let mnt_rep = send_rpc_call(&mut stream, 2, MOUNT_PROG, MOUNT_VERS, 1, mnt_args.as_slice()).unwrap();
    let mut mnt_dec = XdrDecoder::new(&mnt_rep);
    assert_eq!(mnt_dec.read_u32().unwrap(), 0);
    let root_fh = mnt_dec.read_opaque().unwrap().to_vec();
    assert!(!root_fh.is_empty());

    send_rpc_call(&mut stream, 3, NFS_PROG, NFS_VERS, 0, &[]).unwrap();
    drop(stream);
    drop(nfs);

    // 3. macOS Seatbelt .sb profile generation check (portable pure-Rust policy check)
    let sb = generate_seatbelt_profile(&SandboxPolicy {
        mount_root: Some(tmp.path().to_path_buf()),
        allowed_ro_paths: vec![tmp.path().join("ro")],
        allowed_rw_paths: vec![tmp.path().join("rw")],
        ..Default::default()
    })
    .unwrap();
    assert!(sb.contains("(version 1)"));
    assert!(sb.contains("(deny default)"));

    // 4. Live OS Sandbox Enforcement + Audit (Windows Job Object + Restricted Token OR Linux Landlock/rlimit)
    let sb_caps = probe_sandbox_capabilities();
    assert_eq!(sb_caps.platform, std::env::consts::OS);
    let allowed_dir = tmp.path().join("sb_allowed");
    let forbidden_dir = tmp.path().join("sb_forbidden");
    fs::create_dir_all(&allowed_dir).unwrap();
    fs::create_dir_all(&forbidden_dir).unwrap();
    let allowed_file = allowed_dir.join("inside.txt");
    fs::write(&allowed_file, b"sandbox-gate-ok").unwrap();
    let forbidden_file = forbidden_dir.join("escape.txt");

    let sb_policy = SandboxPolicy {
        allowed_ro_paths: vec![allowed_dir.clone()],
        allowed_rw_paths: vec![],
        mount_root: Some(allowed_dir.clone()),
        max_open_files: Some(128),
        max_file_size_bytes: Some(1024 * 1024),
        max_address_space_bytes: Some(128 * 1024 * 1024),
        modes: SandboxMode {
            enable_landlock: true,
            enable_no_new_privs: true,
            enable_rlimits: true,
            allow_system_libs: true,
            require_hard_enforcement: true,
            ..Default::default()
        },
    };

    #[cfg(target_os = "windows")]
    {
        let out_ok = SandboxLauncher::run_command_with_audit(
            &sb_policy,
            "cmd.exe",
            &["/C", "type", allowed_file.to_str().unwrap()],
            audit.as_ref(),
        )
        .unwrap();
        assert_eq!(out_ok.exit_code, 0);
        assert_eq!(out_ok.stdout, b"sandbox-gate-ok");

        let write_cmd = format!("echo escape > \"{}\"", forbidden_file.display());
        let out_deny = SandboxLauncher::run_command_with_audit(
            &sb_policy,
            "cmd.exe",
            &["/C", &write_cmd],
            audit.as_ref(),
        )
        .unwrap();
        assert_ne!(out_deny.exit_code, 0);
        assert!(!forbidden_file.exists());
    }

    #[cfg(target_os = "linux")]
    {
        if !sb_caps.diagnostics.iter().any(|d| d.contains("unsupported")) {
            let out_ok = SandboxLauncher::run_command_with_audit(
                &sb_policy,
                "/bin/cat",
                &[allowed_file.to_str().unwrap()],
                audit.as_ref(),
            )
            .unwrap();
            assert_eq!(out_ok.exit_code, 0);
            assert_eq!(out_ok.stdout, b"sandbox-gate-ok");

            let out_deny = SandboxLauncher::run_command_with_audit(
                &sb_policy,
                "/bin/sh",
                &["-c", &format!("echo x > {}", forbidden_file.display())],
                audit.as_ref(),
            )
            .unwrap();
            assert_ne!(out_deny.exit_code, 0);
            assert!(!forbidden_file.exists());
        }
    }

    // Epoch invalidation on rollback + verify tamper-evident platform JSONL audit file
    core.ver().rollback(br, base_commit, now_unix_ns()).unwrap();
    let br_meta = core.meta().get_branch(br).unwrap().unwrap();
    mgr.invalidate_branch(br, br_meta.epoch);
    assert!(JsonlAuditSink::verify_file(&audit_path).unwrap() >= 1);
}
