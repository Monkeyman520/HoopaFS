use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

use fs_core::{
    AuditAction, AuditSink, CapabilitySet, CipherSuite, DurabilityMode, EncryptionPolicy,
    EncryptionScope, FilesystemProfile, FilesystemProvider, FrozenLower, FsError, HoopaCore,
    KdfParams, LayoutConfig, OverlayCopyUpMode, PoolId, PoolReservesConfig, PortabilityProfile,
    QuotaConfig, ROOT_INODE_ID, SessionId, SharedKeyProvider, VolumeId, WorkspaceId, XattrSetFlags,
};
use fs_crypto::{
    FileEnvelopeKmsProvider, KmsKeyProvider, MemoryAuditSink, OsKeychainProvider,
    PassphraseKeyProvider,
};
use fs_image::{
    BackupLayoutKind, BackupOptions, CRYPTO_FLAG_FULL_ENCRYPTION, ExportOptions,
    FEATURE_P1_ENCRYPTED, ImageViewSelector, MerkleTree, PFS_BLOCK_SIZE,
    PFS_ENCRYPTED_BLOCK_STRIDE, PFS_HEADER_SIZE, PfsCryptoBootstrap, PfsHeader, PortableImageLower,
    RestoreOptions, add_pfs_key_slot, create_native_backup_with_options, export_branch,
    export_directory, export_pool, export_snapshot, export_volume, export_workspace, inspect_image,
    inspect_image_with_keys, restore_native_backup, restore_to_directory, restore_to_pool,
    revoke_pfs_key_slot, rotate_pfs_key_slots, verify_image, verify_image_with_keys,
    verify_native_backup,
};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use tempfile::tempdir;

fn make_pack_core(dir: &Path) -> HoopaCore {
    open_pool(
        StorageBackendKind::Pack {
            path: dir.to_path_buf(),
            meta_kind: MetadataBackendKind::RouteD {
                checkpoint_every: 32,
            },
            segment_size_bytes: 16 * 1024 * 1024,
        },
        PoolOpenOptions {
            pool_id: PoolId(11),
            profile: FilesystemProfile::DurableStorage,
            durability: DurabilityMode::Durable,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig::default(),
            l1_cache_bytes: 4 * 1024 * 1024,
        },
    )
    .unwrap()
}

fn fast_policy(cipher: CipherSuite) -> EncryptionPolicy {
    EncryptionPolicy {
        scope: EncryptionScope::FullEncryption,
        cipher,
        kdf: KdfParams::fast_for_tests(),
        block_size: PFS_BLOCK_SIZE,
    }
}

fn pass_provider(pass: &str) -> SharedKeyProvider {
    Arc::new(PassphraseKeyProvider::with_kdf(
        pass,
        KdfParams::fast_for_tests(),
    ))
}

#[test]
fn encrypted_pfs_roundtrip_both_ciphers_multi_git_xattrs_hardlinks_symlinks() {
    for cipher in [CipherSuite::XChaCha20Poly1305, CipherSuite::Aes256Gcm] {
        let tmp = tempdir().unwrap();
        let core = make_pack_core(&tmp.path().join("src_pool"));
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
        let sess = core.new_session(SessionId(1), WorkspaceId(1), "seed");

        // Multi-Git repos + nested files + xattrs + hardlinks + symlinks + multi-block payload + empty file
        core.fs().mkdir(&ws, &sess, "/services", 0o755, 10).unwrap();
        core.fs()
            .mkdir(&ws, &sess, "/services/api", 0o755, 11)
            .unwrap();
        core.fs()
            .mkdir(&ws, &sess, "/services/api/.git", 0o755, 12)
            .unwrap();
        core.fs()
            .write_file(
                &ws,
                &sess,
                "/services/api/.git/HEAD",
                b"ref: refs/heads/main\n",
                13,
            )
            .unwrap();
        core.fs()
            .write_file(
                &ws,
                &sess,
                "/services/api/main.rs",
                b"fn main() { println!(\"api\"); }\n",
                14,
            )
            .unwrap();
        core.fs()
            .symlink(&ws, &sess, "/services/api/entry.rs", "main.rs", 15)
            .unwrap();

        core.fs().mkdir(&ws, &sess, "/libs", 0o755, 16).unwrap();
        core.fs()
            .mkdir(&ws, &sess, "/libs/core", 0o755, 17)
            .unwrap();
        core.fs()
            .mkdir(&ws, &sess, "/libs/core/.git", 0o755, 18)
            .unwrap();
        core.fs()
            .write_file(
                &ws,
                &sess,
                "/libs/core/.git/HEAD",
                b"ref: refs/heads/main\n",
                19,
            )
            .unwrap();

        // Hardlink + xattrs
        core.fs().mkdir(&ws, &sess, "/shared", 0o755, 20).unwrap();
        core.fs()
            .as_ref()
            .setxattr(
                &ws,
                &sess,
                "/shared",
                "user.vault_dir",
                b"dir-secret-xattr",
                XattrSetFlags::Create,
                21,
            )
            .unwrap();
        let hl_payload = b"hardlink-confidential-payload-0123456789";
        core.fs()
            .write_file(&ws, &sess, "/shared/alpha.txt", hl_payload, 22)
            .unwrap();
        core.fs()
            .as_ref()
            .setxattr(
                &ws,
                &sess,
                "/shared/alpha.txt",
                "user.classification",
                b"top-secret",
                XattrSetFlags::Create,
                23,
            )
            .unwrap();
        core.fs()
            .as_ref()
            .link(&ws, &sess, "/shared/alpha.txt", "/shared/beta.txt")
            .unwrap();

        // Empty file + multi-block payload (> 3 * 64 KiB)
        core.fs()
            .write_file(&ws, &sess, "/empty.txt", b"", 24)
            .unwrap();
        let big_len = 3 * PFS_BLOCK_SIZE + 5432;
        let big_payload: Vec<u8> = (0..big_len)
            .map(|i| ((i * 37 + (i >> 8)) & 0xFF) as u8)
            .collect();
        core.fs()
            .write_file(&ws, &sess, "/big.bin", &big_payload, 25)
            .unwrap();

        let snap = core
            .ver()
            .create_snapshot(VolumeId(1), main_br, "v1".into(), true, 26)
            .unwrap();

        let kms = Arc::new(FileEnvelopeKmsProvider::in_memory());
        kms.create_key("kek-1").unwrap();
        let kms_kp: SharedKeyProvider = Arc::new(KmsKeyProvider::new(kms.clone(), "kek-1"));
        let pass_kp = pass_provider("hunter2-stage5");
        let audit = Arc::new(MemoryAuditSink::new(256));

        let exp_opts = ExportOptions {
            portability: PortabilityProfile::Portable,
            strict_git: true,
            now_ns: 1000,
            encryption: Some(fast_policy(cipher)),
            key_providers: vec![kms_kp.clone()],
            audit: Some(audit.clone()),
            passphrase: Some("hunter2-stage5".into()),
            slot_label: Some("primary".into()),
            compression: None,
        };

        let p_branch = tmp.path().join("branch.pfs");
        let p_snap = tmp.path().join("snap.pfs");
        let p_ws = tmp.path().join("ws.pfs");
        let p_vol = tmp.path().join("vol.pfs");
        let p_pool = tmp.path().join("pool.pfs");

        let res = export_branch(&core, VolumeId(1), main_br, &p_branch, &exp_opts).unwrap();
        export_snapshot(&core, VolumeId(1), snap.id, &p_snap, &exp_opts).unwrap();
        export_workspace(core.fs().as_ref(), &ws, &sess, &p_ws, &exp_opts).unwrap();
        export_volume(&core, VolumeId(1), &p_vol, &exp_opts).unwrap();
        export_pool(&core, &p_pool, &exp_opts).unwrap();

        assert!(res.header.is_encrypted());
        assert_ne!(res.header.incompat_features & FEATURE_P1_ENCRYPTED, 0);
        assert_eq!(res.header.crypto_bootstrap_flags, CRYPTO_FLAG_FULL_ENCRYPTION);
        assert_eq!(res.manifest.git_report.repositories.len(), 2);

        // inspect_image without keys returns public crypto metadata only
        let locked_info = inspect_image(&p_branch).unwrap();
        assert!(locked_info.encrypted);
        assert!(!locked_info.unlocked);
        assert_eq!(locked_info.tree_count, 0);
        let bs = locked_info.crypto_bootstrap.unwrap();
        assert_eq!(bs.cipher, cipher);
        assert_eq!(bs.slots.len(), 2);

        // inspect_image_with_keys unlocks full manifest & trees
        let unlocked_info =
            inspect_image_with_keys(&p_branch, &[pass_kp.clone()], Some(audit.clone())).unwrap();
        assert!(unlocked_info.encrypted);
        assert!(unlocked_info.unlocked);
        assert_eq!(unlocked_info.tree_count, 1);
        assert_eq!(unlocked_info.manifest.git_report.repositories.len(), 2);

        // verify_image WITHOUT keys validates header, bootstrap, metadata_hash, and ciphertext Merkle!
        let ct_verify = verify_image(&p_branch).unwrap();
        assert!(ct_verify.encrypted);
        assert!(!ct_verify.decrypted_verified);
        assert_eq!(ct_verify.blocks_verified, 4);

        // verify_image_with_keys unlocks and verifies all blocks + AEAD tags!
        let full_verify =
            verify_image_with_keys(&p_branch, &[kms_kp.clone()], Some(audit.clone())).unwrap();
        assert!(full_verify.encrypted);
        assert!(full_verify.decrypted_verified);
        assert_eq!(full_verify.blocks_verified, 4);

        // Lazy Mount random reads using passphrase slot
        let lower = Arc::new(
            PortableImageLower::open_encrypted(
                &p_branch,
                ImageViewSelector::Default,
                vec![pass_kp.clone()],
                Some(audit.clone()),
            )
            .unwrap(),
        );
        assert!(lower.is_encrypted());
        assert_eq!(lower.telemetry().data_bytes_read, 0);
        assert_eq!(lower.telemetry().block_verifications, 0);

        let big_ino = lower.lookup(ROOT_INODE_ID, "big.bin").unwrap().unwrap();
        let empty_ino = lower.lookup(ROOT_INODE_ID, "empty.txt").unwrap().unwrap();
        assert!(lower.read_range(empty_ino, 0, 64).unwrap().is_empty());

        // Random read crossing block 1 -> block 2
        let off = (2 * PFS_BLOCK_SIZE - 128) as u64;
        let slice = lower.read_range(big_ino, off, 256).unwrap();
        assert_eq!(slice.as_ref(), &big_payload[off as usize..off as usize + 256]);
        assert_eq!(lower.telemetry().block_verifications, 2);

        // Hardlinks + xattrs via Lazy Mount
        let shared_ino = lower.lookup(ROOT_INODE_ID, "shared").unwrap().unwrap();
        let a_ino = lower.lookup(shared_ino, "alpha.txt").unwrap().unwrap();
        let b_ino = lower.lookup(shared_ino, "beta.txt").unwrap().unwrap();
        assert_eq!(a_ino, b_ino);
        assert_eq!(
            lower.getxattr(shared_ino, "user.vault_dir").unwrap(),
            b"dir-secret-xattr"
        );
        assert_eq!(
            lower.getxattr(b_ino, "user.classification").unwrap(),
            b"top-secret"
        );

        // Overlay over encrypted PortableImageLower
        let ov_core = open_pool(
            StorageBackendKind::Memory,
            PoolOpenOptions {
                profile: FilesystemProfile::EphemeralAgent,
                durability: DurabilityMode::Volatile,
                ..Default::default()
            },
        )
        .unwrap();
        let (ov_br, _) = ov_core.init_volume(VolumeId(9), 0o755).unwrap();
        let ov = ov_core.open_overlay_provider(ov_br, lower.clone(), OverlayCopyUpMode::ExtentCopyUp);
        let ov_ws = ov_core.open_workspace(
            WorkspaceId(9),
            VolumeId(9),
            ov_br,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let ov_sess = ov_core.new_session(SessionId(9), ov_ws.id, "ov");
        assert_eq!(
            ov.read_file(&ov_ws, &ov_sess, "/shared/beta.txt")
                .unwrap()
                .as_ref(),
            hl_payload
        );
        ov.write_file(&ov_ws, &ov_sess, "/overlay_note.txt", b"upper-write", 50)
            .unwrap();

        // Restore encrypted pool.pfs into a fresh pool via KMS slot
        let dst_pool = make_pack_core(&tmp.path().join("dst_pool"));
        let r_opts = RestoreOptions {
            overwrite: true,
            key_providers: vec![kms_kp.clone()],
            audit: Some(audit.clone()),
            ..Default::default()
        };
        let pool_rep = restore_to_pool(&p_pool, &dst_pool, &r_opts).unwrap();
        assert_eq!(pool_rep.restored_volumes, vec![VolumeId(1)]);
        dst_pool.meta().verify_integrity().unwrap();

        let d_br = dst_pool.meta().list_branches(VolumeId(1)).unwrap()[0].id;
        let d_ws = dst_pool.open_workspace(
            WorkspaceId(2),
            VolumeId(1),
            d_br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let d_sess = dst_pool.new_session(SessionId(2), d_ws.id, "verify");
        let sa = dst_pool.fs().stat(&d_ws, &d_sess, "/shared/alpha.txt").unwrap();
        let sb = dst_pool.fs().stat(&d_ws, &d_sess, "/shared/beta.txt").unwrap();
        assert_eq!(sa.id, sb.id);
        assert_eq!(sa.nlink, 2);
        assert_eq!(
            dst_pool.fs().read_file(&d_ws, &d_sess, "/big.bin").unwrap().as_ref(),
            big_payload.as_slice()
        );
        assert_eq!(
            dst_pool
                .fs()
                .readlink(&d_ws, &d_sess, "/services/api/entry.rs")
                .unwrap(),
            "main.rs"
        );
        assert_eq!(
            dst_pool
                .fs()
                .as_ref()
                .getxattr(&d_ws, &d_sess, "/shared/beta.txt", "user.classification")
                .unwrap(),
            b"top-secret"
        );

        // Restore encrypted branch.pfs to host directory
        let host_out = tmp.path().join("host_out");
        let dir_rep = restore_to_directory(&p_branch, &host_out, &r_opts).unwrap();
        assert!(dir_rep.bytes_restored >= big_payload.len() as u64);
        assert_eq!(fs::read(host_out.join("big.bin")).unwrap(), big_payload);
        assert_eq!(fs::read(host_out.join("shared/alpha.txt")).unwrap(), hl_payload);
        assert_eq!(fs::read(host_out.join("empty.txt")).unwrap(), b"");

        // Verify all other scopes (`snap`, `ws`, `vol`) unlock & verify cleanly
        verify_image_with_keys(&p_snap, &[pass_kp.clone()], None).unwrap();
        verify_image_with_keys(&p_ws, &[pass_kp.clone()], None).unwrap();
        verify_image_with_keys(&p_vol, &[pass_kp.clone()], None).unwrap();

        audit.verify_chain().unwrap();
        let events = audit.recent(64).unwrap();
        assert!(events.iter().any(|e| e.action == AuditAction::KeyUnlock));
    }
}

#[test]
fn encrypted_pfs_zero_plaintext_leak_disk_scan() {
    for cipher in [CipherSuite::XChaCha20Poly1305, CipherSuite::Aes256Gcm] {
        let tmp = tempdir().unwrap();
        let core = make_pack_core(&tmp.path().join("src_pool"));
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
        let sess = core.new_session(SessionId(1), ws.id, "leak-test");

        let secret_dir = "vault_dir_sentinel_991";
        let secret_file = "ultra_secret_filename_alpha_772.txt";
        let secret_sym = "secret_symlink_target_883";
        let secret_xattr_k = "user.confidential_attr_441";
        let secret_xattr_v = b"SECRET_XATTR_PAYLOAD_552";
        let secret_body = b"TOP_SECRET_FILE_CONTENT_NEEDLE_XYZ_663";

        core.fs()
            .mkdir(&ws, &sess, &format!("/{secret_dir}"), 0o755, 10)
            .unwrap();
        let file_path = format!("/{secret_dir}/{secret_file}");
        let mut big_secret = Vec::new();
        for _ in 0..3000 {
            big_secret.extend_from_slice(secret_body);
        }
        core.fs()
            .write_file(&ws, &sess, &file_path, &big_secret, 11)
            .unwrap();
        core.fs()
            .as_ref()
            .setxattr(
                &ws,
                &sess,
                &file_path,
                secret_xattr_k,
                secret_xattr_v,
                XattrSetFlags::Create,
                12,
            )
            .unwrap();
        core.fs()
            .symlink(
                &ws,
                &sess,
                &format!("/{secret_dir}/sym_leak_check"),
                secret_sym,
                13,
            )
            .unwrap();

        let out_dir = tmp.path().join("out");
        fs::create_dir_all(&out_dir).unwrap();
        let pfs_path = out_dir.join("sealed.pfs");
        let opts = ExportOptions {
            encryption: Some(fast_policy(cipher)),
            passphrase: Some("zero-leak-passphrase".into()),
            slot_label: Some("slot-0".into()),
            ..Default::default()
        };
        export_branch(&core, VolumeId(1), br, &pfs_path, &opts).unwrap();

        // Confirm no leftover temp staging files exist in out_dir
        let entries: Vec<_> = fs::read_dir(&out_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(entries, vec!["sealed.pfs".to_string()]);

        // Scan raw .pfs file on disk for every plaintext substring
        let raw_disk = fs::read(&pfs_path).unwrap();
        let needles: &[&[u8]] = &[
            secret_dir.as_bytes(),
            secret_file.as_bytes(),
            secret_sym.as_bytes(),
            secret_xattr_k.as_bytes(),
            secret_xattr_v,
            secret_body,
            b"sym_leak_check",
        ];
        for needle in needles {
            assert!(
                !raw_disk.windows(needle.len()).any(|w| w == *needle),
                "plaintext needle {:?} leaked into encrypted .pfs ({:?})",
                String::from_utf8_lossy(needle),
                cipher
            );
        }

        // Also test export_directory with encryption
        let host_src = tmp.path().join("host_src");
        fs::create_dir_all(host_src.join(secret_dir)).unwrap();
        fs::write(host_src.join(secret_dir).join(secret_file), secret_body).unwrap();
        let dir_pfs = out_dir.join("dir_sealed.pfs");
        export_directory(&host_src, &dir_pfs, &opts).unwrap();
        let raw_dir_pfs = fs::read(&dir_pfs).unwrap();
        for needle in [secret_dir.as_bytes(), secret_file.as_bytes(), secret_body] {
            assert!(
                !raw_dir_pfs.windows(needle.len()).any(|w| w == needle),
                "plaintext needle leaked in encrypted export_directory .pfs"
            );
        }
    }
}

#[test]
fn key_slot_addition_rotation_and_revocation_without_bulk_reencryption() {
    let tmp = tempdir().unwrap();
    let src_dir = tmp.path().join("src");
    fs::create_dir_all(&src_dir).unwrap();
    let payload = vec![0x5Au8; PFS_BLOCK_SIZE + 777];
    fs::write(src_dir.join("data.bin"), &payload).unwrap();

    let pfs = tmp.path().join("rotate.pfs");
    let pass_v1 = pass_provider("pass-v1");
    let pass_v2 = pass_provider("pass-v2");
    let kms = Arc::new(FileEnvelopeKmsProvider::in_memory());
    kms.create_key("kms-key").unwrap();
    let kms_kp: SharedKeyProvider = Arc::new(KmsKeyProvider::new(kms.clone(), "kms-key"));
    let audit = Arc::new(MemoryAuditSink::new(128));

    let exp = export_directory(
        &src_dir,
        &pfs,
        &ExportOptions {
            encryption: Some(fast_policy(CipherSuite::XChaCha20Poly1305)),
            key_providers: vec![pass_v1.clone()],
            audit: Some(audit.clone()),
            slot_label: Some("v1".into()),
            ..Default::default()
        },
    )
    .unwrap();

    let raw_before = fs::read(&pfs).unwrap();
    let data_ct_before = raw_before
        [exp.header.data_offset as usize..(exp.header.data_offset + exp.header.data_len) as usize]
        .to_vec();

    // 1. Add secondary KMS slot
    let slots_after_add = add_pfs_key_slot(
        &pfs,
        pass_v1.as_ref(),
        kms_kp.as_ref(),
        "kms-secondary",
        Some(audit.clone()),
    )
    .unwrap();
    assert_eq!(slots_after_add.len(), 2);

    // 2. Rotate pass_v1 -> pass_v2
    let slots_after_rot = rotate_pfs_key_slots(
        &pfs,
        pass_v1.as_ref(),
        pass_v2.as_ref(),
        "v2-passphrase",
        Some(audit.clone()),
    )
    .unwrap();
    assert_eq!(slots_after_rot.len(), 3);
    assert!(slots_after_rot[0].revoked);

    // Verify ciphertext blocks, root_hash, and metadata_hash did NOT change (zero bulk re-encryption!)
    let info_after_rot = inspect_image(&pfs).unwrap();
    assert_eq!(info_after_rot.header.root_hash, exp.header.root_hash);
    assert_eq!(info_after_rot.header.metadata_hash, exp.header.metadata_hash);
    let raw_after = fs::read(&pfs).unwrap();
    let data_ct_after = raw_after[info_after_rot.header.data_offset as usize
        ..(info_after_rot.header.data_offset + info_after_rot.header.data_len) as usize]
        .to_vec();
    assert_eq!(data_ct_before, data_ct_after);

    // Old pass_v1 fails closed
    let err = PortableImageLower::open_encrypted(
        &pfs,
        ImageViewSelector::Default,
        vec![pass_v1.clone()],
        Some(audit.clone()),
    )
    .err()
    .unwrap();
    assert!(matches!(err, FsError::DecryptionFailed(_) | FsError::KeyLocked(_)));

    // New pass_v2 and kms_kp both unlock and read identically
    for kp in [pass_v2.clone(), kms_kp.clone()] {
        let lower = PortableImageLower::open_encrypted(
            &pfs,
            ImageViewSelector::Default,
            vec![kp],
            Some(audit.clone()),
        )
        .unwrap();
        let ino = lower.lookup(ROOT_INODE_ID, "data.bin").unwrap().unwrap();
        assert_eq!(lower.read_range(ino, 0, payload.len()).unwrap().as_ref(), payload.as_slice());
    }

    // 3. Revoke pass_v2 using kms_kp; kms_kp still works, pass_v2 fails
    let pass_v2_slot_id = slots_after_rot
        .iter()
        .find(|s| s.label == "v2-passphrase")
        .unwrap()
        .slot_id;
    let slots_after_rev = revoke_pfs_key_slot(
        &pfs,
        kms_kp.as_ref(),
        pass_v2_slot_id,
        Some(audit.clone()),
    )
    .unwrap();
    assert!(slots_after_rev.iter().find(|s| s.slot_id == pass_v2_slot_id).unwrap().revoked);

    assert!(
        PortableImageLower::open_encrypted(
            &pfs,
            ImageViewSelector::Default,
            vec![pass_v2.clone()],
            None,
        )
        .is_err()
    );
    verify_image_with_keys(&pfs, &[kms_kp.clone()], Some(audit.clone())).unwrap();

    // Refuses to revoke the last active slot
    let kms_slot_id = slots_after_rev.iter().find(|s| !s.revoked).unwrap().slot_id;
    assert!(matches!(
        revoke_pfs_key_slot(&pfs, kms_kp.as_ref(), kms_slot_id, Some(audit.clone())),
        Err(FsError::InvalidArgument(_))
    ));

    audit.verify_chain().unwrap();
    let events = audit.recent(64).unwrap();
    assert!(events.iter().any(|e| e.action == AuditAction::KeyRotate));
    assert!(events.iter().any(|e| e.action == AuditAction::KeyRevoke));
}

#[test]
fn lazy_mount_merkle_tamper_in_o_log_n_and_fail_closed_security() {
    let tmp = tempdir().unwrap();
    let src_dir = tmp.path().join("src");
    fs::create_dir_all(&src_dir).unwrap();

    // 4 blocks total: file_a in block 0, file_d spanning into block 3
    let blk0_data = vec![0x11u8; PFS_BLOCK_SIZE];
    let blk1_2_data = vec![0x22u8; 2 * PFS_BLOCK_SIZE];
    let blk3_data = vec![0x33u8; 4096];
    fs::write(src_dir.join("a_blk0.bin"), &blk0_data).unwrap();
    fs::write(src_dir.join("b_mid.bin"), &blk1_2_data).unwrap();
    fs::write(src_dir.join("c_blk3.bin"), &blk3_data).unwrap();

    let pfs = tmp.path().join("secure.pfs");
    let kp = pass_provider("right-pass");
    let wrong_kp = pass_provider("wrong-pass");
    let audit = Arc::new(MemoryAuditSink::new(256));

    let exp = export_directory(
        &src_dir,
        &pfs,
        &ExportOptions {
            encryption: Some(fast_policy(CipherSuite::XChaCha20Poly1305)),
            key_providers: vec![kp.clone()],
            audit: Some(audit.clone()),
            ..Default::default()
        },
    )
    .unwrap();

    // 1. Open without keys -> KeyLocked; wrong passphrase -> DecryptionFailed; headless keychain -> CapabilityUnsupported
    assert!(matches!(
        PortableImageLower::open(&pfs, ImageViewSelector::Default),
        Err(FsError::KeyLocked(_))
    ));
    assert!(matches!(
        PortableImageLower::open_encrypted(
            &pfs,
            ImageViewSelector::Default,
            vec![wrong_kp.clone()],
            Some(audit.clone()),
        ),
        Err(FsError::DecryptionFailed(_))
    ));
    let headless: SharedKeyProvider = Arc::new(OsKeychainProvider::headless());
    assert!(matches!(
        export_directory(
            &src_dir,
            &tmp.path().join("headless_fail.pfs"),
            &ExportOptions {
                encryption: Some(fast_policy(CipherSuite::XChaCha20Poly1305)),
                key_providers: vec![headless.clone()],
                audit: Some(audit.clone()),
                ..Default::default()
            },
        ),
        Err(FsError::CapabilityUnsupported(_))
    ));
    // Also verify unlock with headless keychain against an OsKeychain slot fails closed with CapabilityUnsupported
    let keychain_slot_pfs = tmp.path().join("keychain_slot.pfs");
    {
        let raw = fs::read(&pfs).unwrap();
        let mut hdr = PfsHeader::from_bytes(&raw).unwrap();
        let boot_bytes = &raw[PFS_HEADER_SIZE..hdr.manifest_offset as usize];
        let mut boot = PfsCryptoBootstrap::decode(boot_bytes, &hdr).unwrap();
        boot.slots.push(fs_core::KeySlotMeta {
            slot_id: 99,
            kind: fs_core::KeySlotKind::OsKeychain,
            label: "os-keychain-slot".into(),
            key_epoch: boot.key_epoch,
            salt: [0x11; 32],
            kdf: KdfParams::fast_for_tests(),
            wrapped_key: vec![0u8; 48],
            wrap_nonce: vec![0u8; 24],
            key_id: Some("HoopaFS:test".into()),
            revoked: false,
            created_ns: 1,
        });
        let new_boot = boot.encode().unwrap();
        let delta = new_boot.len() as isize - boot_bytes.len() as isize;
        hdr.manifest_offset = (hdr.manifest_offset as isize + delta) as u64;
        hdr.metadata_offset = (hdr.metadata_offset as isize + delta) as u64;
        hdr.data_offset = (hdr.data_offset as isize + delta) as u64;
        hdr.merkle_offset = (hdr.merkle_offset as isize + delta) as u64;
        hdr.header_crc32c = hdr.compute_crc();
        let mut rebuilt = Vec::new();
        rebuilt.extend_from_slice(&hdr.to_bytes());
        rebuilt.extend_from_slice(&new_boot);
        rebuilt.extend_from_slice(&raw[(PFS_HEADER_SIZE + boot_bytes.len())..]);
        fs::write(&keychain_slot_pfs, rebuilt).unwrap();
    }
    assert!(matches!(
        PortableImageLower::open_encrypted(
            &keychain_slot_pfs,
            ImageViewSelector::Default,
            vec![headless],
            Some(audit.clone()),
        ),
        Err(FsError::CapabilityUnsupported(_))
    ));

    // 2. 1-byte ciphertext tamper in block 3 (`INV-031`)
    let tampered_blk3 = tmp.path().join("tampered_blk3.pfs");
    fs::copy(&pfs, &tampered_blk3).unwrap();
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&tampered_blk3)
            .unwrap();
        let off = exp.header.data_offset + 3 * (PFS_ENCRYPTED_BLOCK_STRIDE as u64) + 50;
        f.seek(SeekFrom::Start(off)).unwrap();
        f.write_all(&[0xFF]).unwrap();
    }

    // verify_image WITHOUT keys detects ciphertext tamper immediately
    assert!(matches!(
        verify_image(&tampered_blk3),
        Err(FsError::CorruptionDetected(_))
    ));

    // Lazy Mount opens without scanning data; block 0 read succeeds, block 3 read fails in O(log N) Merkle
    let lower = PortableImageLower::open_encrypted(
        &tampered_blk3,
        ImageViewSelector::Default,
        vec![kp.clone()],
        Some(audit.clone()),
    )
    .unwrap();
    let ino0 = lower.lookup(ROOT_INODE_ID, "a_blk0.bin").unwrap().unwrap();
    let ino3 = lower.lookup(ROOT_INODE_ID, "c_blk3.bin").unwrap().unwrap();
    assert_eq!(lower.read_range(ino0, 0, 64).unwrap().as_ref(), &[0x11u8; 64]);
    assert!(matches!(
        lower.read_range(ino3, 0, 64),
        Err(FsError::CorruptionDetected(_))
    ));

    // Atomic restore fails closed without creating target directory
    let dst_dir = tmp.path().join("should_not_exist");
    assert!(matches!(
        restore_to_directory(
            &tampered_blk3,
            &dst_dir,
            &RestoreOptions {
                key_providers: vec![kp.clone()],
                audit: Some(audit.clone()),
                ..Default::default()
            }
        ),
        Err(FsError::CorruptionDetected(_))
    ));
    assert!(!dst_dir.exists());

    // 3. Corrupted metadata ciphertext caught by metadata_hash BEFORE decryption
    let tampered_meta = tmp.path().join("tampered_meta.pfs");
    {
        let mut raw = fs::read(&pfs).unwrap();
        raw[exp.header.metadata_offset as usize + 4] ^= 0x01;
        fs::write(&tampered_meta, raw).unwrap();
    }
    assert!(matches!(
        verify_image(&tampered_meta),
        Err(FsError::CorruptionDetected(_))
    ));
    assert!(matches!(
        PortableImageLower::open_encrypted(
            &tampered_meta,
            ImageViewSelector::Default,
            vec![kp.clone()],
            None,
        ),
        Err(FsError::CorruptionDetected(_))
    ));

    // 4. Corrupted KeySlot wrapped_key rejects unlock cleanly
    let tampered_slot = tmp.path().join("tampered_slot.pfs");
    {
        let raw = fs::read(&pfs).unwrap();
        let mut hdr = PfsHeader::from_bytes(&raw).unwrap();
        let boot_bytes = &raw[PFS_HEADER_SIZE..hdr.manifest_offset as usize];
        let mut boot = PfsCryptoBootstrap::decode(boot_bytes, &hdr).unwrap();
        boot.slots[0].wrapped_key[5] ^= 0x80;
        let new_boot = boot.encode().unwrap();
        let delta = new_boot.len() as isize - boot_bytes.len() as isize;
        hdr.manifest_offset = (hdr.manifest_offset as isize + delta) as u64;
        hdr.metadata_offset = (hdr.metadata_offset as isize + delta) as u64;
        hdr.data_offset = (hdr.data_offset as isize + delta) as u64;
        hdr.merkle_offset = (hdr.merkle_offset as isize + delta) as u64;
        hdr.header_crc32c = hdr.compute_crc();
        let mut rebuilt = Vec::new();
        rebuilt.extend_from_slice(&hdr.to_bytes());
        rebuilt.extend_from_slice(&new_boot);
        rebuilt.extend_from_slice(&raw[(PFS_HEADER_SIZE + boot_bytes.len())..]);
        fs::write(&tampered_slot, rebuilt).unwrap();
    }
    assert!(matches!(
        PortableImageLower::open_encrypted(
            &tampered_slot,
            ImageViewSelector::Default,
            vec![kp.clone()],
            Some(audit.clone()),
        ),
        Err(FsError::DecryptionFailed(_))
    ));

    // 5. Block-swap splicing attack (swap ciphertext block 0 & 1 and forge Merkle root to match) -> caught by AAD block_index!
    let spliced = tmp.path().join("spliced_blocks.pfs");
    {
        let mut raw = fs::read(&pfs).unwrap();
        let mut hdr = PfsHeader::from_bytes(&raw).unwrap();
        let d_off = hdr.data_offset as usize;
        let stride = PFS_ENCRYPTED_BLOCK_STRIDE;
        let (left, right) = raw[d_off..d_off + 2 * stride].split_at_mut(stride);
        left.swap_with_slice(right);

        // Rebuild Merkle tree over swapped ciphertext blocks and update header + footer
        let mut ct_blocks: Vec<&[u8]> = Vec::new();
        for blk_idx in 0..hdr.expected_block_count() {
            let start = d_off + blk_idx * stride;
            let end = (start + stride).min(d_off + hdr.data_len as usize);
            ct_blocks.push(&raw[start..end]);
        }
        let forged_tree = MerkleTree::build(&ct_blocks);
        let forged_mk_bytes = serde_json::to_vec(&forged_tree).unwrap();
        hdr.root_hash = forged_tree.root;
        hdr.merkle_len = forged_mk_bytes.len() as u64;
        hdr.header_crc32c = hdr.compute_crc();
        let footer = fs_image::PfsFooter {
            magic: fs_core::MAGIC_PFS_FOOTER,
            root_hash: forged_tree.root,
            metadata_hash: hdr.metadata_hash,
        }
        .to_bytes();

        let mut rebuilt = Vec::new();
        rebuilt.extend_from_slice(&hdr.to_bytes());
        rebuilt.extend_from_slice(&raw[PFS_HEADER_SIZE..hdr.merkle_offset as usize]);
        rebuilt.extend_from_slice(&forged_mk_bytes);
        rebuilt.extend_from_slice(&footer);
        fs::write(&spliced, rebuilt).unwrap();
    }
    let spliced_lower = PortableImageLower::open_encrypted(
        &spliced,
        ImageViewSelector::Default,
        vec![kp.clone()],
        Some(audit.clone()),
    )
    .unwrap();
    let s_ino0 = spliced_lower
        .lookup(ROOT_INODE_ID, "a_blk0.bin")
        .unwrap()
        .unwrap();
    assert!(matches!(
        spliced_lower.read_range(s_ino0, 0, 64),
        Err(FsError::DecryptionFailed(_))
    ));

    audit.verify_chain().unwrap();
    let events = audit.recent(128).unwrap();
    assert!(events.iter().any(|e| e.action == AuditAction::IntegrityTamper));
    assert!(events.iter().any(|e| e.action == AuditAction::DecryptionError));
}

#[test]
fn native_backup_preserves_encryption_status_metadata() {
    let tmp = tempdir().unwrap();
    let src_pool = tmp.path().join("src_pool");
    let bak_dir = tmp.path().join("bak_dir");
    let dst_pool = tmp.path().join("dst_pool");

    let core = make_pack_core(&src_pool);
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
    let sess = core.new_session(SessionId(1), ws.id, "bak");
    core.fs()
        .write_file(&ws, &sess, "/secret.txt", b"backup-payload", 1)
        .unwrap();
    core.blob().sync_staged().unwrap();
    core.meta().sync_durable().unwrap();

    let policy = fast_policy(CipherSuite::Aes256Gcm);
    let audit = Arc::new(MemoryAuditSink::new(64));
    let manifest = create_native_backup_with_options(
        &src_pool,
        BackupLayoutKind::RouteDPack,
        &bak_dir,
        Some(&core),
        &BackupOptions {
            overwrite: false,
            encryption: Some(policy.clone()),
            audit: Some(audit.clone()),
        },
    )
    .unwrap();
    assert!(manifest.encrypted);
    assert_eq!(manifest.encryption, Some(policy.clone()));

    let verified = verify_native_backup(&bak_dir).unwrap();
    assert!(verified.manifest.encrypted);
    assert_eq!(verified.manifest.encryption, Some(policy.clone()));
    drop(core);

    let restored = restore_native_backup(&bak_dir, &dst_pool, false).unwrap();
    assert!(restored.encrypted);
    assert_eq!(restored.encryption, Some(policy));
    audit.verify_chain().unwrap();
}
