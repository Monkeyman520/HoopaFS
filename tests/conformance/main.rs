use bytes::Bytes;
use fs_core::{
    BatchOp, BranchEpoch, BranchId, CapabilitySet, ChangeSummary, DurabilityMode,
    AdvisoryLockKind, FilesystemProfile, FilesystemProvider, FsError, HoopaCore,
    InvalidationHook, LayoutConfig, OpenFlags, PACK_SEGMENT_SIZE_MIN, PoolId, PoolReservesConfig,
    PortabilityProfile, PosixLockRange, QuotaConfig, ROOT_INODE_ID, SeekWhence, SessionId,
    VolumeId, WorkspaceId, XattrSetFlags,
};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use parking_lot::Mutex;
use std::sync::Arc;
use tempfile::tempdir;

struct HookSpy(Mutex<Vec<(BranchId, BranchEpoch)>>);
impl InvalidationHook for HookSpy {
    fn on_branch_rollback(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        self.0.lock().push((branch_id, new_epoch));
    }
}

fn verify_backend_conformance(label: &str, core: HoopaCore, is_durable: bool) {
    let hook = Arc::new(HookSpy(Mutex::new(Vec::new())));
    core.ver().register_invalidation_hook(hook.clone());

    let vol = VolumeId(1);
    let (main_br, init_commit) = core.init_volume(vol, 0o755).unwrap();
    let qcfg = QuotaConfig {
        max_logical_bytes: Some(256 * 1024),
        max_inodes: Some(128),
        max_exclusive_write_bytes: Some(256 * 1024),
        max_dirty_bytes: 256 * 1024,
        max_concurrent_ops: 64,
    };
    let ws1 = core.open_workspace(
        WorkspaceId(1),
        vol,
        main_br,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        qcfg,
        !is_durable,
    );
    let s1 = core.new_session(SessionId(1), ws1.id, "s1");
    let s2 = core.new_session(SessionId(2), ws1.id, "s2");

    // FS-001..011 + FS-009 ENOTSUP + INV-012 + INV-018
    core.fs().mkdir(&ws1, &s1, "/dir", 0o755, 1).unwrap();
    core.fs()
        .write_file(&ws1, &s1, "/dir/a.txt", b"alpha", 2)
        .unwrap();
    let q_before = core.quota().usage(ws1.id);
    core.fs()
        .as_ref()
        .link(&ws1, &s1, "/dir/a.txt", "/dir/b.txt")
        .unwrap();
    let stat_a = core.fs().stat(&ws1, &s1, "/dir/a.txt").unwrap();
    let stat_b = core.fs().stat(&ws1, &s1, "/dir/b.txt").unwrap();
    assert_eq!(stat_a.id, stat_b.id);
    assert_eq!(stat_a.nlink, 2);
    assert_eq!(
        core.fs().read_file(&ws1, &s1, "/dir/b.txt").unwrap().as_ref(),
        b"alpha"
    );
    let q_after = core.quota().usage(ws1.id);
    assert_eq!(
        q_before.logical_inodes, q_after.logical_inodes,
        "{label}: link must charge 0 unique inodes"
    );
    core.fs().unlink(&ws1, &s1, "/dir/b.txt").unwrap();
    assert_eq!(core.fs().stat(&ws1, &s1, "/dir/a.txt").unwrap().nlink, 1);

    // FS-013 Xattr lifecycle + XattrLimits
    core.fs()
        .as_ref()
        .setxattr(
            &ws1,
            &s1,
            "/dir/a.txt",
            "user.k",
            b"val",
            XattrSetFlags::Create,
            2,
        )
        .unwrap();
    assert_eq!(
        core.fs()
            .as_ref()
            .getxattr(&ws1, &s1, "/dir/a.txt", "user.k")
            .unwrap(),
        b"val"
    );
    assert_eq!(
        core.fs()
            .as_ref()
            .listxattr(&ws1, &s1, "/dir/a.txt")
            .unwrap(),
        vec!["user.k".to_string()]
    );
    assert!(
        core.fs()
            .as_ref()
            .setxattr(
                &ws1,
                &s1,
                "/dir/a.txt",
                "trusted.disallowed",
                b"x",
                XattrSetFlags::Default,
                2,
            )
            .is_err()
    );
    core.fs()
        .as_ref()
        .removexattr(&ws1, &s1, "/dir/a.txt", "user.k", 2)
        .unwrap();

    // FS-012 Sparse File (punch_hole / fallocate / lseek_hole)
    let sparse_data = vec![0x5Au8; 16 * 1024];
    core.fs()
        .write_file(&ws1, &s1, "/dir/sparse.bin", &sparse_data, 2)
        .unwrap();
    core.fs()
        .as_ref()
        .punch_hole(&ws1, &s1, "/dir/sparse.bin", 4096, 8192, 2)
        .unwrap();
    let sp_stat = core.fs().stat(&ws1, &s1, "/dir/sparse.bin").unwrap();
    assert_eq!(sp_stat.size, 16 * 1024);
    assert!(sp_stat.blocks < 32, "{label}: expected fewer blocks after hole punch");
    assert_eq!(
        core.fs()
            .as_ref()
            .lseek_hole(&ws1, &s1, sp_stat.id, 4096, SeekWhence::Hole)
            .unwrap(),
        4096
    );
    assert_eq!(
        core.fs()
            .as_ref()
            .lseek_hole(&ws1, &s1, sp_stat.id, 4096, SeekWhence::Data)
            .unwrap(),
        12 * 1024
    );
    core.fs().unlink(&ws1, &s1, "/dir/sparse.bin").unwrap();

    // FS-014 Advisory Locks (flock + fcntl byte-range + conflict + release)
    let lh1 = core
        .fs()
        .open(&ws1, &s1, "/dir/a.txt", OpenFlags::read_write(), 0o644, 2)
        .unwrap();
    let lh2 = core
        .fs()
        .open(&ws1, &s2, "/dir/a.txt", OpenFlags::read_write(), 0o644, 2)
        .unwrap();
    core.fs()
        .as_ref()
        .flock(&ws1, &s1, lh1.id, AdvisoryLockKind::Exclusive, true)
        .unwrap();
    assert!(matches!(
        core.fs()
            .as_ref()
            .flock(&ws1, &s2, lh2.id, AdvisoryLockKind::Shared, true),
        Err(FsError::WouldBlock(_))
    ));
    core.fs()
        .as_ref()
        .setlk(
            &ws1,
            &s1,
            lh1.id,
            PosixLockRange {
                kind: AdvisoryLockKind::Exclusive,
                start: 0,
                len: Some(4),
                owner_id: 1,
                pid: 101,
            },
        )
        .unwrap();
    let conflict = core
        .fs()
        .as_ref()
        .getlk(
            &ws1,
            &s2,
            lh2.id,
            PosixLockRange {
                kind: AdvisoryLockKind::Shared,
                start: 2,
                len: Some(4),
                owner_id: 2,
                pid: 202,
            },
        )
        .unwrap();
    assert!(conflict.is_some());
    core.fs().close(lh1.id, 2).unwrap();
    core.fs().close(lh2.id, 2).unwrap();
    assert_eq!(core.fs().stat(&ws1, &s1, "/dir/a.txt").unwrap().nlink, 1);
    assert!(matches!(
        core.fs().stat(&ws1, &s1, "/../escape").unwrap_err(),
        FsError::NamespaceEscape(_)
    ));
    assert!(matches!(
        core.fs()
            .create_file(&ws1, &s1, "/dir/A.TXT", 0o644, 3)
            .unwrap_err(),
        FsError::PortabilityViolation(_)
    ));
    assert!(matches!(
        core.fs()
            .create_file(&ws1, &s1, "/dir/NUL.log", 0o644, 4)
            .unwrap_err(),
        FsError::PortabilityViolation(_)
    ));

    // INV-005 / INV-006 / INV-019: Snapshot & Branch CoW isolation
    let snap = core
        .ver()
        .create_snapshot(vol, main_br, "snap1".into(), is_durable, 5)
        .unwrap();
    assert_eq!(snap.durable, is_durable);
    let child_meta = core
        .ver()
        .clone_from_snapshot(vol, snap.id, "child".into(), 6)
        .unwrap();
    let ws_child = core.open_workspace(
        WorkspaceId(2),
        vol,
        child_meta.id,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        qcfg,
        !is_durable,
    );
    let sc = core.new_session(SessionId(3), ws_child.id, "sc");

    // Large payload (> 1 KiB inline threshold) exercises BlobStore extents
    let large = vec![0x42u8; 4096];
    core.fs()
        .write_file(&ws_child, &sc, "/dir/a.txt", &large, 7)
        .unwrap();
    assert_eq!(
        core.fs().read_file(&ws1, &s1, "/dir/a.txt").unwrap().as_ref(),
        b"alpha"
    );
    assert_eq!(
        core.fs()
            .read_file(&ws_child, &sc, "/dir/a.txt")
            .unwrap()
            .as_ref(),
        large.as_slice()
    );

    // INV-013 single-Core coherence + Vectored IO + INV-008 open-unlinked + INV-021 revocation
    let h1 = core
        .fs()
        .open(&ws1, &s1, "/dir/a.txt", OpenFlags::read_write(), 0o644, 8)
        .unwrap();
    let h2 = core
        .fs()
        .open(&ws1, &s2, "/dir/a.txt", OpenFlags::read_only(), 0o644, 9)
        .unwrap();
    core.fast_path()
        .writev(h1.id, 0, &[Bytes::from_static(b"BETA_")])
        .unwrap();
    assert_eq!(
        core.fast_path().read_at(h2.id, 0, 5).unwrap().as_ref(),
        b"BETA_"
    );
    core.fs().unlink(&ws1, &s1, "/dir/a.txt").unwrap();
    assert_eq!(
        core.fast_path().read_at(h2.id, 0, 5).unwrap().as_ref(),
        b"BETA_"
    );
    core.caps().revoke_session(s2.id);
    assert!(matches!(
        core.fast_path().read_at(h2.id, 0, 5).unwrap_err(),
        FsError::PermissionDenied(_)
    ));
    core.fs().close(h2.id, 10).unwrap();

    // INV-030 apply_batch atomicity
    assert!(
        core.fs()
            .apply_batch(
                &ws_child,
                &sc,
                vec![
                    BatchOp::WriteFile {
                        path: "/ok.txt".into(),
                        data: b"123".to_vec(),
                    },
                    BatchOp::Unlink {
                        path: "/does_not_exist".into(),
                    },
                ],
                11,
            )
            .is_err()
    );
    assert_eq!(
        core.fs().stat(&ws_child, &sc, "/ok.txt").unwrap_err(),
        FsError::NotFound
    );

    // VER-013 Ephemeral Turn Checkpoint
    let ckpt = core
        .ver()
        .create_ephemeral_checkpoint(child_meta.id, 12)
        .unwrap();
    core.fs()
        .write_file(&ws_child, &sc, "/ephem.txt", b"temp", 13)
        .unwrap();
    core.ver().rollback_ephemeral_checkpoint(ckpt).unwrap();
    assert_eq!(
        core.fs().stat(&ws_child, &sc, "/ephem.txt").unwrap_err(),
        FsError::NotFound
    );

    // EVT-001 watch_commits + INV-029 Rollback ESTALE + INV-027 ResyncRequired
    let c = core
        .ver()
        .publish_commit(
            main_br,
            Some(label.into()),
            ChangeSummary::default(),
            14,
        )
        .unwrap();
    let feed = core.ver().watch_commits(main_br, 0, 10).unwrap();
    assert!(feed.iter().any(|e| e.commit_id == c.id));
    let seen_seq = feed.last().unwrap().seq;

    let rolled = core.ver().rollback(main_br, init_commit, 15).unwrap();
    assert_eq!(rolled.epoch.0, 2);
    assert!(!hook.0.lock().is_empty());
    assert_eq!(
        core.fast_path().read_at(h1.id, 0, 5).unwrap_err(),
        FsError::StaleEpoch
    );
    assert_eq!(
        core.ver().watch_commits(main_br, seen_seq, 10).unwrap_err(),
        FsError::ResyncRequired
    );
    let _ = core.fs().close(h1.id, 16);

    assert!(
        core.scrub().run_scrub(None).unwrap().is_clean(),
        "scrub failed for {label}"
    );
    let _ = core.gc().run_gc(None, &[]).unwrap();
}

#[test]
fn conformance_across_all_six_stage1_backends() {
    let dir = tempdir().unwrap();

    let backends = vec![
        (
            "Memory",
            StorageBackendKind::Memory,
            FilesystemProfile::EphemeralAgent,
            DurabilityMode::Volatile,
            false,
        ),
        (
            "RouteD+Pack",
            StorageBackendKind::Pack {
                path: dir.path().join("rd_pack"),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 8,
                },
                segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
            true,
        ),
        (
            "RouteC+Pack",
            StorageBackendKind::Pack {
                path: dir.path().join("rc_pack"),
                meta_kind: MetadataBackendKind::RouteC {
                    max_chain_depth: Some(4),
                },
                segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
            true,
        ),
        (
            "DualRegion",
            StorageBackendKind::DualRegionImage {
                path: dir.path().join("dual.img"),
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
            true,
        ),
        (
            "RedbST005",
            StorageBackendKind::RedbSingleFile {
                path: dir.path().join("redb.img"),
                inline_threshold: Some(1024),
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
            true,
        ),
        (
            "RouteD+LocalDir",
            StorageBackendKind::LocalDir {
                path: dir.path().join("local_dir"),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 8,
                },
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
            true,
        ),
    ];

    for (label, kind, profile, durability, is_durable) in backends {
        let core = open_pool(
            kind,
            PoolOpenOptions {
                pool_id: PoolId(1),
                profile,
                durability,
                reserves: PoolReservesConfig::default(),
                layout: LayoutConfig::default(),
                l1_cache_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap_or_else(|e| panic!("open {label} failed: {e}"));
        verify_backend_conformance(label, core, is_durable);
    }
}
