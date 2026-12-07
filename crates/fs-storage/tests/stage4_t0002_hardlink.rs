use fs_core::{
    CapabilitySet, CoreConfig, DurabilityMode, FilesystemProfile, FilesystemProvider, FsError,
    Generation, HoopaCore, InodeId, InodeMeta, MAX_NLINK, MetaOp, MutationPlan,
    OVERLAY_LOWER_INO_BASE, OpenFlags, OverlayCopyUpMode, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, ReadCheck, SessionId, SharedBlobStore,
    SharedMetadataStore, SnapshotLower, VolumeId, WorkspaceId,
};
use fs_storage::{
    DualRegionContainer, MemoryBlobStore, MemoryMetadataStore, PackConfig, PackSegmentStore,
    RedbSingleFileStore, RouteCMetadataStore, RouteDMetadataStore,
};
use std::sync::Arc;
use tempfile::tempdir;

fn make_route_d_core(dir: &std::path::Path) -> HoopaCore {
    let meta = Arc::new(
        RouteDMetadataStore::open_dir(
            &dir.join("meta"),
            PoolId(1),
            DurabilityMode::Durable,
            100,
        )
        .unwrap(),
    );
    let pack = Arc::new(
        PackSegmentStore::open_dir(
            &dir.join("pack"),
            PackConfig {
                durability: DurabilityMode::Durable,
                reserves: PoolReservesConfig::default(),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    HoopaCore::new(
        meta,
        pack,
        CoreConfig {
            profile: FilesystemProfile::DurableStorage,
            durability: DurabilityMode::Durable,
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn managed_hardlink_lifecycle_quota_and_errors() {
    let dir = tempdir().unwrap();
    let core = make_route_d_core(dir.path());
    let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        br,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig {
            max_logical_bytes: Some(32_768),
            max_inodes: Some(16),
            max_exclusive_write_bytes: Some(32_768),
            max_dirty_bytes: 1024 * 1024,
            max_concurrent_ops: 32,
        },
        false,
    );
    let sess = core.new_session(SessionId(1), ws.id, "hardlink-managed");

    core.fs().mkdir(&ws, &sess, "/dir", 0o755, 1).unwrap();
    let usage_before_file = core.quota().usage(ws.id);

    // 1. Multi-link (nlink = 3) sharing content
    let payload = vec![0x42u8; 4096];
    core.fs()
        .write_file(&ws, &sess, "/a.bin", &payload, 2)
        .unwrap();
    let st_a = core.fs().stat(&ws, &sess, "/a.bin").unwrap();
    assert_eq!(st_a.nlink, 1);
    let usage_after_write = core.quota().usage(ws.id);
    assert_eq!(usage_after_write.logical_bytes, usage_before_file.logical_bytes + 4096);
    assert_eq!(usage_after_write.logical_inodes, usage_before_file.logical_inodes + 1);

    core.fs().link(&ws, &sess, "/a.bin", "/b.bin").unwrap();
    let st_c = core
        .fs()
        .link_in_dir(&ws, &sess, st_a.id, ROOT_INODE_ID, "c.bin")
        .unwrap();
    assert_eq!(st_c.id, st_a.id);
    assert_eq!(st_c.nlink, 3);
    assert_eq!(core.fs().stat(&ws, &sess, "/a.bin").unwrap().nlink, 3);
    assert_eq!(core.fs().stat(&ws, &sess, "/b.bin").unwrap().nlink, 3);

    // DualTrackQuota: link() adds 0 logical bytes, 0 logical inodes, and 0 exclusive write bytes
    assert_eq!(core.quota().usage(ws.id), usage_after_write);
    assert!(core.meta().verify_integrity().unwrap().is_empty());

    // Shared content write through /b.bin is immediately visible through /a.bin and /c.bin
    let h_b = core
        .fs()
        .open(&ws, &sess, "/b.bin", OpenFlags::read_write(), 0o644, 3)
        .unwrap();
    core.fast_path()
        .write_at_scoped(ws.id, sess.id, h_b.id, 10, b"PATCHED")
        .unwrap();
    core.fs().close_scoped(&ws, &sess, h_b.id, 4).unwrap();
    let usage_after_patch = core.quota().usage(ws.id);
    assert_eq!(usage_after_patch.logical_bytes, usage_after_write.logical_bytes);
    assert_eq!(usage_after_patch.logical_inodes, usage_after_write.logical_inodes);
    assert_eq!(&core.fs().read_file(&ws, &sess, "/a.bin").unwrap()[10..17], b"PATCHED");
    assert_eq!(&core.fs().read_file(&ws, &sess, "/c.bin").unwrap()[10..17], b"PATCHED");

    // Rename onto same inode hardlink is a POSIX no-op
    core.fs().rename(&ws, &sess, "/c.bin", "/b.bin").unwrap();
    assert_eq!(core.fs().stat(&ws, &sess, "/a.bin").unwrap().nlink, 3);
    assert_eq!(core.fs().stat(&ws, &sess, "/c.bin").unwrap().nlink, 3);

    // Rename overwrite onto another multi-linked file decrements victim nlink without deleting it
    core.fs()
        .write_file(&ws, &sess, "/victim1.txt", b"victim", 5)
        .unwrap();
    core.fs()
        .link(&ws, &sess, "/victim1.txt", "/victim2.txt")
        .unwrap();
    let victim_id = core.fs().stat(&ws, &sess, "/victim1.txt").unwrap().id;
    let usage_with_victim = core.quota().usage(ws.id);
    core.fs()
        .rename(&ws, &sess, "/c.bin", "/victim2.txt")
        .unwrap();
    let st_v1 = core.fs().stat(&ws, &sess, "/victim1.txt").unwrap();
    assert_eq!(st_v1.id, victim_id);
    assert_eq!(st_v1.nlink, 1);
    assert_eq!(core.quota().usage(ws.id), usage_with_victim);
    core.fs().unlink(&ws, &sess, "/victim1.txt").unwrap();
    assert_eq!(core.quota().usage(ws.id), usage_after_patch);

    // Unlink /b.bin preserves /a.bin and /victim2.txt and does NOT subtract quota
    core.fs().unlink(&ws, &sess, "/b.bin").unwrap();
    assert_eq!(core.fs().stat(&ws, &sess, "/a.bin").unwrap().nlink, 2);
    assert_eq!(core.quota().usage(ws.id), usage_after_patch);

    // Open /a.bin, unlink both remaining links (INV-008): quota retained until last handle closes
    let h_open = core
        .fs()
        .open(&ws, &sess, "/a.bin", OpenFlags::read_only(), 0o644, 6)
        .unwrap();
    core.fs().unlink(&ws, &sess, "/victim2.txt").unwrap();
    assert_eq!(core.fs().stat(&ws, &sess, "/a.bin").unwrap().nlink, 1);
    assert_eq!(core.quota().usage(ws.id), usage_after_patch);

    core.fs().unlink(&ws, &sess, "/a.bin").unwrap();
    assert_eq!(
        core.fs().stat(&ws, &sess, "/a.bin").unwrap_err(),
        FsError::NotFound
    );
    assert_eq!(core.quota().usage(ws.id), usage_after_patch);
    assert_eq!(
        &core
            .fast_path()
            .read_at_scoped(ws.id, sess.id, h_open.id, 10, 7)
            .unwrap()[..],
        b"PATCHED"
    );
    assert!(core.meta().verify_integrity().unwrap().is_empty());

    // Closing last open-unlinked handle deletes inode and releases logical quota
    core.fs().close_scoped(&ws, &sess, h_open.id, 7).unwrap();
    assert!(core.meta().get_inode(br, st_a.id).unwrap().is_none());
    let usage_after_close = core.quota().usage(ws.id);
    assert_eq!(usage_after_close.logical_bytes, usage_before_file.logical_bytes);
    assert_eq!(usage_after_close.logical_inodes, usage_before_file.logical_inodes);

    // Directory hardlink rejected (PermissionDenied -> EPERM)
    let dir_ino = core.fs().lookup(&ws, &sess, "/dir").unwrap();
    assert!(matches!(
        core.fs().link(&ws, &sess, "/dir", "/dir_hard"),
        Err(FsError::PermissionDenied(_))
    ));
    assert!(matches!(
        core.fs()
            .link_in_dir(&ws, &sess, dir_ino, ROOT_INODE_ID, "dir_hard"),
        Err(FsError::PermissionDenied(_))
    ));

    // MAX_NLINK boundary enforcement
    core.fs()
        .write_file(&ws, &sess, "/max_links.txt", b"x", 8)
        .unwrap();
    let max_ino = core.fs().lookup(&ws, &sess, "/max_links.txt").unwrap();
    let mut max_meta = core.meta().get_inode(br, max_ino).unwrap().unwrap();
    max_meta.nlink = MAX_NLINK;
    let epoch = core.meta().get_branch(br).unwrap().unwrap().epoch;
    let checks = vec![
        ReadCheck::BranchEpochMatches(br, epoch),
        ReadCheck::InodeExists(max_ino, Some(max_meta.gen)),
    ];
    let ops = vec![MetaOp::PutInode(max_meta)];
    let digest = MutationPlan::compute_digest(br, epoch, &checks, &ops);
    core.meta()
        .apply_plan(MutationPlan {
            op_id: core.txg().next_op_id(),
            payload_digest: digest,
            branch_id: br,
            expected_epoch: epoch,
            durability: DurabilityMode::Durable,
            checks,
            ops,
        })
        .unwrap();
    assert_eq!(
        core.fs()
            .link(&ws, &sess, "/max_links.txt", "/overflow.txt")
            .unwrap_err(),
        FsError::TooManyLinks
    );
}

#[test]
fn overlay_lower_hardlink_copy_up_whiteout_and_quota() {
    let dir = tempdir().unwrap();
    let core = make_route_d_core(dir.path());

    // Seed FrozenLower snapshot
    let (base_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let seed_ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        base_br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let seed_sess = core.new_session(SessionId(1), seed_ws.id, "seed");
    core.fs().mkdir(&seed_ws, &seed_sess, "/sub", 0o755, 1).unwrap();
    core.fs()
        .write_file(&seed_ws, &seed_sess, "/sub/lower.txt", b"lower-bytes", 2)
        .unwrap();
    let snap = core
        .ver()
        .create_snapshot(VolumeId(1), base_br, "snap".into(), true, 3)
        .unwrap();
    let lower = Arc::new(
        SnapshotLower::new(
            core.meta().clone(),
            core.layout().clone(),
            VolumeId(1),
            snap.commit_id,
        )
        .unwrap(),
    );

    // Mount Overlay workspace over SnapshotLower
    let (upper_br, _) = core.init_volume(VolumeId(2), 0o755).unwrap();
    let overlay = core.open_overlay_provider(upper_br, lower, OverlayCopyUpMode::ExtentCopyUp);
    let ws = core.open_workspace(
        WorkspaceId(2),
        VolumeId(2),
        upper_br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(2), ws.id, "overlay-hardlink");

    let lower_ov_ino = overlay.lookup(&ws, &sess, "/sub/lower.txt").unwrap();
    assert_ne!(lower_ov_ino.0 & OVERLAY_LOWER_INO_BASE, 0);
    let usage_before = core.quota().usage(ws.id);

    // Hardlinking a lower-only file performs Metadata Copy-up preserving Stable Overlay Inode
    overlay
        .link(&ws, &sess, "/sub/lower.txt", "/hard_lower.txt")
        .unwrap();
    let st_orig = overlay.stat(&ws, &sess, "/sub/lower.txt").unwrap();
    let st_hard = overlay.stat(&ws, &sess, "/hard_lower.txt").unwrap();
    assert_eq!(st_orig.id, lower_ov_ino);
    assert_eq!(st_hard.id, lower_ov_ino);
    assert_eq!(st_orig.nlink, 2);
    assert_eq!(st_hard.nlink, 2);
    assert_eq!(core.quota().usage(ws.id), usage_before);
    assert!(core.meta().verify_integrity().unwrap().is_empty());

    // Unlinking the lower path inserts a whiteout at /sub/lower.txt while /hard_lower.txt stays intact
    overlay.unlink(&ws, &sess, "/sub/lower.txt").unwrap();
    assert_eq!(
        overlay.stat(&ws, &sess, "/sub/lower.txt").unwrap_err(),
        FsError::NotFound
    );
    let st_remaining = overlay.stat(&ws, &sess, "/hard_lower.txt").unwrap();
    assert_eq!(st_remaining.id, lower_ov_ino);
    assert_eq!(st_remaining.nlink, 1);
    assert_eq!(
        overlay.read_file(&ws, &sess, "/hard_lower.txt").unwrap().as_ref(),
        b"lower-bytes"
    );
    assert!(core.meta().verify_integrity().unwrap().is_empty());

    // Re-linking over a previously whited-out lower path replaces the whiteout cleanly
    overlay
        .link(&ws, &sess, "/hard_lower.txt", "/sub/lower.txt")
        .unwrap();
    assert_eq!(overlay.stat(&ws, &sess, "/hard_lower.txt").unwrap().nlink, 2);
    assert_eq!(overlay.stat(&ws, &sess, "/sub/lower.txt").unwrap().nlink, 2);
    assert!(core.meta().verify_integrity().unwrap().is_empty());

    // Directory hardlink rejected on Overlay too
    assert!(matches!(
        overlay.link(&ws, &sess, "/sub", "/sub_hard"),
        Err(FsError::PermissionDenied(_))
    ));
}

fn verify_inv007_on_store(meta: SharedMetadataStore, blob: SharedBlobStore) {
    let core = HoopaCore::new(
        meta.clone(),
        blob,
        CoreConfig {
            profile: if meta.capabilities().durable_persistence {
                FilesystemProfile::DurableStorage
            } else {
                FilesystemProfile::EphemeralAgent
            },
            durability: if meta.capabilities().durable_persistence {
                DurabilityMode::Durable
            } else {
                DurabilityMode::Volatile
            },
            ..Default::default()
        },
    )
    .unwrap();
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
    let sess = core.new_session(SessionId(1), ws.id, "inv007");

    core.fs().mkdir(&ws, &sess, "/dir", 0o755, 1).unwrap();
    core.fs()
        .write_file(&ws, &sess, "/dir/f1.txt", b"shared-payload", 2)
        .unwrap();
    core.fs().link(&ws, &sess, "/dir/f1.txt", "/f2.txt").unwrap();
    core.fs().link(&ws, &sess, "/dir/f1.txt", "/f3.txt").unwrap();

    assert!(meta.verify_integrity().unwrap().is_empty());
    assert!(core.scrub().run_scrub(None).unwrap().is_clean());

    core.fs().unlink(&ws, &sess, "/f3.txt").unwrap();
    assert_eq!(core.fs().stat(&ws, &sess, "/f2.txt").unwrap().nlink, 2);
    assert!(meta.verify_integrity().unwrap().is_empty());
    assert!(core.scrub().run_scrub(None).unwrap().is_clean());

    // Inject artificial nlink drift (nlink = 5 while dentry_count = 2)
    let ino = core.fs().lookup(&ws, &sess, "/f2.txt").unwrap();
    let orig_meta = meta.get_inode(br, ino).unwrap().unwrap();
    let mut drifted = orig_meta.clone();
    drifted.nlink = 5;
    let epoch = meta.get_branch(br).unwrap().unwrap().epoch;
    let checks = vec![
        ReadCheck::BranchEpochMatches(br, epoch),
        ReadCheck::InodeExists(ino, Some(drifted.gen)),
    ];
    let ops = vec![MetaOp::PutInode(drifted)];
    let digest = MutationPlan::compute_digest(br, epoch, &checks, &ops);
    meta.apply_plan(MutationPlan {
        op_id: core.txg().next_op_id(),
        payload_digest: digest,
        branch_id: br,
        expected_epoch: epoch,
        durability: DurabilityMode::Durable,
        checks,
        ops,
    })
    .unwrap();

    let issues = meta.verify_integrity().unwrap();
    assert!(!issues.is_empty());
    assert!(issues.iter().any(|i| i.contains("INV-007")));
    assert!(!core.scrub().run_scrub(None).unwrap().is_clean());

    // Restore nlink = 2 and inject an unreferenced orphan inode (dentry_count = 0, nlink = 1)
    let orphan_id = InodeId(meta.allocate_ids(1).unwrap());
    let orphan = InodeMeta::new_file(orphan_id, Generation(1), 0o644, 10);
    let checks_fix = vec![
        ReadCheck::BranchEpochMatches(br, epoch),
        ReadCheck::InodeExists(ino, Some(orig_meta.gen)),
    ];
    let ops_fix = vec![MetaOp::PutInode(orig_meta), MetaOp::PutInode(orphan)];
    let digest_fix = MutationPlan::compute_digest(br, epoch, &checks_fix, &ops_fix);
    meta.apply_plan(MutationPlan {
        op_id: core.txg().next_op_id(),
        payload_digest: digest_fix,
        branch_id: br,
        expected_epoch: epoch,
        durability: DurabilityMode::Durable,
        checks: checks_fix,
        ops: ops_fix,
    })
    .unwrap();

    let orphan_issues = meta.verify_integrity().unwrap();
    assert!(!orphan_issues.is_empty());
    assert!(orphan_issues.iter().any(|i| i.contains("INV-007")));
}

#[test]
fn inv007_integrity_and_scrub_across_all_five_stores() {
    // 1. MemoryMetadataStore
    verify_inv007_on_store(
        Arc::new(MemoryMetadataStore::new(PoolId(1))),
        Arc::new(MemoryBlobStore::new(PoolReservesConfig::default())),
    );

    // 2. RouteDMetadataStore
    let d_dir = tempdir().unwrap();
    verify_inv007_on_store(
        Arc::new(
            RouteDMetadataStore::open_dir(
                &d_dir.path().join("meta"),
                PoolId(2),
                DurabilityMode::Durable,
                100,
            )
            .unwrap(),
        ),
        Arc::new(
            PackSegmentStore::open_dir(
                &d_dir.path().join("pack"),
                PackConfig {
                    durability: DurabilityMode::Durable,
                    reserves: PoolReservesConfig::default(),
                    ..Default::default()
                },
            )
            .unwrap(),
        ),
    );

    // 3. RouteCMetadataStore
    let c_dir = tempdir().unwrap();
    verify_inv007_on_store(
        Arc::new(
            RouteCMetadataStore::open_dir(
                &c_dir.path().join("meta"),
                PoolId(3),
                DurabilityMode::Durable,
                Some(8),
            )
            .unwrap(),
        ),
        Arc::new(
            PackSegmentStore::open_dir(
                &c_dir.path().join("pack"),
                PackConfig {
                    durability: DurabilityMode::Durable,
                    reserves: PoolReservesConfig::default(),
                    ..Default::default()
                },
            )
            .unwrap(),
        ),
    );

    // 4. DualRegionContainer
    let dual_dir = tempdir().unwrap();
    let dual = Arc::new(
        DualRegionContainer::open_file(
            &dual_dir.path().join("dual.img"),
            PoolId(4),
            DurabilityMode::Durable,
            PoolReservesConfig::default(),
        )
        .unwrap(),
    );
    verify_inv007_on_store(dual.clone(), dual);

    // 5. RedbSingleFileStore
    let redb_dir = tempdir().unwrap();
    let redb = Arc::new(
        RedbSingleFileStore::open_file(
            &redb_dir.path().join("redb.img"),
            PoolId(5),
            None,
            DurabilityMode::Durable,
            PoolReservesConfig::default(),
        )
        .unwrap(),
    );
    verify_inv007_on_store(redb.clone(), redb);
}
