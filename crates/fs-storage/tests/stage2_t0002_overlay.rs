use fs_core::{
    BatchOp, CapabilitySet, CoreConfig, DurabilityMode, FilesystemProfile, FilesystemProvider,
    FsError, HoopaCore, OpenFlags, OverlayCopyUpMode, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SetAttr, SnapshotLower, VolumeId,
};
use fs_storage::{
    HostDirFrozenLower, PackConfig, PackSegmentStore, RouteDMetadataStore,
};
use std::sync::Arc;
use tempfile::tempdir;

fn make_core(dir: &std::path::Path) -> HoopaCore {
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

fn exercise_overlay(
    core: &HoopaCore,
    lower: Arc<dyn fs_core::FrozenLower>,
    copy_up_mode: OverlayCopyUpMode,
    ws_id: u64,
    vol_id: u64,
    expected_blobs_after_4k_overwrite: usize,
) {
    let (upper_br, base_commit) = core.init_volume(VolumeId(vol_id), 0o755).unwrap();
    let overlay = core.open_overlay_provider(upper_br, lower, copy_up_mode);
    let ws = core.open_workspace(
        fs_core::WorkspaceId(ws_id),
        VolumeId(vol_id),
        upper_br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(fs_core::SessionId(ws_id * 10), ws.id, "overlay-test");

    // 1. Read-only lower inspection & stable inode before copy-up
    let big_ino_before = overlay.lookup(&ws, &sess, "/big.bin").unwrap();
    let initial_bytes = overlay.read_file(&ws, &sess, "/sub/hello.txt").unwrap();
    assert_eq!(initial_bytes.as_ref(), b"lower-hello");

    // 2. Metadata Copy-up (chmod): zero new data blobs staged, stable inode preserved
    let blobs_before_meta = core.meta().list_objects().unwrap().len();
    let st_meta = overlay
        .set_attr(
            &ws,
            &sess,
            "/sub/hello.txt",
            SetAttr {
                mode: Some(0o600),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    assert_eq!(st_meta.mode, 0o600);
    assert_eq!(core.meta().list_objects().unwrap().len(), blobs_before_meta);
    assert_eq!(
        overlay.read_file(&ws, &sess, "/sub/hello.txt").unwrap().as_ref(),
        b"lower-hello"
    );

    // 3. Whiteout & Opaque Directory
    overlay.unlink(&ws, &sess, "/sub/remove_me.txt").unwrap();
    assert_eq!(
        overlay.stat(&ws, &sess, "/sub/remove_me.txt").unwrap_err(),
        FsError::NotFound
    );
    // Delete whole lower directory and recreate as Opaque Directory: old lower children must not reappear
    overlay.unlink(&ws, &sess, "/old_dir/inner.txt").unwrap();
    overlay.rmdir(&ws, &sess, "/old_dir").unwrap();
    assert_eq!(
        overlay.stat(&ws, &sess, "/old_dir").unwrap_err(),
        FsError::NotFound
    );
    overlay.mkdir(&ws, &sess, "/old_dir", 0o755, 11).unwrap();
    let dir_entries = overlay.readdir(&ws, &sess, "/old_dir", None, 100).unwrap();
    assert!(dir_entries.entries.is_empty());

    // 4. Extent Copy-up vs Full Copy-up on a 2 MiB lower file
    let objects_before_write = core.meta().list_objects().unwrap().len();
    let h = overlay
        .open(&ws, &sess, "/big.bin", OpenFlags::read_write(), 0o644, 12)
        .unwrap();
    assert_eq!(h.inode_id, big_ino_before);

    let patch = vec![0xABu8; 4096];
    overlay
        .fast_path()
        .write_at_scoped(ws.id, sess.id, h.id, 4096, &patch)
        .unwrap();
    overlay
        .fast_path()
        .flush_scoped(ws.id, sess.id, h.id, 13)
        .unwrap();

    // Verify stable overlay inode identity after copy-up
    let big_ino_after = overlay.lookup(&ws, &sess, "/big.bin").unwrap();
    assert_eq!(big_ino_after, big_ino_before);

    let objects_after_write = core.meta().list_objects().unwrap().len();
    assert_eq!(
        objects_after_write - objects_before_write,
        expected_blobs_after_4k_overwrite
    );

    // Verify merged reads across untouched lower prefix, modified extent, and untouched lower suffix
    let head = overlay
        .fast_path()
        .read_at_scoped(ws.id, sess.id, h.id, 0, 8192)
        .unwrap();
    assert_eq!(&head[..4096], &vec![0x11u8; 4096][..]);
    assert_eq!(&head[4096..8192], &patch[..]);
    let tail = overlay
        .fast_path()
        .read_at_scoped(ws.id, sess.id, h.id, 2 * 1024 * 1024 - 64, 64)
        .unwrap();
    assert_eq!(tail.as_ref(), &vec![0x11u8; 64][..]);

    if copy_up_mode == OverlayCopyUpMode::ExtentCopyUp {
        // Exclusive Write Budget must charge only ~4 KiB, NOT 2 MiB
        let usage = core.quota().usage(ws.id);
        assert!(
            usage.exclusive_write_bytes <= 8192,
            "Extent Copy-up charged too much: {}",
            usage.exclusive_write_bytes
        );
    }

    // 5. Atomic apply_batch (INV-030): failed batch leaves overlay unchanged
    let err = overlay
        .apply_batch(
            &ws,
            &sess,
            vec![
                BatchOp::CreateDir {
                    path: "/batch_dir".into(),
                    mode: 0o755,
                },
                BatchOp::WriteFile {
                    path: "/batch_dir/ok.txt".into(),
                    data: b"atomic".to_vec(),
                },
                BatchOp::Unlink {
                    path: "/does_not_exist.txt".into(),
                },
            ],
            14,
        )
        .unwrap_err();
    assert_eq!(err, FsError::NotFound);
    assert_eq!(
        overlay.stat(&ws, &sess, "/batch_dir").unwrap_err(),
        FsError::NotFound
    );

    // Successful batch works over newly created dir and lower file
    overlay
        .apply_batch(
            &ws,
            &sess,
            vec![
                BatchOp::CreateDir {
                    path: "/batch_dir".into(),
                    mode: 0o755,
                },
                BatchOp::WriteFile {
                    path: "/batch_dir/ok.txt".into(),
                    data: b"atomic".to_vec(),
                },
            ],
            15,
        )
        .unwrap();
    assert_eq!(
        overlay.read_file(&ws, &sess, "/batch_dir/ok.txt").unwrap().as_ref(),
        b"atomic"
    );

    // 6. Rollback bumps BranchEpoch and invalidates open overlay handle with ESTALE (INV-029)
    core.ver().rollback(upper_br, base_commit, 16).unwrap();
    assert_eq!(
        overlay
            .fast_path()
            .read_at_scoped(ws.id, sess.id, h.id, 0, 16)
            .unwrap_err(),
        FsError::StaleEpoch
    );
    overlay.close_scoped(&ws, &sess, h.id, 17).unwrap();

    // Fresh open after rollback sees original lower state again
    assert_eq!(
        overlay.read_file(&ws, &sess, "/sub/remove_me.txt").unwrap().as_ref(),
        b"gone"
    );
}

#[test]
fn frozen_lower_overlay_snapshot_and_host_dir_extent_copy_up() {
    let dir = tempdir().unwrap();
    let core = make_core(&dir.path().join("core"));

    // Seed SnapshotLower (Volume 1)
    let (base_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let seed_ws = core.open_workspace(
        fs_core::WorkspaceId(1),
        VolumeId(1),
        base_br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let seed_sess = core.new_session(fs_core::SessionId(1), seed_ws.id, "seed");
    core.fs().mkdir(&seed_ws, &seed_sess, "/sub", 0o755, 1).unwrap();
    core.fs()
        .write_file(&seed_ws, &seed_sess, "/sub/hello.txt", b"lower-hello", 2)
        .unwrap();
    core.fs()
        .write_file(&seed_ws, &seed_sess, "/sub/remove_me.txt", b"gone", 3)
        .unwrap();
    core.fs().mkdir(&seed_ws, &seed_sess, "/old_dir", 0o755, 4).unwrap();
    core.fs()
        .write_file(&seed_ws, &seed_sess, "/old_dir/inner.txt", b"stale", 5)
        .unwrap();
    let big_data = vec![0x11u8; 2 * 1024 * 1024];
    core.fs()
        .write_file(&seed_ws, &seed_sess, "/big.bin", &big_data, 6)
        .unwrap();
    let snap = core
        .ver()
        .create_snapshot(VolumeId(1), base_br, "base".into(), true, 7)
        .unwrap();

    let snap_lower = Arc::new(
        SnapshotLower::new(
            core.meta().clone(),
            core.layout().clone(),
            VolumeId(1),
            snap.commit_id,
        )
        .unwrap(),
    );

    // Test SnapshotLower with Extent Copy-up (1 new 4 KiB blob staged for 2 MiB file)
    exercise_overlay(
        &core,
        snap_lower.clone(),
        OverlayCopyUpMode::ExtentCopyUp,
        2,
        2,
        1,
    );

    // Test SnapshotLower with Full Copy-up fallback (2 x 1 MiB blobs staged for 2 MiB file)
    exercise_overlay(&core, snap_lower, OverlayCopyUpMode::FullCopyUp, 3, 3, 2);

    // Seed HostDirFrozenLower
    let host_dir = dir.path().join("host_lower");
    std::fs::create_dir_all(host_dir.join("sub")).unwrap();
    std::fs::create_dir_all(host_dir.join("old_dir")).unwrap();
    std::fs::write(host_dir.join("sub/hello.txt"), b"lower-hello").unwrap();
    std::fs::write(host_dir.join("sub/remove_me.txt"), b"gone").unwrap();
    std::fs::write(host_dir.join("old_dir/inner.txt"), b"stale").unwrap();
    std::fs::write(host_dir.join("big.bin"), &big_data).unwrap();

    let host_lower = Arc::new(HostDirFrozenLower::open(&host_dir).unwrap());
    exercise_overlay(
        &core,
        host_lower,
        OverlayCopyUpMode::ExtentCopyUp,
        4,
        4,
        1,
    );
}
