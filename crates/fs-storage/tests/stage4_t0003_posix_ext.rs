use fs_core::{
    AdvisoryLockKind, CapabilitySet, CoreConfig, DurabilityMode, FallocateMode, FilesystemProfile,
    FilesystemProvider, FsError, HoopaCore, OpenFlags, OverlayCopyUpMode, PoolId,
    PoolReservesConfig, PortabilityProfile, PosixLockRange, QuotaConfig, ROOT_INODE_ID, SeekWhence,
    SessionId, SnapshotLower, VolumeId, WorkspaceId, XattrSetFlags,
};
use fs_storage::{PackConfig, PackSegmentStore, RouteDMetadataStore};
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

#[test]
fn managed_sparse_hole_punch_lseek_and_exclusive_budget() {
    let dir = tempdir().unwrap();
    let core = make_core(dir.path());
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
    let sess = core.new_session(SessionId(1), ws.id, "sparse");
    let fs: &dyn FilesystemProvider = core.fs().as_ref();

    // Write 3 MiB (> default 1 MiB chunk size -> 3 distinct chunk extents/blobs)
    let mut data = vec![0xAAu8; 3 * 1024 * 1024];
    for (i, chunk) in data.chunks_mut(1024 * 1024).enumerate() {
        chunk.fill(0x10 + i as u8);
    }
    fs.write_file(&ws, &sess, "/big.bin", &data, 1).unwrap();
    let ino = fs.lookup(&ws, &sess, "/big.bin").unwrap();

    let st_before = fs.stat_inode(&ws, &sess, ino).unwrap();
    assert_eq!(st_before.size, 3 * 1024 * 1024);
    assert!(st_before.blocks > 0);
    let excl_before = core.quota().usage(ws.id).exclusive_write_bytes;
    assert_eq!(excl_before, 3 * 1024 * 1024);

    // Punch the middle 1 MiB chunk [1 MiB .. 2 MiB)
    fs.punch_hole(&ws, &sess, "/big.bin", 1024 * 1024, 1024 * 1024, 2)
        .unwrap();

    let st_after = fs.stat_inode(&ws, &sess, ino).unwrap();
    assert_eq!(st_after.size, 3 * 1024 * 1024); // size preserved
    assert!(st_after.blocks < st_before.blocks);
    let excl_after = core.quota().usage(ws.id).exclusive_write_bytes;
    assert_eq!(excl_after, 2 * 1024 * 1024);

    // Punched hole reads back as zeros while neighboring chunks remain intact
    let read_back = fs.read_file(&ws, &sess, "/big.bin").unwrap();
    assert!(read_back[..1024 * 1024].iter().all(|&b| b == 0x10));
    assert!(read_back[1024 * 1024..2 * 1024 * 1024].iter().all(|&b| b == 0));
    assert!(read_back[2 * 1024 * 1024..].iter().all(|&b| b == 0x12));

    // SEEK_DATA / SEEK_HOLE traverse data -> hole -> data -> EOF
    assert_eq!(fs.lseek_hole(&ws, &sess, ino, 0, SeekWhence::Data).unwrap(), 0);
    assert_eq!(
        fs.lseek_hole(&ws, &sess, ino, 0, SeekWhence::Hole).unwrap(),
        1024 * 1024
    );
    assert_eq!(
        fs.lseek_hole(&ws, &sess, ino, 1024 * 1024, SeekWhence::Data)
            .unwrap(),
        2 * 1024 * 1024
    );
    assert_eq!(
        fs.lseek_hole(&ws, &sess, ino, 2 * 1024 * 1024, SeekWhence::Hole)
            .unwrap(),
        3 * 1024 * 1024
    );
    assert!(fs
        .lseek_hole(&ws, &sess, ino, 3 * 1024 * 1024, SeekWhence::Data)
        .is_err());

    // Allocate extends size sparsely
    fs.fallocate_inode(
        &ws,
        &sess,
        ino,
        FallocateMode::Allocate,
        3 * 1024 * 1024,
        4096,
        3,
    )
    .unwrap();
    assert_eq!(
        fs.stat_inode(&ws, &sess, ino).unwrap().size,
        3 * 1024 * 1024 + 4096
    );
}

#[test]
fn managed_and_overlay_xattr_and_advisory_locks_with_epoch_release() {
    let dir = tempdir().unwrap();
    let core = make_core(dir.path());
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
    let s1 = core.new_session(SessionId(1), ws.id, "s1");
    let s2 = core.new_session(SessionId(2), ws.id, "s2");
    let fs: &dyn FilesystemProvider = core.fs().as_ref();

    fs.write_file(&ws, &s1, "/doc.txt", b"hello sparse world", 1)
        .unwrap();

    // Xattr CRUD + Create/Replace + user.* & system.posix_acl_* + bounds
    fs.setxattr(
        &ws,
        &s1,
        "/doc.txt",
        "user.tag",
        b"v1",
        XattrSetFlags::Create,
        2,
    )
    .unwrap();
    assert!(matches!(
        fs.setxattr(
            &ws,
            &s1,
            "/doc.txt",
            "user.tag",
            b"v2",
            XattrSetFlags::Create,
            3,
        )
        .unwrap_err(),
        FsError::AlreadyExists
    ));
    fs.setxattr(
        &ws,
        &s1,
        "/doc.txt",
        "user.tag",
        b"v2",
        XattrSetFlags::Replace,
        4,
    )
    .unwrap();
    fs.setxattr(
        &ws,
        &s1,
        "/doc.txt",
        "system.posix_acl_access",
        b"\x02\x00\x00\x00",
        XattrSetFlags::Default,
        5,
    )
    .unwrap();
    assert_eq!(fs.getxattr(&ws, &s1, "/doc.txt", "user.tag").unwrap(), b"v2");
    let keys = fs.listxattr(&ws, &s1, "/doc.txt").unwrap();
    assert_eq!(
        keys,
        vec!["system.posix_acl_access".to_string(), "user.tag".to_string()]
    );
    // Reject oversized value (> 64 KiB) & unsupported namespace
    assert!(matches!(
        fs.setxattr(
            &ws,
            &s1,
            "/doc.txt",
            "user.big",
            &vec![1u8; 65 * 1024],
            XattrSetFlags::Default,
            6,
        )
        .unwrap_err(),
        FsError::InvalidArgument(_)
    ));
    assert!(matches!(
        fs.setxattr(
            &ws,
            &s1,
            "/doc.txt",
            "security.selinux",
            b"x",
            XattrSetFlags::Default,
            6,
        )
        .unwrap_err(),
        FsError::InvalidArgument(_)
    ));

    // Snapshot lower for Overlay tests
    let snap = core
        .ver()
        .create_snapshot(VolumeId(1), br, "snap-xattr".into(), true, 7)
        .unwrap();

    // Advisory lock conflict & automatic release on BranchEpoch rollback (INV-029)
    let h1 = fs
        .open(&ws, &s1, "/doc.txt", OpenFlags::read_write(), 0o644, 8)
        .unwrap();
    let h2 = fs
        .open(&ws, &s2, "/doc.txt", OpenFlags::read_write(), 0o644, 8)
        .unwrap();
    fs.flock(&ws, &s1, h1.id, AdvisoryLockKind::Exclusive, true)
        .unwrap();
    assert!(matches!(
        fs.flock(&ws, &s2, h2.id, AdvisoryLockKind::Shared, true)
            .unwrap_err(),
        FsError::WouldBlock(_)
    ));
    fs.setlk(
        &ws,
        &s1,
        h1.id,
        PosixLockRange {
            kind: AdvisoryLockKind::Exclusive,
            start: 0,
            len: Some(8),
            owner_id: 1,
            pid: 100,
        },
    )
    .unwrap();
    assert!(matches!(
        fs.setlk(
            &ws,
            &s2,
            h2.id,
            PosixLockRange {
                kind: AdvisoryLockKind::Exclusive,
                start: 4,
                len: Some(4),
                owner_id: 2,
                pid: 200,
            },
        )
        .unwrap_err(),
        FsError::WouldBlock(_)
    ));

    // Rollback increments BranchEpoch and releases all branch locks (INV-029)
    core.ver().rollback(br, snap.commit_id, 9).unwrap();
    let doc_ino = fs.lookup(&ws, &s1, "/doc.txt").unwrap();
    assert_eq!(core.locks().active_lock_count(br, doc_ino), 0);
    // Old handle fails with StaleEpoch on subsequent lock attempt
    assert!(matches!(
        fs.flock(&ws, &s1, h1.id, AdvisoryLockKind::Shared, true)
            .unwrap_err(),
        FsError::StaleEpoch
    ));

    // Overlay reads lower xattrs, copies up on mutation, and punches holes over lower extents
    let lower = Arc::new(
        SnapshotLower::new(core.meta().clone(), core.layout().clone(), VolumeId(1), snap.commit_id)
            .unwrap(),
    );
    let (ov_br, _) = core.init_volume(VolumeId(2), 0o755).unwrap();
    let overlay = core.open_overlay_provider(ov_br, lower, OverlayCopyUpMode::ExtentCopyUp);
    let ws_ov = core.open_workspace(
        WorkspaceId(2),
        VolumeId(2),
        ov_br,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let s_ov = core.new_session(SessionId(3), ws_ov.id, "ov");
    let ov_fs: &dyn FilesystemProvider = overlay.as_ref();

    assert_eq!(
        ov_fs.getxattr(&ws_ov, &s_ov, "/doc.txt", "user.tag").unwrap(),
        b"v2"
    );
    ov_fs
        .removexattr(&ws_ov, &s_ov, "/doc.txt", "user.tag", 10)
        .unwrap();
    assert!(ov_fs.getxattr(&ws_ov, &s_ov, "/doc.txt", "user.tag").is_err());
    // Lower snapshot remains untouched
    assert_eq!(fs.getxattr(&ws, &s1, "/doc.txt", "user.tag").unwrap(), b"v2");

    // Overlay punch_hole over lower file clears punched range while keeping unpunched bytes
    ov_fs
        .punch_hole(&ws_ov, &s_ov, "/doc.txt", 6, 7, 11)
        .unwrap();
    let ov_bytes = ov_fs.read_file(&ws_ov, &s_ov, "/doc.txt").unwrap();
    assert_eq!(&ov_bytes[..6], b"hello ");
    assert_eq!(&ov_bytes[6..13], &[0u8; 7]);
    assert_eq!(&ov_bytes[13..], b"world");
}
