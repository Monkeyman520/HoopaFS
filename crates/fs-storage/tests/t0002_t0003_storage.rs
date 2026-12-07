use fs_core::{
    BlobStore, CommitOutcome, CURRENT_FORMAT_VERSION, DurabilityDevice, DurabilityMode,
    FormatHeader, FsError, Generation, INLINE_THRESHOLD_MAX, InodeId, InodeMeta, MAGIC_PACK,
    MAGIC_WAL, MetaOp, MetadataStore, MutationPlan, OperationId, PACK_SEGMENT_SIZE_MIN,
    PoolId, PoolReservesConfig, ROOT_INODE_ID, ReadCheck, ReaddirCookie, ReserveClass, VolumeId,
};
use fs_storage::{
    DualRegionContainer, FaultInjectingDevice, FaultProfile, LocalDirBlobStore, MemoryBlobStore,
    MemoryMetadataStore, PackConfig, PackSegmentStore, RedbSingleFileStore, RouteCMetadataStore,
    RouteDMetadataStore,
};
use std::sync::Arc;
use tempfile::tempdir;

fn run_metadata_conformance(store: &dyn MetadataStore) {
    let vol = VolumeId(1);
    let (main_br, init_commit) = store.init_volume(vol, 0o755, 100).unwrap();
    let bmeta = store.get_branch(main_br).unwrap().unwrap();
    assert_eq!(bmeta.head_commit, init_commit);

    let f_id = InodeId(store.allocate_ids(1).unwrap());
    let mut f_meta = InodeMeta::new_file(f_id, Generation(1), 0o644, 101);
    f_meta.inline_data = Some(b"hello".to_vec());
    f_meta.size = 5;

    let checks = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, "a.txt".into())];
    let ops = vec![
        MetaOp::PutInode(f_meta.clone()),
        MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: "a.txt".into(),
            target: f_id,
        },
    ];
    let digest = MutationPlan::compute_digest(main_br, bmeta.epoch, &checks, &ops);
    let op_id = OperationId(10);
    let out = store
        .apply_plan(MutationPlan {
            op_id,
            payload_digest: digest,
            branch_id: main_br,
            expected_epoch: bmeta.epoch,
            durability: DurabilityMode::Durable,
            checks: checks.clone(),
            ops: ops.clone(),
        })
        .unwrap();
    assert!(matches!(out, CommitOutcome::Committed { .. }));
    assert_eq!(
        store.lookup_operation(op_id, digest).unwrap(),
        Some(out.clone())
    );
    assert!(matches!(
        store.lookup_operation(op_id, [0xffu8; 32]).unwrap_err(),
        FsError::OperationDigestMismatch(_)
    ));

    // Readdir pagination
    let page = store.readdir(main_br, ROOT_INODE_ID, None, 10).unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].name, "a.txt");
    let page2 = store
        .readdir(main_br, ROOT_INODE_ID, Some(&ReaddirCookie("a.txt".into())), 10)
        .unwrap();
    assert!(page2.entries.is_empty());

    // Snapshot & branch isolation
    let snap = store
        .create_snapshot(vol, main_br, "s1".into(), true, 102)
        .unwrap();
    let child = store
        .create_branch(vol, "child".into(), snap.commit_id, 103)
        .unwrap();
    assert_eq!(
        store
            .lookup_dentry(child.id, ROOT_INODE_ID, "a.txt")
            .unwrap(),
        Some(f_id)
    );

    // Ephemeral view capture + restore
    let view = store.capture_active_view(child.id).unwrap();
    let f2 = InodeId(store.allocate_ids(1).unwrap());
    let f2_meta = InodeMeta::new_file(f2, Generation(1), 0o644, 104);
    let ops2 = vec![
        MetaOp::PutInode(f2_meta),
        MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: "temp.txt".into(),
            target: f2,
        },
    ];
    let d2 = MutationPlan::compute_digest(child.id, child.epoch, &[], &ops2);
    store
        .apply_plan(MutationPlan {
            op_id: OperationId(11),
            payload_digest: d2,
            branch_id: child.id,
            expected_epoch: child.epoch,
            durability: DurabilityMode::Writeback,
            checks: vec![],
            ops: ops2,
        })
        .unwrap();
    assert_eq!(
        store
            .lookup_dentry(child.id, ROOT_INODE_ID, "temp.txt")
            .unwrap(),
        Some(f2)
    );
    store.restore_active_view(child.id, view).unwrap();
    assert_eq!(
        store
            .lookup_dentry(child.id, ROOT_INODE_ID, "temp.txt")
            .unwrap(),
        None
    );

    // Rollback increments epoch
    let rb = store.rollback_branch(main_br, init_commit, 105).unwrap();
    assert_eq!(rb.epoch.0, 2);
    assert_eq!(
        store
            .lookup_dentry(main_br, ROOT_INODE_ID, "a.txt")
            .unwrap(),
        None
    );
    // Snapshot retains a.txt
    assert_eq!(
        store
            .lookup_dentry_at_commit(snap.commit_id, ROOT_INODE_ID, "a.txt")
            .unwrap(),
        Some(f_id)
    );
}

#[test]
fn metadata_stores_memory_routed_and_routec_conform() {
    let mem = MemoryMetadataStore::new(PoolId(1));
    assert!(!mem.capabilities().durable_persistence);
    run_metadata_conformance(&mem);

    let dir_d = tempdir().unwrap();
    let rd = RouteDMetadataStore::open_dir(dir_d.path(), PoolId(2), DurabilityMode::Durable, 2)
        .unwrap();
    assert!(rd.capabilities().durable_persistence);
    run_metadata_conformance(&rd);
    assert!(rd.memory_stats().inode_count >= 1);
    drop(rd);
    // Reopen Route D from checkpoint + WAL
    let rd2 = RouteDMetadataStore::open_dir(dir_d.path(), PoolId(2), DurabilityMode::Durable, 2)
        .unwrap();
    assert!(!rd2.list_snapshots(VolumeId(1)).unwrap().is_empty());

    let dir_c = tempdir().unwrap();
    let rc =
        RouteCMetadataStore::open_dir(dir_c.path(), PoolId(3), DurabilityMode::Durable, Some(3))
            .unwrap();
    run_metadata_conformance(&rc);
    // Verify bounded chain flattening on Route C (> max_chain_depth 3)
    let branches = rc.list_branches(VolumeId(1)).unwrap();
    let child_id = branches.iter().find(|b| b.name == "child").unwrap().id;
    let mut base = branches.iter().find(|b| b.name == "child").unwrap().head_commit;
    let mut saw_flattened = false;
    for i in 0..5 {
        let b = rc
            .create_branch(VolumeId(1), format!("chain_{i}"), base, 200 + i)
            .unwrap();
        let snap = rc
            .create_snapshot(VolumeId(1), b.id, format!("cs_{i}"), true, 210 + i)
            .unwrap();
        if rc.commit_chain_depth(snap.commit_id).unwrap() == 0 {
            saw_flattened = true;
        }
        base = snap.commit_id;
    }
    assert!(saw_flattened, "Route C must flatten snapshot chains within max_chain_depth");
    let _ = child_id;
    drop(rc);
    let rc2 =
        RouteCMetadataStore::open_dir(dir_c.path(), PoolId(3), DurabilityMode::Durable, Some(3))
            .unwrap();
    assert!(rc2.list_snapshots(VolumeId(1)).unwrap().len() >= 5);
}

#[test]
fn route_d_tolerates_torn_wal_tail_and_rejects_unknown_incompat() {
    let dev = Arc::new(FaultInjectingDevice::new(FaultProfile::default()));
    let rd = RouteDMetadataStore::open_with_device(
        PoolId(7),
        dev.clone(),
        DurabilityMode::Durable,
        100,
    )
    .unwrap();
    let (br, _) = rd.init_volume(VolumeId(1), 0o755, 1).unwrap();
    let ino = InodeId(rd.allocate_ids(1).unwrap());
    let f = InodeMeta::new_file(ino, Generation(1), 0o644, 2);
    let ops = vec![
        MetaOp::PutInode(f),
        MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: "durable.txt".into(),
            target: ino,
        },
    ];
    let digest = MutationPlan::compute_digest(br, fs_core::BranchEpoch(1), &[], &ops);
    rd.apply_plan(MutationPlan {
        op_id: OperationId(1),
        payload_digest: digest,
        branch_id: br,
        expected_epoch: fs_core::BranchEpoch(1),
        durability: DurabilityMode::Durable,
        checks: vec![],
        ops,
    })
    .unwrap();
    drop(rd);

    // Append truncated trailing garbage to WAL (simulating torn write)
    dev.append(1, &[0x10, 0x00, 0x00, 0x00, 0xaa, 0xbb], ReserveClass::MetadataReserve)
        .unwrap();
    dev.sync_data(1).unwrap();

    let rd2 = RouteDMetadataStore::open_with_device(
        PoolId(7),
        dev.clone(),
        DurabilityMode::Durable,
        100,
    )
    .unwrap();
    assert_eq!(
        rd2.lookup_dentry(br, ROOT_INODE_ID, "durable.txt").unwrap(),
        Some(ino)
    );
    drop(rd2);

    // Stamp unknown incompat_features in WAL header -> must reject with IncompatibleFormat
    let bad_hdr = FormatHeader::new(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0, 1 << 5, 0).encode();
    dev.write_at(1, 0, &bad_hdr, ReserveClass::MetadataReserve)
        .unwrap();
    dev.sync_data(1).unwrap();
    let err = RouteDMetadataStore::open_with_device(PoolId(7), dev, DurabilityMode::Durable, 100)
        .err()
        .unwrap();
    assert!(matches!(err, FsError::IncompatibleFormat(_)));
}

fn run_blob_conformance(store: &dyn BlobStore) {
    let id1 = store.allocate_blob_id();
    let payload = b"0123456789abcdef_pack_range_read_test";
    let loc = store
        .write_blob(id1, payload, ReserveClass::UserWrite)
        .unwrap();
    store.sync_staged().unwrap();
    assert_eq!(store.read_blob(&loc).unwrap().as_ref(), payload);
    assert_eq!(store.read_blob_range(&loc, 10, 6).unwrap().as_ref(), b"abcdef");
    store.verify_blob(&loc).unwrap();
}

#[test]
fn blob_backends_and_live_images_conform_and_enforce_caps() {
    let reserves = PoolReservesConfig::default();

    let mem = MemoryBlobStore::new(reserves);
    run_blob_conformance(&mem);

    let pack_dir = tempdir().unwrap();
    let pack = PackSegmentStore::open_dir(
        pack_dir.path(),
        PackConfig {
            segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
            durability: DurabilityMode::Durable,
            reserves,
        },
    )
    .unwrap();
    run_blob_conformance(&pack);
    assert_eq!(pack.list_segments().unwrap().len(), 1);
    drop(pack);
    // Inject unknown incompat flag into Pack header -> rejected
    let seg_path = pack_dir.path().join("seg_000001.pack");
    let mut seg_bytes = std::fs::read(&seg_path).unwrap();
    let bad = FormatHeader::new(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0, 1 << 9, 0).encode();
    seg_bytes[..40].copy_from_slice(&bad);
    std::fs::write(&seg_path, seg_bytes).unwrap();
    assert!(matches!(
        PackSegmentStore::open_dir(
            pack_dir.path(),
            PackConfig {
                segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
                durability: DurabilityMode::Durable,
                reserves,
            }
        )
        .err()
        .unwrap(),
        FsError::IncompatibleFormat(_)
    ));

    let ldir = tempdir().unwrap();
    let local_dir =
        LocalDirBlobStore::open_dir(ldir.path(), DurabilityMode::Durable, reserves).unwrap();
    run_blob_conformance(&local_dir);

    let dual_dir = tempdir().unwrap();
    let dual_path = dual_dir.path().join("work.img");
    let dual = DualRegionContainer::open_file(
        &dual_path,
        PoolId(10),
        DurabilityMode::Durable,
        reserves,
    )
    .unwrap();
    run_metadata_conformance(&dual);
    run_blob_conformance(&dual);
    drop(dual);
    let dual_reopen = DualRegionContainer::open_file(
        &dual_path,
        PoolId(10),
        DurabilityMode::Durable,
        reserves,
    )
    .unwrap();
    assert!(!dual_reopen.list_snapshots(VolumeId(1)).unwrap().is_empty());

    let redb_dir = tempdir().unwrap();
    let redb_path = redb_dir.path().join("work_redb.img");
    // > 16 KiB inline threshold MUST be rejected (ADR-0009)
    let err = RedbSingleFileStore::open_file(
        &redb_path,
        PoolId(11),
        Some(INLINE_THRESHOLD_MAX + 1),
        DurabilityMode::Durable,
        reserves,
    )
    .err()
    .unwrap();
    assert!(matches!(err, FsError::InvalidArgument(_)));

    let rsf = RedbSingleFileStore::open_file(
        &redb_path,
        PoolId(11),
        None,
        DurabilityMode::Durable,
        reserves,
    )
    .unwrap();
    assert_eq!(rsf.inline_threshold(), 1024);
    assert!(MetadataStore::capabilities(&rsf).shared_transaction_domain);
    assert!(BlobStore::capabilities(&rsf).shared_transaction_domain);
    run_metadata_conformance(&rsf);
    run_blob_conformance(&rsf);
    drop(rsf);
    let rsf_reopen = RedbSingleFileStore::open_file(
        &redb_path,
        PoolId(11),
        None,
        DurabilityMode::Durable,
        reserves,
    )
    .unwrap();
    assert!(!rsf_reopen.list_snapshots(VolumeId(1)).unwrap().is_empty());
}
