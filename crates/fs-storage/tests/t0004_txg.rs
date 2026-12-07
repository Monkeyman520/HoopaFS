use fs_core::{
    BlobState, BlobStore, CommitOutcome, DurabilityMode, ExtentEntry,
    FilesystemProfile, FsError, Generation, InodeId, InodeMeta, MetaOp, MetadataStore,
    MutationPlan, PoolId, PoolReservesConfig, ROOT_INODE_ID, ReadCheck, ReserveClass, TxgConfig,
    TxgCoordinator, VolumeId,
};
use fs_storage::{
    FaultInjectingDevice, FaultProfile, MemoryBlobStore, MemoryMetadataStore, PackConfig,
    PackSegmentStore, RouteDMetadataStore,
};
use std::sync::Arc;

#[test]
fn txg_rejects_volatile_durable_and_enforces_data_first_and_idempotency() {
    let reserves = PoolReservesConfig::default();

    // INV-025: Durable profile on Memory backend must be rejected upfront
    let mem_meta = Arc::new(MemoryMetadataStore::new(PoolId(1)));
    let mem_blob = Arc::new(MemoryBlobStore::new(reserves));
    let err = TxgCoordinator::new(
        mem_meta.clone(),
        mem_blob.clone(),
        TxgConfig {
            profile: FilesystemProfile::DurableStorage,
            default_durability: DurabilityMode::Durable,
            ..Default::default()
        },
    )
    .err()
    .unwrap();
    assert!(matches!(err, FsError::CapabilityUnsupported(_)));

    // EphemeralAgent works on Memory
    let _ephem = TxgCoordinator::new(
        mem_meta,
        mem_blob,
        TxgConfig {
            profile: FilesystemProfile::EphemeralAgent,
            default_durability: DurabilityMode::Volatile,
            ..Default::default()
        },
    )
    .unwrap();

    // Route D + Pack atop FaultInjectingDevice
    let meta_dev = Arc::new(FaultInjectingDevice::new(FaultProfile::default()));
    let blob_dev = Arc::new(FaultInjectingDevice::new(FaultProfile::default()));
    let meta = Arc::new(
        RouteDMetadataStore::open_with_device(
            PoolId(2),
            meta_dev.clone(),
            DurabilityMode::Durable,
            100,
        )
        .unwrap(),
    );
    let pack = Arc::new(
        PackSegmentStore::open_with_device(
            blob_dev.clone(),
            PackConfig {
                durability: DurabilityMode::Durable,
                reserves,
                ..Default::default()
            },
            &[],
        )
        .unwrap(),
    );

    let txg = TxgCoordinator::new(meta.clone(), pack.clone(), TxgConfig::default()).unwrap();
    let (br, _) = meta.init_volume(VolumeId(1), 0o755, 1).unwrap();
    let epoch = meta.get_branch(br).unwrap().unwrap().epoch;

    // 1. Data-First commit + OperationId idempotency (INV-003, INV-024)
    let ino = InodeId(meta.allocate_ids(1).unwrap());
    let payload = b"data-first durable payload";
    let staged = txg
        .stage_blob(payload, ReserveClass::UserWrite, None, 1)
        .unwrap();
    assert_eq!(staged.state, BlobState::Staged);
    let mut fmeta = InodeMeta::new_file(ino, Generation(1), 0o644, 2);
    fmeta.size = payload.len() as u64;
    fmeta.extents.push(ExtentEntry {
        logical_offset: 0,
        blob_id: staged.blob_id,
        blob_offset: 0,
        len: payload.len() as u64,
    });
    let checks = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, "df.txt".into())];
    let ops = vec![
        MetaOp::PutInode(fmeta),
        MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: "df.txt".into(),
            target: ino,
        },
    ];
    let op_id = txg.next_op_id();
    let digest = MutationPlan::compute_digest(br, epoch, &checks, &ops);
    let plan = MutationPlan {
        op_id,
        payload_digest: digest,
        branch_id: br,
        expected_epoch: epoch,
        durability: DurabilityMode::Durable,
        checks: checks.clone(),
        ops: ops.clone(),
    };

    let out = txg.commit_txg(plan.clone(), vec![staged.clone()]).unwrap();
    assert!(matches!(out, CommitOutcome::Committed { .. }));

    // Simulate Unknown ack loss: resolving with same op_id + original digest returns cached Committed without duplicate!
    let resolved = txg.resolve_unknown(op_id, digest, Some((plan, vec![staged]))).unwrap();
    assert_eq!(resolved, out);
    // Reusing op_id with mismatched digest fails
    assert!(matches!(
        txg.resolve_unknown(op_id, [0x55u8; 32], None).unwrap_err(),
        FsError::OperationDigestMismatch(_)
    ));

    // Verify blob survived crash (Data-First synced before metadata commit)
    blob_dev.simulate_power_loss();
    meta_dev.simulate_power_loss();
    let reopened_meta = RouteDMetadataStore::open_with_device(
        PoolId(2),
        meta_dev.clone(),
        DurabilityMode::Durable,
        100,
    )
    .unwrap();
    let reopened_pack = PackSegmentStore::open_with_device(
        blob_dev.clone(),
        PackConfig {
            durability: DurabilityMode::Durable,
            reserves,
            ..Default::default()
        },
        &[1],
    )
    .unwrap();
    let got_ino = reopened_meta
        .lookup_dentry(br, ROOT_INODE_ID, "df.txt")
        .unwrap()
        .unwrap();
    let got_meta = reopened_meta.get_inode(br, got_ino).unwrap().unwrap();
    let obj = reopened_meta
        .get_object(got_meta.extents[0].blob_id)
        .unwrap()
        .unwrap();
    assert_eq!(obj.state, BlobState::Published);
    assert_eq!(reopened_pack.read_blob(&obj.location).unwrap().as_ref(), payload);

    // 2. Group Commit + fsync_barrier + fine-grained conflict (INV-004, INV-010, INV-020)
    let reopened_meta = Arc::new(reopened_meta);
    let reopened_pack = Arc::new(reopened_pack);
    let txg2 = TxgCoordinator::new(reopened_meta.clone(), reopened_pack.clone(), TxgConfig::default()).unwrap();

    let mut group = Vec::new();
    for i in 0..4u64 {
        let fid = InodeId(reopened_meta.allocate_ids(1).unwrap());
        let fm = InodeMeta::new_file(fid, Generation(1), 0o644, 10 + i);
        let c = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, format!("g_{i}.txt"))];
        let o = vec![
            MetaOp::PutInode(fm),
            MetaOp::PutDentry {
                parent: ROOT_INODE_ID,
                name: format!("g_{i}.txt"),
                target: fid,
            },
        ];
        let dig = MutationPlan::compute_digest(br, epoch, &c, &o);
        group.push((
            MutationPlan {
                op_id: txg2.next_op_id(),
                payload_digest: dig,
                branch_id: br,
                expected_epoch: epoch,
                durability: DurabilityMode::Writeback,
                checks: c,
                ops: o,
            },
            vec![],
        ));
    }
    let res = txg2.commit_group(group, false).unwrap();
    assert_eq!(res.len(), 4);
    for r in res {
        assert!(matches!(r.unwrap(), CommitOutcome::Committed { .. }));
    }
    let dur_rev = txg2.fsync_barrier(br).unwrap();
    assert!(dur_rev >= 2);

    // Conflicting duplicate create fails cleanly without partial state (INV-004)
    let dup_id = InodeId(reopened_meta.allocate_ids(1).unwrap());
    let dup_meta = InodeMeta::new_file(dup_id, Generation(1), 0o644, 50);
    let dup_c = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, "g_0.txt".into())];
    let dup_o = vec![
        MetaOp::PutInode(dup_meta),
        MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: "g_0.txt".into(),
            target: dup_id,
        },
    ];
    let dup_dig = MutationPlan::compute_digest(br, epoch, &dup_c, &dup_o);
    let conflict_err = txg2
        .commit_txg(
            MutationPlan {
                op_id: txg2.next_op_id(),
                payload_digest: dup_dig,
                branch_id: br,
                expected_epoch: epoch,
                durability: DurabilityMode::Durable,
                checks: dup_c,
                ops: dup_o,
            },
            vec![],
        )
        .unwrap_err();
    assert_eq!(conflict_err, FsError::AlreadyExists);
    assert!(reopened_meta.get_inode(br, dup_id).unwrap().is_none());
}
