use fs_core::{
    BlobState, BlobStore, CapabilityRegistry, CapabilitySet, DirtyBufferManager, DualTrackQuota,
    DurabilityMode, FileLayoutEngine, FilesystemProfile, FsError, HandleFastPath, HandleRegistry,
    HybridGc, L1ImmutableBlobCache, LayoutConfig, ManagedProvider, MetadataStore, Namespace,
    OpenFlags, PACK_SEGMENT_SIZE_MIN, PackCompactor, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, ReaderPinRegistry, ScrubEngine, Session,
    SessionId, SyncAnchor, TxgConfig, TxgCoordinator, VersionEngine, VolumeId, Workspace,
    WorkspaceId,
};
use fs_storage::{
    FaultInjectingDevice, FaultProfile, PackConfig, PackSegmentStore, RouteDMetadataStore,
};
use std::sync::Arc;

#[test]
fn maintenance_gc_compaction_reserves_and_scrub() {
    let reserves = PoolReservesConfig {
        total_capacity_bytes: 20_000,
        metadata_reserve_bytes: 4_000,
        maintenance_reserve_bytes: 6_000,
        emergency_reserve_bytes: 2_000,
    };
    // User limit = 20_000 - 12_000 = 8_000 bytes
    let meta_dev = Arc::new(FaultInjectingDevice::new(FaultProfile::default()));
    let blob_dev = Arc::new(FaultInjectingDevice::new(FaultProfile {
        reserves: Some(reserves),
        ..Default::default()
    }));

    let meta = Arc::new(
        RouteDMetadataStore::open_with_device(
            PoolId(1),
            meta_dev,
            DurabilityMode::Durable,
            100,
        )
        .unwrap(),
    );
    let pack = Arc::new(
        PackSegmentStore::open_with_device(
            blob_dev.clone(),
            PackConfig {
                segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
                durability: DurabilityMode::Durable,
                reserves,
            },
            &[],
        )
        .unwrap(),
    );
    let txg = Arc::new(
        TxgCoordinator::new(
            meta.clone(),
            pack.clone(),
            TxgConfig {
                profile: FilesystemProfile::DurableStorage,
                default_durability: DurabilityMode::Durable,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let quota = Arc::new(DualTrackQuota::new(64));
    let caps = Arc::new(CapabilityRegistry::new());
    let dirty = Arc::new(DirtyBufferManager::new(quota.clone()));
    let cache = Arc::new(L1ImmutableBlobCache::default());
    let pins = Arc::new(ReaderPinRegistry::new());
    let layout = Arc::new(
        FileLayoutEngine::new(
            LayoutConfig {
                inline_threshold: 64,
                ..Default::default()
            },
            meta.clone(),
            pack.clone(),
            cache,
            pins.clone(),
        )
        .unwrap(),
    );
    let handles = Arc::new(HandleRegistry::new());
    let fast_path = Arc::new(HandleFastPath::new(
        meta.clone(),
        txg.clone(),
        layout.clone(),
        dirty.clone(),
        caps.clone(),
        quota.clone(),
        handles.clone(),
    ));
    let fs = Arc::new(ManagedProvider::new(
        meta.clone(),
        txg.clone(),
        layout,
        fast_path.clone(),
        dirty.clone(),
        caps,
        quota.clone(),
        handles.clone(),
    ));
    let ver = Arc::new(VersionEngine::new(
        meta.clone(),
        txg.clone(),
        fast_path.clone(),
        dirty,
        handles.clone(),
    ));
    let gc = Arc::new(HybridGc::new(
        meta.clone(),
        pack.clone(),
        pins.clone(),
        handles.clone(),
        quota.clone(),
    ));
    let compactor = Arc::new(PackCompactor::new(
        meta.clone(),
        pack.clone(),
        pins.clone(),
        handles.clone(),
    ));
    let scrub = ScrubEngine::new(meta.clone(), pack.clone());

    let vol = VolumeId(1);
    let (br, _) = meta.init_volume(vol, 0o755, 1).unwrap();
    let ws_id = WorkspaceId(1);
    quota.register_workspace(ws_id, QuotaConfig::default());
    let ws = Workspace {
        id: ws_id,
        volume_id: vol,
        branch_id: br,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Native),
        capabilities: CapabilitySet::read_write(),
        quota: QuotaConfig::default(),
        ephemeral: false,
    };
    let sess = Session {
        id: SessionId(1),
        workspace_id: ws_id,
        caller_identity: "maint".into(),
    };

    // Write 2 files (> 64 B inline threshold so they become blobs in segment 1)
    let data_keep = vec![0xAAu8; 1500];
    let data_snap = vec![0xBBu8; 1500];
    let data_del = vec![0xCCu8; 1500];
    fs.write_file(&ws, &sess, "/keep.bin", &data_keep, 2).unwrap();
    fs.write_file(&ws, &sess, "/snap.bin", &data_snap, 3).unwrap();

    // Snapshot protects /keep.bin and /snap.bin via SyncAnchor / Snapshot
    let snap = ver.create_snapshot(vol, br, "s1".into(), true, 4).unwrap();
    ver.register_sync_anchor(SyncAnchor {
        anchor_id: 1,
        volume_id: vol,
        commit_id: snap.commit_id,
        label: "sync".into(),
    })
    .unwrap();

    // Write /del.bin AFTER snapshot, then unlink both /snap.bin and /del.bin
    fs.write_file(&ws, &sess, "/del.bin", &data_del, 5).unwrap();
    fs.unlink(&ws, &sess, "/snap.bin").unwrap();
    fs.unlink(&ws, &sess, "/del.bin").unwrap();
    let usage_before_gc = quota.usage(ws_id);
    assert_eq!(usage_before_gc.exclusive_write_bytes, 4500);

    // Next large user write hits UserWrite ENOSPC (< 8000 user limit)
    let too_much = vec![0xDDu8; 4000];
    assert_eq!(
        fs.write_file(&ws, &sess, "/overflow.bin", &too_much, 6)
            .unwrap_err(),
        FsError::NoSpace
    );

    // GC reclaims ONLY /del.bin (1500 B), preserving /keep.bin and /snap.bin (INV-009)
    let gc_rep = gc.run_gc(None, &[]).unwrap();
    assert_eq!(gc_rep.deleted, 1);
    assert_eq!(gc_rep.bytes_reclaimed, 1500);
    assert_eq!(quota.usage(ws_id).exclusive_write_bytes, 3000);

    // Deleted/Reclaimable blob cannot be resurrected (INV-022)
    let objs = meta.list_objects().unwrap();
    let del_blob = objs
        .iter()
        .find(|o| o.state == BlobState::Deleted)
        .unwrap()
        .blob_id;
    assert!(matches!(
        gc.try_publish_existing(del_blob).unwrap_err(),
        FsError::Conflict(_)
    ));

    // Rotate to segment 2, hold ReaderPinGuard on segment 1, compact segment 1 using MaintenanceReserve (INV-023, INV-028)
    let _seg2 = pack.seal_and_rotate().unwrap();
    let pin1 = pins.pin(1);
    let comp_rep = compactor.compact_segment(1, None, &[]).unwrap();
    assert_eq!(comp_rep.blobs_migrated, 2); // /keep.bin and /snap.bin
    assert!(!comp_rep.old_segment_reclaimed); // blocked by pin1!
    assert_eq!(pack.list_segments().unwrap().len(), 2);

    // Drop pin -> reclaim_unpinned_segments physically frees segment 1
    drop(pin1);
    let freed = compactor.reclaim_unpinned_segments().unwrap();
    assert_eq!(freed, vec![1]);
    assert_eq!(pack.list_segments().unwrap().len(), 1);

    // Verify reads still match via new LocationGeneration (INV-023)
    let h_keep = fs
        .open(&ws, &sess, "/keep.bin", OpenFlags::read_only(), 0o644, 7)
        .unwrap();
    assert_eq!(fast_path.read_at(h_keep.id, 0, 1500).unwrap().as_ref(), data_keep.as_slice());
    fs.close(h_keep.id, 8).unwrap();

    // Scrub passes cleanly, then catches silent bit-flip
    assert!(scrub.run_scrub(None).unwrap().is_clean());
    let live_obj = meta
        .list_objects()
        .unwrap()
        .into_iter()
        .find(|o| o.state == BlobState::Published)
        .unwrap();
    blob_dev
        .inject_bit_flip(live_obj.location.segment_id, live_obj.location.offset + 5)
        .unwrap();
    let bad_scrub = scrub.run_scrub(None).unwrap();
    assert!(!bad_scrub.is_clean());
}
