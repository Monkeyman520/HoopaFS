use fs_core::{
    BlobState, BlobStore, CapabilitySet, CoreConfig, DurabilityDevice, DurabilityMode,
    FilesystemProfile, FsError, HoopaCore, LayoutConfig, MetadataStore, OpenFlags,
    PACK_SEGMENT_SIZE_MIN, PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig,
    ROOT_INODE_ID, ReserveClass, SessionId, VolumeId, WorkspaceId,
};
use fs_storage::{
    DualRegionContainer, FaultInjectingDevice, FaultProfile, PackConfig, PackSegmentStore,
    RouteDMetadataStore,
};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::thread;

#[test]
fn seeded_crash_recovery_campaign_route_d_pack_200_seeds() {
    for seed in 1..=220u64 {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let meta_dev = Arc::new(FaultInjectingDevice::new(FaultProfile {
            seed,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.2,
            reorder_window: 3,
            ..Default::default()
        }));
        let blob_dev = Arc::new(FaultInjectingDevice::new(FaultProfile {
            seed: seed + 10_000,
            drop_unfsynced_on_crash: true,
            torn_write_prob: 0.15,
            reorder_window: 2,
            ..Default::default()
        }));

        let reserves = PoolReservesConfig::default();
        let meta = Arc::new(
            RouteDMetadataStore::open_with_device(
                PoolId(1),
                meta_dev.clone(),
                DurabilityMode::Writeback,
                4,
            )
            .unwrap(),
        );
        let pack = Arc::new(
            PackSegmentStore::open_with_device(
                blob_dev.clone(),
                PackConfig {
                    segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
                    durability: DurabilityMode::Writeback,
                    reserves,
                },
                &[],
            )
            .unwrap(),
        );
        let core = HoopaCore::new(
            meta.clone(),
            pack.clone(),
            CoreConfig {
                profile: FilesystemProfile::HighThroughputData,
                durability: DurabilityMode::Writeback,
                layout: LayoutConfig {
                    inline_threshold: 64,
                    ..Default::default()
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
        let sess = core.new_session(SessionId(1), ws.id, "crash");

        let mut live_oracle: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut fsynced_oracle: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut post_fsync_candidates: BTreeMap<String, Vec<Vec<u8>>> = BTreeMap::new();
        for step in 0..8u64 {
            let name = format!("/f_{}.bin", rng.gen_range(0..4));
            let len = rng.gen_range(16..2048);
            let mut payload = vec![0u8; len];
            rng.fill(&mut payload[..]);
            core.fs()
                .write_file(&ws, &sess, &name, &payload, 10 + step)
                .unwrap();
            live_oracle.insert(name.clone(), payload.clone());
            post_fsync_candidates.entry(name).or_default().push(payload);
            if rng.gen_bool(0.6) {
                core.txg().fsync_barrier(br).unwrap();
                fsynced_oracle = live_oracle.clone();
                post_fsync_candidates.clear();
            }
        }

        // Write an un-synced staged blob + torn WAL tail, then simulate sudden power loss
        let _orphan = pack
            .write_blob(pack.allocate_blob_id(), b"orphan_staged", ReserveClass::UserWrite)
            .unwrap();
        let _ = meta_dev.append(1, &[0x20, 0x00, 0x00, 0x00, 0xde, 0xad], ReserveClass::MetadataReserve);

        blob_dev.simulate_power_loss();
        meta_dev.simulate_power_loss();
        drop(core);
        drop(meta);
        drop(pack);

        let seg_ids: Vec<u64> = (1..=8).collect();
        let meta2 = Arc::new(
            RouteDMetadataStore::open_with_device(
                PoolId(1),
                meta_dev,
                DurabilityMode::Durable,
                4,
            )
            .unwrap(),
        );
        let pack2 = Arc::new(
            PackSegmentStore::open_with_device(
                blob_dev,
                PackConfig {
                    segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
                    durability: DurabilityMode::Durable,
                    reserves,
                },
                &seg_ids,
            )
            .unwrap(),
        );
        let core2 = HoopaCore::new(
            meta2,
            pack2,
            CoreConfig {
                layout: LayoutConfig {
                    inline_threshold: 64,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        let ws2 = core2.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess2 = core2.new_session(SessionId(2), ws2.id, "recover");

        // Every fsynced file must survive intact with either its fsynced value or a valid post-fsync overwrite (INV-003, INV-010, INV-020)
        for (path, expected) in &fsynced_oracle {
            let got = core2.fs().read_file(&ws2, &sess2, path).unwrap();
            let valid_post = post_fsync_candidates
                .get(path)
                .map(|cands| cands.iter().any(|c| c.as_slice() == got.as_ref()))
                .unwrap_or(false);
            assert!(
                got.as_ref() == expected.as_slice() || valid_post,
                "seed {seed} mismatch on {path}: neither fsynced nor post-fsync candidate"
            );
        }
        assert!(
            core2.scrub().run_scrub(None).unwrap().is_clean(),
            "seed {seed} scrub failed"
        );
    }
}

#[test]
fn dual_region_ping_pong_superblock_survives_torn_slot() {
    let dev = Arc::new(FaultInjectingDevice::new(FaultProfile::default()));
    let reserves = PoolReservesConfig::default();
    let dual = Arc::new(
        DualRegionContainer::open_with_device(
            PoolId(9),
            dev.clone(),
            DurabilityMode::Durable,
            reserves,
        )
        .unwrap(),
    );
    let core = HoopaCore::new(dual.clone(), dual.clone(), CoreConfig::default()).unwrap();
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
    let s = core.new_session(SessionId(1), ws.id, "dual");
    core.fs()
        .write_file(&ws, &s, "/v1.txt", b"safe-slot", 1)
        .unwrap();
    let snap = core
        .ver()
        .create_snapshot(VolumeId(1), br, "s1".into(), true, 2)
        .unwrap();
    core.fs()
        .write_file(&ws, &s, "/v2.txt", b"newer-slot", 3)
        .unwrap();
    drop(core);
    drop(dual);

    // Corrupt superblock slot 0 or slot 1 (whichever has highest slot_gen) -> ping-pong fallback recovers!
    // Write garbage into Slot 0 (offset 0) and Slot 1 stays valid (or vice versa)
    let sb0 = dev.read_at(1, 0, 80).unwrap();
    let sb1 = dev.read_at(1, 4096, 80).unwrap();
    let gen0 = u64::from_le_bytes(sb0[40..48].try_into().unwrap());
    let gen1 = u64::from_le_bytes(sb1[40..48].try_into().unwrap());
    let corrupt_off = if gen0 > gen1 { 0 } else { 4096 };
    dev.write_at(1, corrupt_off, &[0xffu8; 32], ReserveClass::MetadataReserve)
        .unwrap();
    dev.sync_all().unwrap();

    let dual2 = Arc::new(
        DualRegionContainer::open_with_device(PoolId(9), dev, DurabilityMode::Durable, reserves)
            .unwrap(),
    );
    assert!(dual2.get_snapshot(snap.id).unwrap().is_some());
    assert_eq!(
        dual2
            .lookup_dentry(br, ROOT_INODE_ID, "v1.txt")
            .unwrap()
            .is_some(),
        true
    );
}

#[test]
fn concurrent_rollback_vs_fastpath_io_enforces_estale_and_reader_pin_compaction() {
    let meta_dev = Arc::new(FaultInjectingDevice::new(FaultProfile::default()));
    let blob_dev = Arc::new(FaultInjectingDevice::new(FaultProfile {
        drop_commit_ack_prob: 0.0,
        ..Default::default()
    }));
    let reserves = PoolReservesConfig {
        total_capacity_bytes: 16 * 1024,
        metadata_reserve_bytes: 3 * 1024,
        maintenance_reserve_bytes: 5 * 1024,
        emergency_reserve_bytes: 2 * 1024,
    };

    let meta = Arc::new(
        RouteDMetadataStore::open_with_device(PoolId(5), meta_dev, DurabilityMode::Durable, 64)
            .unwrap(),
    );
    let pack = Arc::new(
        PackSegmentStore::open_with_device(
            blob_dev,
            PackConfig {
                segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
                durability: DurabilityMode::Durable,
                reserves,
            },
            &[],
        )
        .unwrap(),
    );
    let core = Arc::new(
        HoopaCore::new(
            meta,
            pack.clone(),
            CoreConfig {
                profile: FilesystemProfile::DurableStorage,
                layout: LayoutConfig {
                    inline_threshold: 64,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );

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
    let sess = core.new_session(SessionId(1), ws.id, "race");
    let data = vec![0x77u8; 2048];
    core.fs().write_file(&ws, &sess, "/race.bin", &data, 1).unwrap();
    let snap = core
        .ver()
        .create_snapshot(VolumeId(1), br, "base".into(), true, 2)
        .unwrap();

    // Unknown OperationId resolution test (INV-024)
    let checks = vec![];
    let ops = vec![];
    let op_id = core.txg().next_op_id();
    let digest = fs_core::MutationPlan::compute_digest(br, fs_core::BranchEpoch(1), &checks, &ops);
    let plan = fs_core::MutationPlan {
        op_id,
        payload_digest: digest,
        branch_id: br,
        expected_epoch: fs_core::BranchEpoch(1),
        durability: DurabilityMode::Durable,
        checks,
        ops,
    };
    let committed = core.txg().commit_txg(plan, vec![]).unwrap();
    let resolved = core.txg().resolve_unknown(op_id, digest, None).unwrap();
    assert_eq!(committed, resolved);

    // Hold ReaderPin on seg 1 while compacting to seg 2 (INV-023)
    pack.seal_and_rotate().unwrap();
    let pin = core.pins().pin(1);
    let rep = core.compactor().compact_segment(1, None, &[]).unwrap();
    assert_eq!(rep.blobs_migrated, 1);
    assert!(!rep.old_segment_reclaimed);
    drop(pin);
    assert_eq!(core.compactor().reclaim_unpinned_segments().unwrap(), vec![1]);

    // Concurrent Rollback vs handle IO race (INV-029)
    let h = core
        .fs()
        .open(&ws, &sess, "/race.bin", OpenFlags::read_write(), 0o644, 3)
        .unwrap();
    let core_r = core.clone();
    let reader = thread::spawn(move || {
        let mut saw_estale = false;
        for _ in 0..200 {
            match core_r.fast_path().read_at(h.id, 0, 128) {
                Ok(b) => assert_eq!(b.len(), 128),
                Err(FsError::StaleEpoch) => {
                    saw_estale = true;
                    break;
                }
                Err(e) => panic!("unexpected error during rollback race: {e}"),
            }
            thread::yield_now();
        }
        saw_estale
    });

    thread::yield_now();
    core.ver().rollback(br, snap.commit_id, 4).unwrap();
    assert!(reader.join().unwrap());
    assert_eq!(
        core.fast_path().write_at(h.id, 0, b"nope").unwrap_err(),
        FsError::StaleEpoch
    );
    // Verify Reclaimable resurrection remains blocked across GC
    let _ = core.gc().run_gc(None, &[]).unwrap();
    for obj in core.meta().list_objects().unwrap() {
        if obj.state == BlobState::Deleted || obj.state == BlobState::Reclaimable {
            assert!(matches!(
                core.gc().try_publish_existing(obj.blob_id).unwrap_err(),
                FsError::Conflict(_)
            ));
        }
    }
}
