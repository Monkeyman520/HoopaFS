use fs_cluster::{
    ChunkNodeStore, ClusterCoherenceClient, FencedGc, InMemoryFaultTransport, InMemoryRaftStorage,
    LeaseManager, ManualLeaseClock, QuorumChunkDataPlane, QuorumConfig, RaftClusterHarness,
    RaftConfig, RaftMetadataGroup, ShardNodeMux, ShardedMetadataRouter, SharedObjectDataPlane,
    lease_record_to_grant,
};
use fs_core::{
    BlobState, BlobStore, BranchId, CapabilitySet, DurabilityMode, DualTrackQuota, FencingToken,
    FsError, Generation, InodeId, InodeMeta, LeaseGuard, LeaseId, MetaOp, MetadataStore,
    MutationPlan, NodeId, ObjectRecord, OperationId, PoolId, PoolReservesConfig, ROOT_INODE_ID,
    ReadCheck, ReaderPinRegistry, ReserveClass, ShardEpoch, ShardId, ShardMapSnapshot, VolumeId,
    WorkspaceId,
};
use fs_storage::{
    MemoryBlobStore, MemoryDurabilityDevice, OpenDalBlobStore, OpenDalConfig, RouteDMetadataStore,
};
use std::collections::BTreeMap;
use std::sync::Arc;

fn build_multi_shard_cluster(
    node_ids: &[u64],
    shard_count: u32,
    transport: Arc<InMemoryFaultTransport>,
    clock: Arc<ManualLeaseClock>,
) -> (Vec<Arc<ShardNodeMux>>, Vec<RaftClusterHarness>) {
    let voters: Vec<NodeId> = node_ids.iter().copied().map(NodeId).collect();
    let muxes: Vec<Arc<ShardNodeMux>> = node_ids
        .iter()
        .map(|&nid| {
            let m = Arc::new(ShardNodeMux::new(NodeId(nid), PoolId(1), shard_count));
            transport.register_node(NodeId(nid), m.clone());
            m
        })
        .collect();

    let mut harnesses = Vec::new();
    for sid in 0..shard_count {
        let mut h = RaftClusterHarness::new();
        for (idx, &nid) in node_ids.iter().enumerate() {
            let mut cfg = RaftConfig::new(NodeId(nid), ShardId(sid as u64));
            cfg.election_timeout_base_ticks = 6 + (nid as usize * 2);
            cfg.heartbeat_interval_ticks = 2;
            let storage = Arc::new(InMemoryRaftStorage::new());
            let dev = Arc::new(MemoryDurabilityDevice::new());
            let meta = Arc::new(
                RouteDMetadataStore::open_with_device(
                    PoolId(1),
                    dev,
                    DurabilityMode::Durable,
                    32,
                )
                .unwrap(),
            );
            let leases = Arc::new(LeaseManager::new(clock.clone()));
            let group = Arc::new(
                RaftMetadataGroup::open(
                    cfg,
                    voters.clone(),
                    storage,
                    meta,
                    leases,
                    transport.clone(),
                )
                .unwrap(),
            );
            muxes[idx].add_shard(group.clone());
            h.add_node(group);
        }
        assert!(h.elect_leader(40).is_some(), "shard {} must elect leader", sid);
        harnesses.push(h);
    }

    (muxes, harnesses)
}

fn make_file_plan(
    op_id: u64,
    branch_id: BranchId,
    epoch: fs_core::BranchEpoch,
    ino: u64,
    name: &str,
) -> MutationPlan {
    let meta = InodeMeta::new_file(InodeId(ino), Generation(1), 0o644, 100);
    let checks = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, name.to_string())];
    let ops = vec![
        MetaOp::PutInode(meta),
        MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: name.to_string(),
            target: InodeId(ino),
        },
    ];
    let digest = MutationPlan::compute_digest(branch_id, epoch, &checks, &ops);
    MutationPlan {
        op_id: OperationId(op_id),
        payload_digest: digest,
        branch_id,
        expected_epoch: epoch,
        durability: DurabilityMode::Durable,
        checks,
        ops,
    }
}

#[test]
fn t0004_volume_sharding_stale_epoch_refresh_and_exdev_rejection() {
    let transport = Arc::new(InMemoryFaultTransport::new(1));
    let clock = Arc::new(ManualLeaseClock::new(1_000_000));

    // 1) N=1 Pool-granular mode check.
    let (_mux1, _h1) = build_multi_shard_cluster(&[1, 2, 3], 1, transport.clone(), clock.clone());
    let router1 = ShardedMetadataRouter::new(
        NodeId(50),
        PoolId(1),
        vec![NodeId(1), NodeId(2), NodeId(3)],
        transport.clone(),
    );
    assert_eq!(router1.shard_for_volume(VolumeId(10)).unwrap(), ShardId(0));
    assert_eq!(router1.shard_for_volume(VolumeId(99)).unwrap(), ShardId(0));

    // 2) N=2 Volume-granular sharding across 3 Raft nodes.
    let transport2 = Arc::new(InMemoryFaultTransport::new(2));
    let (_muxes, harnesses) =
        build_multi_shard_cluster(&[1, 2, 3], 2, transport2.clone(), clock.clone());

    let router = ShardedMetadataRouter::new(
        NodeId(51),
        PoolId(1),
        vec![NodeId(1), NodeId(2), NodeId(3)],
        transport2.clone(),
    );

    let map1 = router
        .assign_volume_shard(VolumeId(1), ShardId(0))
        .unwrap();
    let map2 = router
        .assign_volume_shard(VolumeId(2), ShardId(1))
        .unwrap();
    assert!(map2.epoch.0 > map1.epoch.0);
    assert_eq!(router.shard_for_volume(VolumeId(1)).unwrap(), ShardId(0));
    assert_eq!(router.shard_for_volume(VolumeId(2)).unwrap(), ShardId(1));

    let (b1, _) = router.init_volume(VolumeId(1), 0o755, 10).unwrap();
    let (b2, _) = router.init_volume(VolumeId(2), 0o755, 10).unwrap();

    // Inject a stale shard map pointing Volume 2 to Shard 0 with wrong epoch and stale leader hint,
    // verify transparent redirect refresh recovers cleanly.
    let mut stale_vol = BTreeMap::new();
    stale_vol.insert(VolumeId(2), ShardId(0));
    let mut stale_shards = map2.shards.clone();
    if let Some(a) = stale_shards.get_mut(&ShardId(1)) {
        a.leader_hint = Some(NodeId(999));
    }
    router.inject_stale_shard_map(ShardMapSnapshot {
        pool_id: PoolId(1),
        epoch: ShardEpoch(0),
        shard_count: 2,
        volume_shards: stale_vol,
        shards: stale_shards,
    });

    let p1 = make_file_plan(101, b1, router.get_branch(b1).unwrap().unwrap().epoch, 200, "v1.txt");
    let p2 = make_file_plan(102, b2, router.get_branch(b2).unwrap().unwrap().epoch, 201, "v2.txt");

    // Cross-Volume atomic transaction MUST fail closed with CrossShardNotSupported (EXDEV, INV-025).
    let cross_err = router.apply_atomic_plans(&[p1.clone(), p2.clone()]).unwrap_err();
    assert!(
        matches!(cross_err, FsError::CrossShardNotSupported(_)),
        "expected CrossShardNotSupported, got {:?}",
        cross_err
    );
    assert!(matches!(
        router.ensure_same_volume_atomic(VolumeId(1), VolumeId(2)),
        Err(FsError::CrossShardNotSupported(_))
    ));

    // Force shard 1 leader failover while routing Volume 2 mutations.
    let old_l1 = harnesses[1].leader().unwrap().node_id();
    let old_l0 = harnesses[0].leader().unwrap().node_id();
    transport2.isolate_node(old_l1);
    assert!(
        harnesses[1].elect_new_leader(old_l1, 40).is_some(),
        "shard 1 must elect new leader after isolation"
    );
    if old_l0 == old_l1 {
        assert!(
            harnesses[0].elect_new_leader(old_l1, 40).is_some(),
            "shard 0 must also elect new leader when old_l1 led both shards"
        );
    }
    router.refresh_shard_map().unwrap();

    router.apply_plan(p1).unwrap();
    router.apply_plan(p2).unwrap();
    assert!(router.lookup_dentry(b1, ROOT_INODE_ID, "v1.txt").unwrap().is_some());
    assert!(router.lookup_dentry(b2, ROOT_INODE_ID, "v2.txt").unwrap().is_some());
}

#[test]
fn t0004_multi_client_linearizability_and_rollback_estale() {
    let transport = Arc::new(InMemoryFaultTransport::new(3));
    let clock = Arc::new(ManualLeaseClock::new(2_000_000));
    let (_muxes, _harnesses) =
        build_multi_shard_cluster(&[1, 2, 3], 1, transport.clone(), clock);

    let router = Arc::new(ShardedMetadataRouter::new(
        NodeId(60),
        PoolId(1),
        vec![NodeId(1), NodeId(2), NodeId(3)],
        transport,
    ));
    let (br, _root_c) = router.init_volume(VolumeId(1), 0o755, 100).unwrap();
    let base_commit = router.get_branch(br).unwrap().unwrap().head_commit;

    let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let quota = Arc::new(DualTrackQuota::default());

    let client_a = ClusterCoherenceClient::new(router.clone(), blob.clone(), quota.clone());
    let client_b = ClusterCoherenceClient::new(router.clone(), blob.clone(), quota);

    let ha = client_a
        .create_and_open(br, WorkspaceId(1), CapabilitySet::read_write(), "shared.bin")
        .unwrap();
    let hb = client_b
        .open_existing(br, WorkspaceId(2), CapabilitySet::read_write(), "shared.bin")
        .unwrap();

    // Client A commits -> Client B sees exact bytes immediately via linearizable read.
    client_a.write_and_commit(ha, b"linearizable-v1").unwrap();
    assert_eq!(client_b.read_handle(hb).unwrap().as_ref(), b"linearizable-v1");

    // Client A stages a dirty write buffer, then branch rolls back externally.
    client_a.stage_dirty_write(ha, b"dirty-before-rollback").unwrap();
    assert_eq!(client_a.cached_dirty_count(br), 1);

    router.rollback_branch(br, base_commit, 200).unwrap();

    // Client A stale handle must return StaleEpoch (ESTALE) and purge its dirty buffers.
    let err = client_a.write_and_commit(ha, b"stale-write").unwrap_err();
    assert!(matches!(err, FsError::StaleEpoch), "expected StaleEpoch, got {:?}", err);
    assert_eq!(client_a.cached_dirty_count(br), 0);
}

#[test]
fn t0005_shared_object_quorum_chunk_read_repair_and_fenced_gc() {
    // 1) SharedObjectDataPlane over OpenDalBlobStore (memory)
    let od = Arc::new(
        OpenDalBlobStore::open(OpenDalConfig::memory(
            8 * 1024 * 1024,
            PoolReservesConfig::default(),
        ))
        .unwrap(),
    );
    let min_tok = Arc::new(parking_lot::Mutex::new(FencingToken(2)));
    let min_tok_cl = min_tok.clone();
    let validator: fs_cluster::DataPlaneLeaseValidator = Arc::new(move |tok| {
        let req = *min_tok_cl.lock();
        if tok < req {
            Err(FsError::StaleLease {
                lease_id: 1,
                fencing_token: tok.0,
                reason: format!("token {} < required {}", tok.0, req.0),
            })
        } else {
            Ok(())
        }
    });
    let shared_dp = SharedObjectDataPlane::new(
        od,
        1024 * 1024,
        FencingToken(1),
        Some(validator.clone()),
    );
    // Stale token 1 < 2 is fenced before touching storage.
    let bid_stale = shared_dp.allocate_blob_id();
    assert!(matches!(
        shared_dp.write_blob(bid_stale, b"fenced", ReserveClass::UserWrite),
        Err(FsError::StaleLease { .. })
    ));

    // Advance token to 2 -> write staged blob, clean up later if fenced, or publish new blob with cache.
    shared_dp.set_fencing_token(FencingToken(2));
    let bid_orphan = shared_dp.allocate_blob_id();
    let loc_orphan = shared_dp
        .write_blob(bid_orphan, b"orphan-staged", ReserveClass::UserWrite)
        .unwrap();
    shared_dp.set_fencing_token(FencingToken(5));
    let bid_live = shared_dp.allocate_blob_id();
    let loc_live = shared_dp
        .write_blob(bid_live, b"live-cached-data", ReserveClass::UserWrite)
        .unwrap();
    shared_dp.mark_published(bid_live);
    let _ = shared_dp.read_blob_cached(bid_live, &loc_live).unwrap();
    let _ = shared_dp.read_blob_cached(bid_live, &loc_live).unwrap();
    assert_eq!(shared_dp.cache_misses(), 0);
    assert_eq!(shared_dp.cache_hits(), 2);
    let _ = shared_dp.read_blob_cached(fs_core::BlobId(999_999), &loc_live).unwrap();
    let _ = shared_dp.read_blob_cached(fs_core::BlobId(999_999), &loc_live).unwrap();
    assert_eq!(shared_dp.cache_misses(), 1);
    assert_eq!(shared_dp.cache_hits(), 3);
    let cleaned = shared_dp.cleanup_fenced_staged(FencingToken(3)).unwrap();
    assert_eq!(cleaned, 1);
    assert!(shared_dp.read_blob(&loc_orphan).is_err());

    // 2) QuorumChunkDataPlane over 3 ChunkNodeStore nodes (N=3, W=2, R=2).
    let qtransport = Arc::new(InMemoryFaultTransport::new(4));
    let n1 = Arc::new(ChunkNodeStore::new(NodeId(101)));
    let n2 = Arc::new(ChunkNodeStore::new(NodeId(102)));
    let n3 = Arc::new(ChunkNodeStore::new(NodeId(103)));
    qtransport.register_node(NodeId(101), n1.clone());
    qtransport.register_node(NodeId(102), n2.clone());
    qtransport.register_node(NodeId(103), n3.clone());

    let quorum_dp = Arc::new(
        QuorumChunkDataPlane::new(
            NodeId(900),
            ShardId(0),
            vec![NodeId(101), NodeId(102), NodeId(103)],
            QuorumConfig {
                replication_factor_n: 3,
                write_quorum_w: 2,
                read_quorum_r: 2,
                enable_read_repair: true,
            },
            qtransport,
            FencingToken(5),
            Some(validator),
        )
        .unwrap(),
    );

    // Take 1 node offline -> 2-of-3 write & read succeed.
    n3.set_online(false);
    let qbid = quorum_dp.allocate_blob_id();
    let payload = b"quorum-chunk-payload-with-blake3";
    let qloc = quorum_dp
        .write_blob(qbid, payload, ReserveClass::UserWrite)
        .unwrap();
    assert_eq!(quorum_dp.read_blob(&qloc).unwrap().as_ref(), payload);

    // Bring n3 back up and write a fresh blob across all 3 replicas; flip 1 bit on replica 0.
    n3.set_online(true);
    let rbid = quorum_dp.allocate_blob_id();
    let rloc = quorum_dp
        .write_blob(rbid, b"read-repair-verified-data", ReserveClass::UserWrite)
        .unwrap();
    let first_rep = quorum_dp.replicas_for_blob(rbid)[0];
    let store_ref = match first_rep.0 {
        101 => &n1,
        102 => &n2,
        _ => &n3,
    };
    assert!(store_ref.inject_bit_flip(rbid, 3));

    // Read heals corrupted replica transparently via BLAKE3 mismatch + failover.
    assert_eq!(
        quorum_dp.read_blob(&rloc).unwrap().as_ref(),
        b"read-repair-verified-data"
    );
    assert!(quorum_dp.read_repairs() >= 1);
    assert_eq!(quorum_dp.read_repairs(), 1);
    // Subsequent read does NOT trigger another repair because replica was repaired.
    assert_eq!(
        quorum_dp.read_blob(&rloc).unwrap().as_ref(),
        b"read-repair-verified-data"
    );
    assert_eq!(quorum_dp.read_repairs(), 1);

    // Take 2 nodes offline -> <W returns QuorumUnavailable.
    n2.set_online(false);
    n3.set_online(false);
    let qbid2 = quorum_dp.allocate_blob_id();
    assert!(matches!(
        quorum_dp.write_blob(qbid2, b"no-quorum", ReserveClass::UserWrite),
        Err(FsError::QuorumUnavailable(_))
    ));
    n2.set_online(true);
    n3.set_online(true);

    // 3) FencedGc with stale lease rejection, INV-022 no resurrection, and ReaderPin deferral.
    let dev = Arc::new(MemoryDurabilityDevice::new());
    let gc_meta = Arc::new(
        RouteDMetadataStore::open_with_device(PoolId(2), dev, DurabilityMode::Durable, 16)
            .unwrap(),
    );
    let gc_blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let pins = Arc::new(ReaderPinRegistry::new());
    let clock = Arc::new(ManualLeaseClock::new(10_000));
    let lm = Arc::new(LeaseManager::new(clock.clone()));
    let (br, _) = gc_meta.init_volume(VolumeId(1), 0o755, 100).unwrap();
    let rec1 = lm.acquire_lease(br, NodeId(1), 5_000, 1).unwrap();
    clock.advance_ms(6_000);
    let rec2 = lm.acquire_lease(br, NodeId(2), 5_000, 2).unwrap();
    let stale_guard = LeaseGuard {
        lease_id: LeaseId(rec1.lease_id.0),
        fencing_token: rec1.fencing_token,
    };
    let fresh_guard = lease_record_to_grant(&rec2);
    let fresh_guard = LeaseGuard {
        lease_id: fresh_guard.lease_id,
        fencing_token: fresh_guard.fencing_token,
    };
    let lm_v = lm.clone();
    let gc = FencedGc::new(
        gc_meta.clone(),
        gc_blob.clone(),
        pins.clone(),
        Arc::new(move |g| lm_v.validate_lease(br, *g).map(|_| ())),
    );

    let unref_id = gc_blob.allocate_blob_id();
    let unref_loc = gc_blob
        .write_blob(unref_id, b"garbage-collectible", ReserveClass::UserWrite)
        .unwrap();
    gc_meta
        .put_object(ObjectRecord {
            blob_id: unref_id,
            state: BlobState::Published,
            location: unref_loc.clone(),
            size: 19,
            exclusive_workspace_id: None,
            created_rev: 1,
            storage_tier: Default::default(),
            content_hash: None,
            security_domain: None,
        })
        .unwrap();

    // Stale lease MUST fail closed without retiring or deleting blob.
    assert!(matches!(
        gc.collect_fenced(&stale_guard, &[], None),
        Err(FsError::StaleLease { .. })
    ));
    assert!(gc_blob.read_blob(&unref_loc).is_ok());

    // Hold a ReaderPin on the segment -> GC transitions Published->Retired and defers deletion (INV-009/023).
    let pin_guard = pins.pin(unref_loc.segment_id);
    let rep_pinned = gc.collect_fenced(&fresh_guard, &[], None).unwrap();
    assert_eq!(rep_pinned.retired, 1);
    assert_eq!(rep_pinned.deferred_pinned, 1);
    assert_eq!(rep_pinned.deleted, 0);
    assert!(gc_blob.read_blob(&unref_loc).is_ok());
    drop(pin_guard);

    // After pin drop -> GC reclaims and deletes blob; Reclaimable/Deleted cannot resurrect (INV-022).
    let rep_clean = gc.collect_fenced(&fresh_guard, &[], None).unwrap();
    assert_eq!(rep_clean.deleted, 1);
    assert!(gc_blob.read_blob(&unref_loc).is_err());
    assert!(matches!(
        gc.try_publish_existing(unref_id, &fresh_guard),
        Err(FsError::Conflict(_))
    ));
}
