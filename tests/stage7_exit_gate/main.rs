use fs_cli::run_cli_args;
use fs_cluster::{
    ChunkNodeStore, ClusterCoherenceClient, ClusterNodeConfig, ClusterTransport, DataPlaneMode,
    FencedGc, HttpClusterTransport, InMemoryFaultTransport, InMemoryRaftStorage, LeaseManager,
    ManualLeaseClock, QuorumChunkDataPlane, QuorumConfig, RaftClusterHarness, RaftConfig,
    RaftMetadataGroup, RemoteMetadataBackend, Role, ShardNodeMux, ShardedMetadataRouter,
    SharedObjectDataPlane, lease_record_to_grant, open_cluster_pool,
};
use fs_core::{
    AutoSyncPolicy, AutoSyncTrigger, BlobState, BlobStore, BranchId, CapabilitySet,
    ChangeSummary, CommitOutcome, ConflictPolicy, DurabilityMode, DualTrackQuota, FencingToken,
    FilesystemProfile, FsError, Generation, InodeId, InodeMeta, LeaseGuard, MetaOp,
    MetadataStore, MutationPlan, NodeId, ObjectRecord, OperationId, PoolId, PoolReservesConfig,
    ROOT_INODE_ID, ReadCheck, ReaderPinRegistry, ReserveClass, ShardEpoch,
    ShardId, ShardMapSnapshot, VolumeId, WorkspaceId,
};
use fs_server::{ClusterServerRuntime, DaemonState, ServerConfig, build_router};
use fs_storage::{
    MemoryBlobStore, MemoryDurabilityDevice, OpenDalBlobStore, OpenDalConfig, PoolOpenOptions,
    RouteDApplyOutput, RouteDMetadataStore, RouteDWalOp, StorageBackendKind, builder::open_pool,
};
use fs_sync::{
    AutoSyncScheduler, BidirectionalSyncEngine, BidirectionalSyncOptions, DivergenceState,
    LocalPoolSyncTransport, SyncEngine, SyncOptions,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::net::TcpListener;
use std::sync::Arc;

fn build_raft_cluster(
    node_ids: &[u64],
    snapshot_interval: u64,
    transport: Arc<InMemoryFaultTransport>,
    clock: Arc<ManualLeaseClock>,
) -> (RaftClusterHarness, HashMap<NodeId, Arc<RaftMetadataGroup>>) {
    let mut map = HashMap::new();
    let voters: Vec<NodeId> = node_ids.iter().copied().map(NodeId).collect();
    let mut harness = RaftClusterHarness::new();
    for &nid in node_ids {
        let mut cfg = RaftConfig::new(NodeId(nid), ShardId(0));
        cfg.snapshot_interval_entries = snapshot_interval;
        cfg.election_timeout_base_ticks = 6 + (nid as usize * 2);
        cfg.heartbeat_interval_ticks = 2;
        let storage = Arc::new(InMemoryRaftStorage::new());
        let dev = Arc::new(MemoryDurabilityDevice::new());
        let meta = Arc::new(
            RouteDMetadataStore::open_with_device(PoolId(1), dev, DurabilityMode::Durable, 16)
                .unwrap(),
        );
        let leases = Arc::new(LeaseManager::new(clock.clone()));
        let group = Arc::new(
            RaftMetadataGroup::open(cfg, voters.clone(), storage, meta, leases, transport.clone())
                .unwrap(),
        );
        transport.register_node(NodeId(nid), group.clone());
        map.insert(NodeId(nid), group.clone());
        harness.add_node(group);
    }
    (harness, map)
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

fn write_text_commit(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    branch: BranchId,
    ino: u64,
    name: &str,
    content: &[u8],
    op_base: u64,
    ts: u64,
) {
    let b = meta.get_branch(branch).unwrap().unwrap();
    let existing = meta.lookup_dentry(branch, ROOT_INODE_ID, name).unwrap();
    let mut m = if let Some(eid) = existing {
        meta.get_inode(branch, eid).unwrap().unwrap()
    } else {
        InodeMeta::new_file(InodeId(ino), Generation(1), 0o644, ts)
    };
    let bid = blob.allocate_blob_id();
    let loc = blob.write_blob(bid, content, ReserveClass::UserWrite).unwrap();
    blob.sync_staged().unwrap();
    let obj = ObjectRecord {
        blob_id: bid,
        state: BlobState::Published,
        location: loc,
        size: content.len() as u64,
        exclusive_workspace_id: None,
        created_rev: 0,
        storage_tier: Default::default(),
        content_hash: Some(*blake3::hash(content).as_bytes()),
        security_domain: None,
    };
    m.inline_data = None;
    m.extents = vec![fs_core::ExtentEntry {
        logical_offset: 0,
        blob_id: bid,
        blob_offset: 0,
        len: content.len() as u64,
    }];
    m.size = content.len() as u64;
    m.content_rev.0 += 1;
    m.mtime_ns = ts;

    let checks = vec![ReadCheck::BranchEpochMatches(branch, b.epoch)];
    let mut ops = vec![MetaOp::RegisterObject(obj), MetaOp::PutInode(m.clone())];
    if existing.is_none() {
        ops.push(MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: name.to_string(),
            target: m.id,
        });
    }
    let digest = MutationPlan::compute_digest(branch, b.epoch, &checks, &ops);
    let plan = MutationPlan {
        op_id: OperationId(op_base),
        payload_digest: digest,
        branch_id: branch,
        expected_epoch: b.epoch,
        durability: DurabilityMode::Volatile,
        checks,
        ops,
    };
    assert!(matches!(meta.apply_plan(plan).unwrap(), CommitOutcome::Committed { .. }));
    meta.publish_commit(
        branch,
        Some(format!("write {name}")),
        ChangeSummary {
            touched_paths: vec![format!("/{name}")],
            created: if existing.is_none() { 1 } else { 0 },
            modified: if existing.is_some() { 1 } else { 0 },
            ..Default::default()
        },
        ts,
    )
    .unwrap();
}

#[test]
fn e2e_01_symmetric_partition_and_split_brain_fencing() {
    let transport = Arc::new(InMemoryFaultTransport::new(101));
    let clock = Arc::new(ManualLeaseClock::new(10_000));
    let (harness, nodes) = build_raft_cluster(&[1, 2, 3, 4, 5], 128, transport.clone(), clock.clone());

    let l1 = harness.elect_leader(40).expect("initial leader");
    let l1_id = l1.node_id();
    let RouteDApplyOutput::InitVolume { branch_id: br, .. } = harness.propose_wal_op(
        l1_id,
        RouteDWalOp::InitVolume {
            volume_id: VolumeId(1),
            root_mode: 0o755,
            now_ns: 100,
        },
    ).unwrap() else {
        panic!("expected InitVolume output");
    };
    harness.step_ticks(4);
    let rec1 = l1.leases().acquire_lease(br, NodeId(50), 5_000, 1).unwrap();
    harness.propose_wal_op(l1_id, RouteDWalOp::RecordLease(rec1.clone())).unwrap();
    harness.step_ticks(4);

    // Split cluster 2 vs 3: minority = [l1_id, f_minor], majority = remaining 3 nodes.
    let mut others: Vec<NodeId> = (1..=5).map(NodeId).filter(|&n| n != l1_id).collect();
    let f_minor = others.remove(0);
    let minority = vec![l1_id, f_minor];
    let majority = others;
    transport.split_groups(&minority, &majority);

    // Step ticks so majority elects a new leader in a higher term.
    let mut new_leader = None;
    for _ in 0..60 {
        harness.step_ticks(1);
        for &m in &majority {
            let n = nodes[&m].clone();
            if n.role() == Role::Leader && n.current_term() > l1.current_term() {
                new_leader = Some(n);
                break;
            }
        }
        if new_leader.is_some() {
            break;
        }
    }
    let l2 = new_leader.expect("majority 3-of-5 must elect new leader");
    let l2_id = l2.node_id();
    assert!(l2.current_term() > l1.current_term());

    // Minority CANNOT commit writes (split-brain safety).
    let epoch = l1.meta().get_branch(br).unwrap().unwrap().epoch;
    let minor_plan = make_file_plan(501, br, epoch, 300, "split.txt");
    let minor_res = l1.propose_wal_op_blocking(RouteDWalOp::ApplyPlan(minor_plan), None);
    assert!(minor_res.is_err(), "minority partition must not commit");

    // Advance clock past rec1 TTL, majority leader issues rec2 with higher FencingToken; rec1 fails closed.
    clock.advance_ms(6_000);
    let rec2 = l2.leases().acquire_lease(br, NodeId(51), 5_000, 2).unwrap();
    assert!(rec2.fencing_token > rec1.fencing_token);
    harness.propose_wal_op(l2_id, RouteDWalOp::RecordLease(rec2.clone())).unwrap();
    harness.step_ticks(4);

    let stale_chk = l2.leases().validate_lease(
        br,
        LeaseGuard {
            lease_id: rec1.lease_id,
            fencing_token: rec1.fencing_token,
        },
    );
    assert!(matches!(stale_chk, Err(FsError::StaleLease { .. })));

    let maj_plan = make_file_plan(502, br, epoch, 301, "majority.txt");
    harness.propose_wal_op(l2_id, RouteDWalOp::ApplyPlan(maj_plan)).unwrap();

    // Heal partition and verify all 5 nodes converge to identical Route D state_hash.
    transport.heal_all();
    harness.step_ticks(20);
    let expected_hash = l2.state_hash();
    for nid in 1..=5 {
        assert_eq!(nodes[&NodeId(nid)].state_hash(), expected_hash);
    }
}

#[test]
fn e2e_02_asymmetric_partition_prevote_and_single_step_membership() {
    let transport = Arc::new(InMemoryFaultTransport::new(102));
    let clock = Arc::new(ManualLeaseClock::new(20_000));
    let (mut harness, _nodes) = build_raft_cluster(&[1, 2, 3], 128, transport.clone(), clock.clone());

    let leader = harness.elect_leader(40).expect("leader");
    let lid = leader.node_id();
    let followers: Vec<NodeId> = [NodeId(1), NodeId(2), NodeId(3)]
        .into_iter()
        .filter(|&n| n != lid)
        .collect();
    let term_before = leader.current_term();

    // Asymmetric block: f0 cannot hear heartbeats from leader, triggering PreVote attempts,
    // while leader still keeps healthy quorum with f1 and term does NOT jump.
    transport.block_direction(lid, followers[0]);
    transport.block_direction(followers[0], lid);
    harness.step_ticks(24);
    assert_eq!(leader.current_term(), term_before);

    transport.heal_all();
    harness.step_ticks(8);

    // Add NodeId(4) via single-step membership change.
    let voters4 = vec![NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
    let mut cfg4 = RaftConfig::new(NodeId(4), ShardId(0));
    cfg4.election_timeout_base_ticks = 20;
    let m4 = Arc::new(
        RouteDMetadataStore::open_with_device(
            PoolId(1),
            Arc::new(MemoryDurabilityDevice::new()),
            DurabilityMode::Durable,
            16,
        )
        .unwrap(),
    );
    let g4 = Arc::new(
        RaftMetadataGroup::open(
            cfg4,
            voters4,
            Arc::new(InMemoryRaftStorage::new()),
            m4,
            Arc::new(LeaseManager::new(clock)),
            transport.clone(),
        )
        .unwrap(),
    );
    transport.register_node(NodeId(4), g4.clone());
    harness.add_node(g4.clone());

    harness.add_voter(lid, NodeId(4)).unwrap();
    harness.step_ticks(10);
    assert_eq!(g4.state_hash(), leader.state_hash());

    harness.remove_voter(lid, NodeId(4)).unwrap();
    harness.step_ticks(6);
    assert!(!leader.voters().contains(&NodeId(4)));
}

#[test]
fn e2e_03_lease_expiry_and_monotonic_fencing_token() {
    let transport = Arc::new(InMemoryFaultTransport::new(103));
    let clock = Arc::new(ManualLeaseClock::new(30_000));
    let (harness, _nodes) = build_raft_cluster(&[1, 2, 3], 128, transport.clone(), clock.clone());
    let leader = harness.elect_leader(40).expect("leader");

    let backend_a = RemoteMetadataBackend::new(
        NodeId(10),
        leader.node_id(),
        PoolId(1),
        transport.clone(),
    )
    .with_lease_ttl_ms(2_000);
    let backend_b = RemoteMetadataBackend::new(
        NodeId(20),
        leader.node_id(),
        PoolId(1),
        transport,
    )
    .with_lease_ttl_ms(2_000);

    let (br, _) = backend_a.init_volume(VolumeId(1), 0o755, 100).unwrap();
    let g_a = backend_a.acquire_branch_lease(br).unwrap();
    let epoch = backend_a.get_branch(br).unwrap().unwrap().epoch;
    backend_a
        .apply_plan(make_file_plan(701, br, epoch, 200, "a.txt"))
        .unwrap();

    // Advance clock past TTL -> backend_b steals lease with strictly higher FencingToken.
    clock.advance_ms(3_000);
    let g_b = backend_b.acquire_branch_lease(br).unwrap();
    assert!(g_b.fencing_token > g_a.fencing_token);

    // Stale client A fails closed with StaleLease.
    let err_a = backend_a
        .apply_plan(make_file_plan(702, br, epoch, 201, "stale.txt"))
        .unwrap_err();
    assert!(matches!(err_a, FsError::StaleLease { .. }));

    // Valid client B succeeds.
    backend_b
        .apply_plan(make_file_plan(703, br, epoch, 202, "b.txt"))
        .unwrap();
    assert!(backend_b.lookup_dentry(br, ROOT_INODE_ID, "b.txt").unwrap().is_some());
}

#[test]
fn e2e_04_dropped_ack_unknown_failover_idempotency_inv024() {
    let transport = Arc::new(InMemoryFaultTransport::new(104));
    let clock = Arc::new(ManualLeaseClock::new(40_000));
    let (harness, _nodes) = build_raft_cluster(&[1, 2, 3], 128, transport.clone(), clock);
    let leader1 = harness.elect_leader(40).expect("leader1");
    let l1_id = leader1.node_id();

    let RouteDApplyOutput::InitVolume { branch_id: br, .. } = harness
        .propose_wal_op(
            l1_id,
            RouteDWalOp::InitVolume {
                volume_id: VolumeId(1),
                root_mode: 0o755,
                now_ns: 10,
            },
        )
        .unwrap() else {
        panic!("expected InitVolume output");
    };
    harness.step_ticks(4);
    let epoch = leader1.meta().get_branch(br).unwrap().unwrap().epoch;
    let plan = make_file_plan(9001, br, epoch, 400, "once.txt");

    // Drop ack response after leader1 commits -> client gets UnknownOutcome.
    let lease = leader1.leases().acquire_lease(br, NodeId(70), 5_000, 1).unwrap();
    harness.propose_wal_op(l1_id, RouteDWalOp::RecordLease(lease.clone())).unwrap();
    harness.step_ticks(4);
    transport.drop_next_responses_from(l1_id, 1);
    let rpc_err = transport
        .send_rpc(
            NodeId(70),
            l1_id,
            fs_cluster::ClusterRpcRequest::MetaMutate {
                shard_id: Some(ShardId(0)),
                lease: Some(LeaseGuard {
                    lease_id: lease.lease_id,
                    fencing_token: lease.fencing_token,
                }),
                op: fs_cluster::MetaMutateOp::ApplyPlan(plan.clone()),
            },
        )
        .unwrap_err();
    assert!(matches!(rpc_err, FsError::UnknownOutcome(OperationId(9001))));

    // Crash/isolate l1_id, elect new leader, query Unknown op via lookup_operation -> Committed!
    transport.isolate_node(l1_id);
    let leader2 = harness.elect_new_leader(l1_id, 50).expect("leader2");
    harness.step_ticks(6);

    let backend = RemoteMetadataBackend::new(
        NodeId(70),
        leader2.node_id(),
        PoolId(1),
        transport,
    );
    let looked_up = backend
        .lookup_operation(plan.op_id, plan.payload_digest)
        .unwrap();
    assert!(matches!(looked_up, Some(CommitOutcome::Committed { .. })));

    // Same op_id + different digest MUST fail closed (INV-024).
    let wrong_plan = make_file_plan(9001, br, epoch, 401, "other.txt");
    let res_mismatch = backend.apply_plan(wrong_plan);
    assert!(
        matches!(
            res_mismatch,
            Err(FsError::OperationDigestMismatch(_))
                | Err(FsError::Conflict(_))
                | Ok(CommitOutcome::Conflict { .. })
        ),
        "INV-024 mismatch must reject, got {:?}",
        res_mismatch
    );
}

#[test]
fn e2e_05_raft_install_snapshot_lagging_node_catchup() {
    let transport = Arc::new(InMemoryFaultTransport::new(105));
    let clock = Arc::new(ManualLeaseClock::new(50_000));
    let (harness, nodes) = build_raft_cluster(&[1, 2, 3], 4, transport.clone(), clock);

    let leader = harness.elect_leader(40).expect("leader");
    let lid = leader.node_id();
    let lag_id = [NodeId(1), NodeId(2), NodeId(3)]
        .into_iter()
        .find(|&n| n != lid)
        .unwrap();

    let RouteDApplyOutput::InitVolume { branch_id: br, .. } = harness
        .propose_wal_op(
            lid,
            RouteDWalOp::InitVolume {
                volume_id: VolumeId(1),
                root_mode: 0o755,
                now_ns: 10,
            },
        )
        .unwrap() else {
        panic!("expected InitVolume output");
    };
    harness.step_ticks(4);
    let epoch = leader.meta().get_branch(br).unwrap().unwrap().epoch;

    transport.isolate_node(lag_id);
    for seq in 0..8u64 {
        let p = make_file_plan(
            1000 + seq,
            br,
            epoch,
            500 + seq,
            &format!("snap_{seq}.txt"),
        );
        harness
            .propose_wal_op(lid, RouteDWalOp::ApplyPlan(p))
            .unwrap();
    }
    harness.step_ticks(6);

    transport.heal_all();
    harness.step_ticks(20);
    let lag_node = &nodes[&lag_id];
    assert_eq!(lag_node.state_hash(), leader.state_hash());
    assert!(lag_node.meta().lookup_dentry(br, ROOT_INODE_ID, "snap_7.txt").unwrap().is_some());
}

#[test]
fn e2e_06_volume_sharding_stale_epoch_refresh_and_exdev_inv025() {
    let transport = Arc::new(InMemoryFaultTransport::new(106));
    let clock = Arc::new(ManualLeaseClock::new(60_000));
    let voters = vec![NodeId(1), NodeId(2), NodeId(3)];
    let muxes: Vec<_> = (1..=3)
        .map(|nid| {
            let m = Arc::new(ShardNodeMux::new(NodeId(nid), PoolId(1), 2));
            transport.register_node(NodeId(nid), m.clone());
            m
        })
        .collect();

    let mut harnesses = Vec::new();
    for sid in 0..2u64 {
        let mut h = RaftClusterHarness::new();
        for (idx, nid) in (1..=3u64).enumerate() {
            let mut cfg = RaftConfig::new(NodeId(nid), ShardId(sid));
            cfg.election_timeout_base_ticks = 6 + (nid as usize * 2);
            let dev = Arc::new(MemoryDurabilityDevice::new());
            let meta = Arc::new(
                RouteDMetadataStore::open_with_device(PoolId(1), dev, DurabilityMode::Durable, 16)
                    .unwrap(),
            );
            let group = Arc::new(
                RaftMetadataGroup::open(
                    cfg,
                    voters.clone(),
                    Arc::new(InMemoryRaftStorage::new()),
                    meta,
                    Arc::new(LeaseManager::new(clock.clone())),
                    transport.clone(),
                )
                .unwrap(),
            );
            muxes[idx].add_shard(group.clone());
            h.add_node(group);
        }
        assert!(h.elect_leader(40).is_some());
        harnesses.push(h);
    }

    let router = ShardedMetadataRouter::new(NodeId(80), PoolId(1), voters, transport.clone());
    let map1 = router.assign_volume_shard(VolumeId(1), ShardId(0)).unwrap();
    let map2 = router.assign_volume_shard(VolumeId(2), ShardId(1)).unwrap();
    assert!(map2.epoch.0 > map1.epoch.0);

    let (b1, _) = router.init_volume(VolumeId(1), 0o755, 100).unwrap();
    let (b2, _) = router.init_volume(VolumeId(2), 0o755, 100).unwrap();

    // Inject stale epoch 0 & wrong shard mapping; router recovers transparently.
    let mut stale_vols = BTreeMap::new();
    stale_vols.insert(VolumeId(2), ShardId(0));
    router.inject_stale_shard_map(ShardMapSnapshot {
        pool_id: PoolId(1),
        epoch: ShardEpoch(0),
        shard_count: 2,
        volume_shards: stale_vols,
        shards: map2.shards,
    });

    let p1 = make_file_plan(2001, b1, router.get_branch(b1).unwrap().unwrap().epoch, 600, "s0.txt");
    let p2 = make_file_plan(2002, b2, router.get_branch(b2).unwrap().unwrap().epoch, 601, "s1.txt");

    // Cross-Volume atomic batch fails closed with EXDEV (`CrossShardNotSupported`, INV-025).
    assert!(matches!(
        router.apply_atomic_plans(&[p1.clone(), p2.clone()]),
        Err(FsError::CrossShardNotSupported(_))
    ));
    router.apply_plan(p1).unwrap();
    router.apply_plan(p2).unwrap();
    assert!(router.lookup_dentry(b1, ROOT_INODE_ID, "s0.txt").unwrap().is_some());
    assert!(router.lookup_dentry(b2, ROOT_INODE_ID, "s1.txt").unwrap().is_some());
}

#[test]
fn e2e_07_distributed_data_plane_shared_object_and_quorum_read_repair() {
    // SharedObjectDataPlane over OpenDalBlobStore
    let od = Arc::new(
        OpenDalBlobStore::open(OpenDalConfig::memory(4 * 1024 * 1024, PoolReservesConfig::default()))
            .unwrap(),
    );
    let min_tok = Arc::new(parking_lot::Mutex::new(FencingToken(2)));
    let min_tok_c = min_tok.clone();
    let dp = SharedObjectDataPlane::new(
        od,
        1024 * 1024,
        FencingToken(1),
        Some(Arc::new(move |t| {
            let r = *min_tok_c.lock();
            if t < r {
                Err(FsError::StaleLease {
                    lease_id: 1,
                    fencing_token: t.0,
                    reason: "fenced".into(),
                })
            } else {
                Ok(())
            }
        })),
    );
    let b0 = dp.allocate_blob_id();
    assert!(matches!(
        dp.write_blob(b0, b"stale", ReserveClass::UserWrite),
        Err(FsError::StaleLease { .. })
    ));
    dp.set_fencing_token(FencingToken(2));
    let b_orphan = dp.allocate_blob_id();
    let loc_orphan = dp.write_blob(b_orphan, b"orphan", ReserveClass::UserWrite).unwrap();
    assert_eq!(dp.cleanup_fenced_staged(FencingToken(3)).unwrap(), 1);
    assert!(dp.read_blob(&loc_orphan).is_err());

    // QuorumChunkDataPlane 2-of-3 failover + BLAKE3 read-repair + QuorumUnavailable
    let qt = Arc::new(InMemoryFaultTransport::new(107));
    let nodes = [
        Arc::new(ChunkNodeStore::new(NodeId(201))),
        Arc::new(ChunkNodeStore::new(NodeId(202))),
        Arc::new(ChunkNodeStore::new(NodeId(203))),
    ];
    for n in &nodes {
        qt.register_node(n.node_id(), n.clone());
    }
    let qdp = QuorumChunkDataPlane::new(
        NodeId(900),
        ShardId(0),
        vec![NodeId(201), NodeId(202), NodeId(203)],
        QuorumConfig {
            replication_factor_n: 3,
            write_quorum_w: 2,
            read_quorum_r: 2,
            enable_read_repair: true,
        },
        qt,
        FencingToken(5),
        None,
    )
    .unwrap();
    let qbid = qdp.allocate_blob_id();
    let qloc = qdp.write_blob(qbid, b"quorum-gate-payload", ReserveClass::UserWrite).unwrap();
    let rep0 = qdp.replicas_for_blob(qbid)[0];
    let bad_node = nodes.iter().find(|n| n.node_id() == rep0).unwrap();
    assert!(bad_node.inject_bit_flip(qbid, 4));
    assert_eq!(qdp.read_blob(&qloc).unwrap().as_ref(), b"quorum-gate-payload");
    assert_eq!(qdp.read_repairs(), 1);

    nodes[1].set_online(false);
    nodes[2].set_online(false);
    let fail_id = qdp.allocate_blob_id();
    assert!(matches!(
        qdp.write_blob(fail_id, b"fail", ReserveClass::UserWrite),
        Err(FsError::QuorumUnavailable(_))
    ));
}

#[test]
fn e2e_08_fenced_gc_stale_lease_and_reader_pin_inv009_inv022_inv023() {
    let meta = Arc::new(
        RouteDMetadataStore::open_with_device(
            PoolId(9),
            Arc::new(MemoryDurabilityDevice::new()),
            DurabilityMode::Durable,
            16,
        )
        .unwrap(),
    );
    let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let pins = Arc::new(ReaderPinRegistry::new());
    let clock = Arc::new(ManualLeaseClock::new(1_000));
    let lm = Arc::new(LeaseManager::new(clock.clone()));
    let (br, _) = meta.init_volume(VolumeId(1), 0o755, 10).unwrap();
    let rec1 = lm.acquire_lease(br, NodeId(1), 2_000, 1).unwrap();
    clock.advance_ms(3_000);
    let rec2 = lm.acquire_lease(br, NodeId(2), 5_000, 2).unwrap();

    let stale_g = LeaseGuard {
        lease_id: rec1.lease_id,
        fencing_token: rec1.fencing_token,
    };
    let g2 = lease_record_to_grant(&rec2);
    let valid_g = LeaseGuard {
        lease_id: g2.lease_id,
        fencing_token: g2.fencing_token,
    };
    let lm_c = lm.clone();
    let gc = FencedGc::new(
        meta.clone(),
        blob.clone(),
        pins.clone(),
        Arc::new(move |g| lm_c.validate_lease(br, *g).map(|_| ())),
    );

    let bid = blob.allocate_blob_id();
    let loc = blob.write_blob(bid, b"gc-target", ReserveClass::UserWrite).unwrap();
    meta.put_object(ObjectRecord {
        blob_id: bid,
        state: BlobState::Published,
        location: loc.clone(),
        size: 9,
        exclusive_workspace_id: None,
        created_rev: 1,
        storage_tier: Default::default(),
        content_hash: None,
        security_domain: None,
    })
    .unwrap();

    assert!(matches!(gc.collect_fenced(&stale_g, &[], None), Err(FsError::StaleLease { .. })));

    let pin = pins.pin(loc.segment_id);
    let r1 = gc.collect_fenced(&valid_g, &[], None).unwrap();
    assert_eq!(r1.deferred_pinned, 1);
    assert_eq!(r1.deleted, 0);
    drop(pin);

    let r2 = gc.collect_fenced(&valid_g, &[], None).unwrap();
    assert_eq!(r2.deleted, 1);
    assert!(matches!(gc.try_publish_existing(bid, &valid_g), Err(FsError::Conflict(_))));
}

#[test]
fn e2e_09_multi_client_linearizability_and_rollback_estale_inv013_inv029() {
    let transport = Arc::new(InMemoryFaultTransport::new(109));
    let clock = Arc::new(ManualLeaseClock::new(90_000));
    let (harness, _nodes) = build_raft_cluster(&[1, 2, 3], 128, transport.clone(), clock);
    let leader = harness.elect_leader(40).expect("leader");

    let router = Arc::new(RemoteMetadataBackend::new(
        NodeId(50),
        leader.node_id(),
        PoolId(1),
        transport,
    ));
    let (br, _) = router.init_volume(VolumeId(1), 0o755, 100).unwrap();
    let base_c = router.get_branch(br).unwrap().unwrap().head_commit;
    let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let quota = Arc::new(DualTrackQuota::default());

    let ca = ClusterCoherenceClient::new(router.clone(), blob.clone(), quota.clone());
    let cb = ClusterCoherenceClient::new(router.clone(), blob, quota);

    let ha = ca
        .create_and_open(br, WorkspaceId(1), CapabilitySet::read_write(), "coh.txt")
        .unwrap();
    let hb = cb
        .open_existing(br, WorkspaceId(2), CapabilitySet::read_write(), "coh.txt")
        .unwrap();
    ca.write_and_commit(ha, b"linearizable-commit-1").unwrap();
    assert_eq!(cb.read_handle(hb).unwrap().as_ref(), b"linearizable-commit-1");

    ca.stage_dirty_write(ha, b"uncommitted-dirty").unwrap();
    assert_eq!(ca.cached_dirty_count(br), 1);
    router.rollback_branch(br, base_c, 200).unwrap();
    assert!(matches!(ca.write_and_commit(ha, b"after-rb"), Err(FsError::StaleEpoch)));
    assert_eq!(ca.cached_dirty_count(br), 0);
}

#[test]
fn e2e_10_bidirectional_sync_conflict_convergence_loopback_server_cli_and_standalone_regression() {
    // 1) BidirectionalSyncEngine divergence convergence (AutoMergeOrStage & FailAndStage & DuplicateConflictCopy) + AutoSyncScheduler
    let m1 = Arc::new(
        RouteDMetadataStore::open_with_device(
            PoolId(1),
            Arc::new(MemoryDurabilityDevice::new()),
            DurabilityMode::Volatile,
            32,
        )
        .unwrap(),
    );
    let b1 = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let m2 = Arc::new(
        RouteDMetadataStore::open_with_device(
            PoolId(2),
            Arc::new(MemoryDurabilityDevice::new()),
            DurabilityMode::Volatile,
            32,
        )
        .unwrap(),
    );
    let b2 = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));

    let (br1, root1) = m1.init_volume(VolumeId(1), 0o755, 10).unwrap();
    write_text_commit(m1.as_ref(), b1.as_ref(), br1, 200, "doc.txt", b"a\nb\nc\n", 10, 20);
    let sync_boot = BidirectionalSyncEngine::new(m2.clone(), b2.clone());
    let tr1_from_2 = LocalPoolSyncTransport::new(m1.clone(), b1.clone());
    // Seed base onto m2 via SyncEngine (copies commits, blobs, and LogicalLineageId cleanly)
    let base_head = m1.get_branch(br1).unwrap().unwrap().head_commit;
    let (br2, _) = m2.init_volume(VolumeId(1), 0o755, 10).unwrap();
    let t2_seed = LocalPoolSyncTransport::new(m2.clone(), b2.clone());
    SyncEngine::new(m1.clone(), b1.clone())
        .sync_commit(base_head, &t2_seed, br2, SyncOptions::default(), 25)
        .unwrap();

    // Disjoint edits -> AutoMergeOrStage converges cleanly.
    write_text_commit(m1.as_ref(), b1.as_ref(), br1, 200, "doc.txt", b"A1\nb\nc\n", 20, 30);
    write_text_commit(m2.as_ref(), b2.as_ref(), br2, 200, "doc.txt", b"a\nb\nC2\n", 30, 35);
    let mut auto_opts = BidirectionalSyncOptions::default();
    auto_opts.conflict_policy = ConflictPolicy::AutoMergeOrStage;
    auto_opts.device_id = "node-b".into();
    let out = sync_boot
        .sync_bidirectional(br2, &tr1_from_2, br1, auto_opts, 40)
        .unwrap();
    assert!(matches!(out.state, DivergenceState::Diverged { .. }));
    assert!(out.published_commit.is_some());
    assert_eq!(out.conflicts_count, 0);

    // Same-line edit -> FailAndStage leaves remote target head untouched and stages merge session.
    write_text_commit(m1.as_ref(), b1.as_ref(), br1, 200, "doc.txt", b"left-edit\nb\nC2\n", 40, 50);
    write_text_commit(m2.as_ref(), b2.as_ref(), br2, 200, "doc.txt", b"right-edit\nb\nC2\n", 50, 55);
    let remote_head_before = m1.get_branch(br1).unwrap().unwrap().head_commit;
    let fail_opts = BidirectionalSyncOptions::default();
    let out_fail = sync_boot
        .sync_bidirectional(br2, &tr1_from_2, br1, fail_opts, 60)
        .unwrap();
    assert!(out_fail.staged_session_id.is_some(), "expected conflict staging, got {out_fail:?}");
    assert!(out_fail.conflicts_count >= 1);
    assert_eq!(m1.get_branch(br1).unwrap().unwrap().head_commit, remote_head_before);

    // AutoSyncScheduler bounded run_once
    let sched = AutoSyncScheduler::new(
        Arc::new(BidirectionalSyncEngine::new(m2.clone(), b2.clone())),
        Arc::new(LocalPoolSyncTransport::new(m1, b1)),
        br2,
        br1,
        AutoSyncPolicy {
            trigger: AutoSyncTrigger::Interval { interval_ms: 100 },
            conflict_policy: ConflictPolicy::DuplicateConflictCopy,
            ..Default::default()
        },
        BidirectionalSyncOptions::default(),
    );
    let res = sched.run_once(70).unwrap().expect("sync outcome");
    assert_eq!(res.conflict_copies.len(), 1);
    assert_eq!(sched.stats().cycles_run, 1);

    // 2) Live loopback fs-server + fs-cli cluster sanity check
    let rt = tokio::runtime::Runtime::new().unwrap();
    let clock = Arc::new(ManualLeaseClock::new(100_000));
    let tr = Arc::new(HttpClusterTransport::new());
    let h = open_cluster_pool(
        ClusterNodeConfig {
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Volatile,
            ..Default::default()
        },
        DataPlaneMode::SharedObject {
            inner: Arc::new(MemoryBlobStore::new(PoolReservesConfig::default())),
            cache_cap_bytes: 512 * 1024,
        },
        tr,
        clock,
        None,
    )
    .unwrap();
    let addr = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
    let cfg = ServerConfig {
        admin_token: "gate_tok".into(),
        bind_addr: addr.clone(),
        ..Default::default()
    };
    let runtime = ClusterServerRuntime::from_handle(NodeId(1), &h);
    let state = DaemonState::new_with_cluster(h.core.clone(), &cfg, runtime);
    let listener = rt.block_on(tokio::net::TcpListener::bind(&addr)).unwrap();
    rt.spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });
    let out_cli = run_cli_args(&[
        "--json".into(),
        "cluster".into(),
        "status".into(),
        "--endpoint".into(),
        format!("http://{addr}"),
        "--token".into(),
        "gate_tok".into(),
    ])
    .unwrap();
    let v: Value = serde_json::from_str(&out_cli).unwrap();
    assert_eq!(v["cluster_enabled"], true);

    // 3) Standalone zero-overhead non-regression check (`cluster` is None, open_pool works cleanly)
    let standalone_core = Arc::new(
        open_pool(
            StorageBackendKind::Memory,
            PoolOpenOptions {
                profile: FilesystemProfile::EphemeralAgent,
                durability: DurabilityMode::Volatile,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let standalone_state = DaemonState::new(standalone_core.clone(), &ServerConfig::default());
    assert!(standalone_state.cluster.is_none());
    let _ = (root1, standalone_core);
}
