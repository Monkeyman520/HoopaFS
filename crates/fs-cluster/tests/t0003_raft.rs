use fs_cluster::{
    ClusterTransport, InMemoryFaultTransport, InMemoryRaftStorage, LeaseManager, ManualLeaseClock,
    RaftClusterHarness, RaftConfig, RaftMetadataGroup, RemoteMetadataBackend, Role,
};
use fs_core::{
    BranchId, CommitOutcome, DurabilityMode, FsError, Generation, InodeId, InodeMeta, MetaOp,
    MetadataStore, MutationPlan, NodeId, OperationId, PoolId, ROOT_INODE_ID, ReadCheck,
    ReadConsistency, ShardId, VolumeId,
};
use fs_storage::{MemoryDurabilityDevice, RouteDMetadataStore, RouteDWalOp};
use std::sync::Arc;

fn build_raft_cluster(
    node_ids: &[u64],
    snapshot_interval: u64,
    transport: Arc<InMemoryFaultTransport>,
    clock: Arc<ManualLeaseClock>,
) -> RaftClusterHarness {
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
        harness.add_node(group);
    }
    harness
}

fn make_plan(op_id: u64, branch_id: BranchId, epoch: fs_core::BranchEpoch, ino: u64, name: &str) -> MutationPlan {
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
fn t0003_raft_election_safety_prevote_and_single_step_membership() {
    let transport = Arc::new(InMemoryFaultTransport::new(1));
    let clock = Arc::new(ManualLeaseClock::new(1_000_000_000));
    let mut harness = build_raft_cluster(&[1, 2, 3], 64, transport.clone(), clock);

    let leader = harness.elect_leader(40).expect("leader must be elected");
    let term1 = leader.current_term();
    assert_eq!(harness.leaders_in_term(term1).len(), 1);

    // Propose volume init and replicate
    let out = harness
        .propose_wal_op(
            leader.node_id(),
            RouteDWalOp::InitVolume {
                volume_id: VolumeId(1),
                root_mode: 0o755,
                now_ns: 100,
            },
        )
        .unwrap();
    assert!(matches!(out, fs_storage::RouteDApplyOutput::InitVolume { .. }));
    harness.step_ticks(3);
    let h1 = harness.nodes[&NodeId(1)].state_hash();
    assert_eq!(h1, harness.nodes[&NodeId(2)].state_hash());
    assert_eq!(h1, harness.nodes[&NodeId(3)].state_hash());

    // Isolate follower node 3: PreVote rejects its elevation and majority {1,2} stays healthy
    let minority_term_before = harness.nodes[&NodeId(3)].current_term();
    transport.isolate_node(NodeId(3));
    harness.step_ticks(30);
    // Node 3 stays PreCandidate and NEVER increments term while isolated
    assert_eq!(harness.nodes[&NodeId(3)].role(), Role::PreCandidate);
    assert_eq!(harness.nodes[&NodeId(3)].current_term(), minority_term_before);

    // Heal partition -> cluster remains on same term without election storm
    transport.heal_all();
    harness.step_ticks(6);
    assert_eq!(harness.nodes[&NodeId(3)].role(), Role::Follower);
    assert_eq!(leader.current_term(), term1);

    // Single-step AddNode(4) + RemoveNode(3)
    let dev4 = Arc::new(MemoryDurabilityDevice::new());
    let meta4 = Arc::new(
        RouteDMetadataStore::open_with_device(PoolId(1), dev4, DurabilityMode::Durable, 16).unwrap(),
    );
    let mut cfg4 = RaftConfig::new(NodeId(4), ShardId(0));
    cfg4.snapshot_interval_entries = 64;
    let group4 = Arc::new(
        RaftMetadataGroup::open(
            cfg4,
            vec![NodeId(1), NodeId(2), NodeId(3)],
            Arc::new(InMemoryRaftStorage::new()),
            meta4,
            Arc::new(LeaseManager::new(Arc::new(ManualLeaseClock::new(1_000_000_000)))),
            transport.clone(),
        )
        .unwrap(),
    );
    transport.register_node(NodeId(4), group4.clone());
    harness.add_node(group4);

    harness.add_voter(leader.node_id(), NodeId(4)).unwrap();
    harness.step_ticks(5);
    assert!(harness.nodes[&NodeId(4)].voters().contains(&NodeId(4)));
    assert_eq!(harness.nodes[&NodeId(4)].state_hash(), leader.state_hash());

    harness.remove_voter(leader.node_id(), NodeId(3)).unwrap();
    harness.step_ticks(5);
    assert!(!leader.voters().contains(&NodeId(3)));
    assert_eq!(harness.read_index(leader.node_id()).unwrap(), leader.commit_index());
}

#[test]
fn t0003_raft_install_snapshot_and_unknown_idempotency_across_failover() {
    let transport = Arc::new(InMemoryFaultTransport::new(7));
    let clock = Arc::new(ManualLeaseClock::new(1_000_000_000));
    // Compact log every 5 entries so InstallSnapshot is exercised
    let harness = build_raft_cluster(&[1, 2, 3], 5, transport.clone(), clock);

    let leader1 = harness.elect_leader(40).unwrap();
    let leader1_id = leader1.node_id();
    let other_ids: Vec<NodeId> = [1, 2, 3]
        .into_iter()
        .map(NodeId)
        .filter(|id| *id != leader1_id)
        .collect();
    let lagging_id = other_ids[1];

    // Disconnect lagging follower before proposing entries past compaction threshold
    transport.isolate_node(lagging_id);

    let client = RemoteMetadataBackend::new(NodeId(99), leader1_id, PoolId(1), transport.clone());
    let (branch_id, _) = client.init_volume(VolumeId(1), 0o755, 10).unwrap();
    let b = client.get_branch(branch_id).unwrap().unwrap();
    let grant1 = client.acquire_branch_lease(branch_id).unwrap();

    for i in 0..8u64 {
        let plan = make_plan(100 + i, branch_id, b.epoch, 200 + i, &format!("f_{i}.txt"));
        let out = client.apply_plan(plan).unwrap();
        assert!(matches!(out, CommitOutcome::Committed { .. }));
    }

    // Submit operation 999 with dropped response -> UnknownOutcome -> failover to new leader!
    let plan_unknown = make_plan(999, branch_id, b.epoch, 500, "unknown_survives.txt");
    let unknown_digest = plan_unknown.payload_digest;
    transport.drop_next_responses_from(leader1_id, 1);
    // Direct send_rpc sees UnknownOutcome, while RemoteMetadataBackend resolves via lookup_operation;
    // here we test BOTH: first verify leader1 fails over BEFORE client recovers!
    let err_or_ok = transport.send_rpc(
        NodeId(99),
        leader1_id,
        fs_cluster::ClusterRpcRequest::MetaMutate {
            shard_id: Some(ShardId(0)),
            lease: Some(fs_core::LeaseGuard {
                lease_id: grant1.lease_id,
                fencing_token: grant1.fencing_token,
            }),
            op: fs_cluster::MetaMutateOp::ApplyPlan(plan_unknown.clone()),
        },
    );
    assert!(matches!(err_or_ok, Err(FsError::UnknownOutcome(_))));

    // Crash/isolate leader1 and heal lagging_id -> remaining nodes {other_ids[0], lagging_id} elect a new leader!
    transport.heal_all();
    transport.isolate_node(leader1_id);
    harness.step_ticks(35);
    let leader2 = harness
        .nodes
        .values()
        .find(|n| n.node_id() != leader1_id && n.role() == Role::Leader)
        .expect("new leader must be elected among survivors")
        .clone();
    assert!(leader2.current_term() > leader1.current_term());

    // Step ticks so lagging_id catches up via Route D InstallSnapshot
    harness.step_ticks(10);
    assert_eq!(
        harness.nodes[&lagging_id].state_hash(),
        leader2.state_hash()
    );

    // Client queries new leader with OperationId(999) -> resolves Committed without re-applying! (INV-024)
    let client2 = RemoteMetadataBackend::new(NodeId(99), leader2.node_id(), PoolId(1), transport.clone());
    let resolved = client2
        .lookup_operation(OperationId(999), unknown_digest)
        .unwrap();
    assert!(matches!(resolved, Some(CommitOutcome::Committed { .. })));

    // Client acquiring lease on new leader gets higher-term FencingToken, fencing old grant1 (INV-029)
    let grant2 = client2.acquire_branch_lease(branch_id).unwrap();
    assert!(grant2.fencing_token > grant1.fencing_token);
    let old_client = RemoteMetadataBackend::new(NodeId(88), leader2.node_id(), PoolId(1), transport);
    old_client.inject_stale_lease(grant1);
    let stale_plan = make_plan(1000, branch_id, b.epoch, 501, "fenced.txt");
    assert!(matches!(
        old_client.apply_plan(stale_plan),
        Err(FsError::StaleLease { .. })
    ));
    let _ = ReadConsistency::Linearizable;
}
