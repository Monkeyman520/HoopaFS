use fs_cluster::{
    HttpClusterTransport, InMemoryFaultTransport, LeaseManager, ManualLeaseClock,
    RemoteMetadataBackend, RemoteMetadataServer, cluster_rpc_router,
};
use fs_core::{
    BranchId, CommitOutcome, DurabilityMode, FsError, InodeId, InodeMeta, MetaOp, MetadataStore,
    MutationBounds, MutationPlan, NodeId, OperationId, PoolId, ROOT_INODE_ID, ReadCheck, VolumeId,
    Generation,
};
use fs_storage::{HostDirDevice, RouteDMetadataStore};
use std::sync::Arc;
use tempfile::TempDir;

fn make_create_plan(
    op_id: u64,
    branch_id: BranchId,
    epoch: fs_core::BranchEpoch,
    ino_id: u64,
    name: &str,
) -> MutationPlan {
    let meta = InodeMeta::new_file(InodeId(ino_id), Generation(1), 0o644, 100);
    let checks = vec![ReadCheck::DentryAbsent(ROOT_INODE_ID, name.to_string())];
    let ops = vec![
        MetaOp::PutInode(meta),
        MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: name.to_string(),
            target: InodeId(ino_id),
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
fn t0002_route_d_persists_op_cache_and_leases_across_restart() {
    let dir = TempDir::new().unwrap();
    let pool_id = PoolId(7);
    let plan_op_id = OperationId(777);

    let expected_digest = {
        let dev = Arc::new(HostDirDevice::open(dir.path()).unwrap());
        let store = RouteDMetadataStore::open_with_device(pool_id, dev, DurabilityMode::Durable, 4).unwrap();
        let (branch_id, _) = store.init_volume(VolumeId(1), 0o755, 10).unwrap();
        let b = store.get_branch(branch_id).unwrap().unwrap();
        let plan = make_create_plan(plan_op_id.0, branch_id, b.epoch, 200, "hello.txt");
        let digest = plan.payload_digest;
        let out = store.apply_plan(plan).unwrap();
        assert!(matches!(out, CommitOutcome::Committed { .. }));
        store.force_checkpoint().unwrap();
        digest
    };

    // Reopen from checkpoint + WAL
    let dev2 = Arc::new(HostDirDevice::open(dir.path()).unwrap());
    let reopened = RouteDMetadataStore::open_with_device(pool_id, dev2, DurabilityMode::Durable, 4).unwrap();
    let resolved = reopened.lookup_operation(plan_op_id, expected_digest).unwrap();
    assert!(matches!(resolved, Some(CommitOutcome::Committed { .. })));

    let err = reopened
        .lookup_operation(plan_op_id, [9u8; 32])
        .unwrap_err();
    assert!(matches!(err, FsError::OperationDigestMismatch(_)));
}

#[test]
fn t0002_remote_metadata_lease_fencing_bounds_and_unknown_recovery() {
    let dir = TempDir::new().unwrap();
    let dev = Arc::new(HostDirDevice::open(dir.path()).unwrap());
    let store = Arc::new(
        RouteDMetadataStore::open_with_device(PoolId(1), dev, DurabilityMode::Durable, 16).unwrap(),
    );
    let clock = Arc::new(ManualLeaseClock::new(1_000_000_000));
    let leases = Arc::new(LeaseManager::new(clock.clone()));
    let bounds = MutationBounds {
        max_ops: 4,
        max_bytes: 16 * 1024,
        max_duration_ms: 5000,
    };
    let server = Arc::new(RemoteMetadataServer::new(
        Arc::clone(&store),
        Arc::clone(&leases),
        bounds,
    ));

    let transport = Arc::new(InMemoryFaultTransport::new(42));
    let server_node = NodeId(10);
    transport.register_node(server_node, server);

    let client_a = RemoteMetadataBackend::new(NodeId(1), server_node, PoolId(1), transport.clone())
        .with_bounds(bounds)
        .with_lease_ttl_ms(200);
    let client_b = RemoteMetadataBackend::new(NodeId(2), server_node, PoolId(1), transport.clone())
        .with_bounds(bounds)
        .with_lease_ttl_ms(200);

    let (branch_id, _) = client_a.init_volume(VolumeId(1), 0o755, 100).unwrap();
    let branch_meta = client_a.get_branch(branch_id).unwrap().unwrap();

    // Client A acquires lease and caches dirty state
    let grant_a = client_a.acquire_branch_lease(branch_id).unwrap();
    client_a.record_dirty_key(branch_id, "unsaved-buffer");
    assert_eq!(client_a.dirty_key_count(branch_id), 1);

    // Dropped response ack triggers Unknown -> resolved deterministically via lookup_operation (INV-024)
    transport.drop_next_responses_from(server_node, 1);
    let plan1 = make_create_plan(9001, branch_id, branch_meta.epoch, 300, "a.txt");
    let out1 = client_a.apply_plan(plan1.clone()).unwrap();
    assert!(matches!(out1, CommitOutcome::Committed { .. }));
    assert!(client_a.lookup_dentry(branch_id, ROOT_INODE_ID, "a.txt").unwrap().is_some());

    // Advance clock past TTL -> Client B takes over lease with higher FencingToken
    clock.advance_ms(250);
    let grant_b = client_b.acquire_branch_lease(branch_id).unwrap();
    assert!(grant_b.fencing_token > grant_a.fencing_token);

    // Client A using stale lease fails closed with StaleLease and purges dirty cache (INV-029)
    let plan_stale = make_create_plan(9002, branch_id, branch_meta.epoch, 301, "stale.txt");
    let err = client_a.apply_plan(plan_stale).unwrap_err();
    assert!(matches!(err, FsError::StaleLease { .. }));
    assert_eq!(client_a.dirty_key_count(branch_id), 0);
    assert!(client_a.lookup_dentry(branch_id, ROOT_INODE_ID, "stale.txt").unwrap().is_none());

    // Oversized MutationPlan is rejected before hitting storage
    let oversized = MutationPlan {
        op_id: OperationId(9003),
        payload_digest: [0; 32],
        branch_id,
        expected_epoch: branch_meta.epoch,
        durability: DurabilityMode::Durable,
        checks: vec![],
        ops: vec![
            MetaOp::DeleteDentry { parent: ROOT_INODE_ID, name: "1".into() },
            MetaOp::DeleteDentry { parent: ROOT_INODE_ID, name: "2".into() },
            MetaOp::DeleteDentry { parent: ROOT_INODE_ID, name: "3".into() },
            MetaOp::DeleteDentry { parent: ROOT_INODE_ID, name: "4".into() },
            MetaOp::DeleteDentry { parent: ROOT_INODE_ID, name: "5".into() },
        ],
    };
    assert!(matches!(
        client_b.apply_plan(oversized),
        Err(FsError::InvalidArgument(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t0002_http_loopback_cluster_transport_and_binary_frames() {
    let dir = TempDir::new().unwrap();
    let dev = Arc::new(HostDirDevice::open(dir.path()).unwrap());
    let store = Arc::new(
        RouteDMetadataStore::open_with_device(PoolId(9), dev, DurabilityMode::Durable, 8).unwrap(),
    );
    let leases = Arc::new(LeaseManager::default());
    let server = Arc::new(RemoteMetadataServer::new(
        store,
        leases,
        MutationBounds::default(),
    ));

    let app = cluster_rpc_router(server);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let url = format!("http://{addr}");
    for use_frames in [false, true] {
        let http = Arc::new(HttpClusterTransport::new().with_binary_frames(use_frames));
        http.register_peer(NodeId(1), &url);
        let client = RemoteMetadataBackend::new(NodeId(99), NodeId(1), PoolId(9), http);

        let vol = VolumeId(if use_frames { 2 } else { 1 });
        let (branch_id, _) = client.init_volume(vol, 0o755, 100).unwrap();
        let b = client.get_branch(branch_id).unwrap().unwrap();
        let plan = make_create_plan(
            if use_frames { 200 } else { 100 },
            branch_id,
            b.epoch,
            if use_frames { 501 } else { 500 },
            "http_file.txt",
        );
        let out = tokio::task::spawn_blocking(move || {
            let res = client.apply_plan(plan)?;
            let found = client.lookup_dentry(branch_id, ROOT_INODE_ID, "http_file.txt")?;
            Ok::<_, FsError>((res, found))
        })
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(out.0, CommitOutcome::Committed { .. }));
        assert!(out.1.is_some());
    }
}
