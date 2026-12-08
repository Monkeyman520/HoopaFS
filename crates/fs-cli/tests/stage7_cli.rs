use fs_cli::run_cli_args;
use fs_cluster::{
    ClusterNodeConfig, DataPlaneMode, InMemoryFaultTransport, ManualLeaseClock, open_cluster_pool,
};
use fs_core::{DurabilityMode, FilesystemProfile, NodeId, PoolId, PoolReservesConfig, VolumeId};
use fs_server::{ClusterServerRuntime, DaemonState, ServerConfig, build_router};
use fs_storage::MemoryBlobStore;
use serde_json::Value;
use std::net::TcpListener;
use std::sync::Arc;

#[test]
fn t0007_cli_cluster_lease_shard_and_sync_end_to_end() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let clock = Arc::new(ManualLeaseClock::new(1_000_000));
    let transport = Arc::new(InMemoryFaultTransport::new(77));
    let handle = open_cluster_pool(
        ClusterNodeConfig {
            node_id: NodeId(1),
            pool_id: PoolId(1),
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Volatile,
            shard_count: 1,
            voters: vec![NodeId(1)],
            ..Default::default()
        },
        DataPlaneMode::SharedObject {
            inner: Arc::new(MemoryBlobStore::new(PoolReservesConfig::default())),
            cache_cap_bytes: 1024 * 1024,
        },
        transport.clone(),
        clock,
        None,
    )
    .unwrap();
    transport.register_node(NodeId(1), handle.mux.clone());

    let (br_main, root_c) = handle.core.meta().init_volume(VolumeId(1), 0o755, 100).unwrap();
    let br_peer = handle
        .core
        .meta()
        .create_branch(VolumeId(1), "cli-peer".into(), root_c, 200)
        .unwrap();

    let addr = {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().to_string()
    };
    let token = "cli_stage7_tok";
    let cfg = ServerConfig {
        admin_token: token.to_string(),
        bind_addr: addr.clone(),
        ..Default::default()
    };
    let runtime = ClusterServerRuntime::from_handle(NodeId(1), &handle);
    let state = DaemonState::new_with_cluster(handle.core.clone(), &cfg, runtime);
    let listener = rt.block_on(tokio::net::TcpListener::bind(&addr)).unwrap();
    rt.spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });
    let endpoint = format!("http://{addr}");

    let run = |extra: &[&str]| -> Value {
        let mut args = vec!["--json".to_string()];
        for s in extra {
            args.push((*s).to_string());
        }
        let out = run_cli_args(&args).unwrap_or_else(|(c, e)| panic!("cli failed ({c}): {e}"));
        serde_json::from_str(&out).unwrap_or_else(|e| panic!("bad json {out}: {e}"))
    };

    let st = run(&["cluster", "status", "--endpoint", &endpoint, "--token", token]);
    assert_eq!(st["cluster_enabled"], true);

    let assigned = run(&[
        "shard",
        "assign",
        "--volume",
        "1",
        "--shard",
        "0",
        "--endpoint",
        &endpoint,
        "--token",
        token,
    ]);
    assert_eq!(assigned["volume_shards"]["1"], 0);

    let br_str = br_main.0.to_string();
    let acquired = run(&[
        "lease",
        "acquire",
        "--branch",
        &br_str,
        "--holder",
        "5",
        "--ttl-ms",
        "5000",
        "--endpoint",
        &endpoint,
        "--token",
        token,
    ]);
    let lid = acquired["lease_id"].as_u64().unwrap().to_string();
    let tok = acquired["fencing_token"].as_u64().unwrap().to_string();

    let renewed = run(&[
        "lease",
        "renew",
        "--branch",
        &br_str,
        "--lease-id",
        &lid,
        "--fencing-token",
        &tok,
        "--holder",
        "5",
        "--ttl-ms",
        "6000",
        "--endpoint",
        &endpoint,
        "--token",
        token,
    ]);
    assert_eq!(renewed["fencing_token"].as_u64().unwrap().to_string(), tok);

    let revoked = run(&[
        "lease",
        "revoke",
        "--branch",
        &br_str,
        "--lease-id",
        &lid,
        "--fencing-token",
        &tok,
        "--endpoint",
        &endpoint,
        "--token",
        token,
    ]);
    assert_eq!(revoked["revoked"], true);

    let peer_str = br_peer.id.0.to_string();
    let sync_out = run(&[
        "sync",
        "bidirectional",
        "--local-branch",
        &br_str,
        "--remote-branch",
        &peer_str,
        "--conflict-policy",
        "fail-and-stage",
        "--endpoint",
        &endpoint,
        "--token",
        token,
    ]);
    assert!(sync_out.get("state").is_some());

    let auto_cfg = run(&[
        "auto-sync",
        "configure",
        "--local-branch",
        &br_str,
        "--remote-branch",
        &peer_str,
        "--interval-ms",
        "200",
        "--endpoint",
        &endpoint,
        "--token",
        token,
    ]);
    assert_eq!(auto_cfg["configured"], true);

    let triggered = run(&["auto-sync", "trigger", "--endpoint", &endpoint, "--token", token]);
    assert_eq!(triggered["stats"]["cycles_run"], 1);
}
