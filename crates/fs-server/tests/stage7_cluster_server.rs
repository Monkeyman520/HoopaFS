use fs_core::FsError;
use fs_cluster::{
    ClusterNodeConfig, DataPlaneMode, HttpClusterTransport, ManualLeaseClock, RaftClusterHarness,
    open_cluster_pool,
};
use fs_core::{
    CapabilitySet, DurabilityMode, FilesystemProfile, NodeId, PoolId, PoolReservesConfig,
    ReadConsistency, QuotaConfig, VolumeId, WorkspaceId,
};
use fs_server::{ClusterServerRuntime, DaemonState, ServerConfig, build_router};
use fs_storage::MemoryBlobStore;
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

fn free_addr() -> String {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

fn http_req(
    method: &str,
    base_url: &str,
    path: &str,
    token: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let hp = base_url.strip_prefix("http://").unwrap();
    let mut stream = TcpStream::connect(hp).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let bytes = body
        .as_ref()
        .map(|v| serde_json::to_vec(v).unwrap())
        .unwrap_or_default();
    let head = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {hp}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            bytes.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {hp}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
        )
    };
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(&bytes).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let marker = b"\r\n\r\n";
    let pos = raw.windows(4).position(|w| w == marker).unwrap();
    let hdr = std::str::from_utf8(&raw[..pos]).unwrap();
    let status: u16 = hdr
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let val = serde_json::from_slice(&raw[pos + 4..]).unwrap_or(Value::Null);
    (status, val)
}

#[test]
fn t0007_multi_node_loopback_http_cluster_shards_leases_mcp_and_sync() {
    // Validate INV-025 fail-closed: DurableStorage + volatile MemoryBlobStore must reject upfront.
    assert!(matches!(
        open_cluster_pool(
            ClusterNodeConfig {
                profile: FilesystemProfile::DurableStorage,
                ..Default::default()
            },
            DataPlaneMode::SharedObject {
                inner: Arc::new(MemoryBlobStore::new(PoolReservesConfig::default())),
                cache_cap_bytes: 1024,
            },
            Arc::new(HttpClusterTransport::new()),
            Arc::new(ManualLeaseClock::new(1)),
            None,
        ),
        Err(FsError::CapabilityUnsupported(_))
    ));
    let rt = tokio::runtime::Runtime::new().unwrap();
    let clock = Arc::new(ManualLeaseClock::new(100_000));
    let transport = Arc::new(HttpClusterTransport::new().with_binary_frames(false));

    let a1 = free_addr();
    let a2 = free_addr();
    let a3 = free_addr();
    let u1 = format!("http://{a1}");
    let u2 = format!("http://{a2}");
    let u3 = format!("http://{a3}");
    transport.register_peer(NodeId(1), &u1);
    transport.register_peer(NodeId(2), &u2);
    transport.register_peer(NodeId(3), &u3);

    let voters = vec![NodeId(1), NodeId(2), NodeId(3)];
    let mut handles = Vec::new();
    let mut harness = RaftClusterHarness::new();

    for nid in 1..=3u64 {
        let h = open_cluster_pool(
            ClusterNodeConfig {
                node_id: NodeId(nid),
                pool_id: PoolId(1),
                profile: FilesystemProfile::EphemeralAgent,
                durability: DurabilityMode::Volatile,
                shard_count: 1,
                voters: voters.clone(),
                read_consistency: ReadConsistency::Linearizable,
                ..Default::default()
            },
            DataPlaneMode::SharedObject {
                inner: Arc::new(MemoryBlobStore::new(PoolReservesConfig::default())),
                cache_cap_bytes: 1024 * 1024,
            },
            transport.clone(),
            clock.clone(),
            None,
        )
        .unwrap();
        harness.add_node(h.groups[0].clone());
        handles.push(h);
    }

    let admin_tok = "cluster_admin_tok";
    let addrs = [&a1, &a2, &a3];
    for (idx, h) in handles.iter().enumerate() {
        let cfg = ServerConfig {
            admin_token: admin_tok.to_string(),
            bind_addr: addrs[idx].to_string(),
            ..Default::default()
        };
        let runtime = ClusterServerRuntime::from_handle(NodeId(idx as u64 + 1), h);
        let st = DaemonState::new_with_cluster(h.core.clone(), &cfg, runtime);
        let router = build_router(st);
        let listener = rt.block_on(tokio::net::TcpListener::bind(addrs[idx])).unwrap();
        rt.spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
    }

    // Elect Raft leader over real TCP HTTP /internal/cluster/rpc.
    let leader = harness.elect_leader(40).expect("loopback HTTP cluster must elect leader");
    let leader_url = match leader.node_id().0 {
        1 => &u1,
        2 => &u2,
        _ => &u3,
    };

    // Query /v1/cluster/status + /v1/cluster/shards + assign volume 7 -> shard 0.
    let (st_code, st_val) = http_req("GET", leader_url, "/v1/cluster/status", admin_tok, None);
    assert_eq!(st_code, 200);
    assert_eq!(st_val["cluster_enabled"], json!(true));

    let (sh_code, _sh_val) = http_req(
        "POST",
        leader_url,
        "/v1/cluster/shards/assign",
        admin_tok,
        Some(json!({ "volume_id": 7, "shard_id": 0 })),
    );
    assert_eq!(sh_code, 200);

    // Init volume via cluster core and acquire + renew + revoke lease over HTTP.
    let leader_idx = leader.node_id().0 as usize - 1;
    let (br_main, root_c) = handles[leader_idx].core.meta().init_volume(VolumeId(1), 0o755, 100).unwrap();
    let (l_code, l_val) = http_req(
        "POST",
        leader_url,
        "/v1/cluster/leases/acquire",
        admin_tok,
        Some(json!({ "branch_id": br_main.0, "holder_node_id": 42, "ttl_ms": 5000 })),
    );
    assert_eq!(l_code, 200, "lease acquire failed: {l_val}");
    let lid = l_val["lease_id"].as_u64().unwrap();
    let ftok = l_val["fencing_token"].as_u64().unwrap();

    // Competing holder before expiry/revoke fails closed.
    let (c_code, _) = http_req(
        "POST",
        leader_url,
        "/v1/cluster/leases/acquire",
        admin_tok,
        Some(json!({ "branch_id": br_main.0, "holder_node_id": 99, "ttl_ms": 5000 })),
    );
    assert_eq!(c_code, 409);

    let (rev_code, _) = http_req(
        "POST",
        leader_url,
        "/v1/cluster/leases/revoke",
        admin_tok,
        Some(json!({ "branch_id": br_main.0, "lease_id": lid, "fencing_token": ftok })),
    );
    assert_eq!(rev_code, 200);

    // Create secondary branch on same cluster and exercise bidirectional sync over HTTP.
    // Create secondary branch on same cluster via replicated router and exercise bidirectional sync.
    let br_peer = handles[leader_idx]
        .core
        .meta()
        .create_branch(VolumeId(1), "peer-branch".into(), root_c, 200)
        .unwrap();
    let (bs_code, bs_val) = http_req(
        "POST",
        leader_url,
        "/v1/sync/bidirectional",
        admin_tok,
        Some(json!({
            "local_branch": br_main.0,
            "remote_branch": br_peer.id.0,
            "conflict_policy": "fail_and_stage",
            "device_id": "http-node"
        })),
    );
    assert_eq!(bs_code, 200, "bidirectional sync failed: {bs_val}");

    // Verify MCP RBAC (`VersionAdmin` required on cluster_lease_acquire, INV-021).
    let (v_code, v_res) = http_req(
        "POST",
        leader_url,
        "/v1/admin/volumes",
        admin_tok,
        Some(json!({ "volume_id": 9 })),
    );
    assert!(matches!(v_code, 200 | 201), "admin volume init ({v_code}): {v_res}");
    let ws_branch = v_res["branch_id"].as_u64().unwrap();

    let (ws_code, _) = http_req(
        "POST",
        leader_url,
        "/v1/admin/workspaces",
        admin_tok,
        Some(json!({
            "workspace_id": 100,
            "volume_id": 9,
            "branch_id": ws_branch,
            "capabilities": CapabilitySet::read_write(),
            "quota": QuotaConfig::default()
        })),
    );
    assert!(matches!(ws_code, 200 | 201));
    let _ = WorkspaceId(100);

    let (t_ro_code, t_ro_val) = http_req(
        "POST",
        leader_url,
        "/v1/admin/tokens",
        admin_tok,
        Some(json!({ "workspace_id": 100, "capabilities": CapabilitySet::read_only(), "caller_identity": "ro-client", "ttl_secs": 3600 })),
    );
    assert!(matches!(t_ro_code, 200 | 201));
    let ro_tok = t_ro_val["token"].as_str().unwrap();

    let (m_code, m_val) = http_req(
        "POST",
        leader_url,
        "/mcp",
        ro_tok,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "cluster_lease_acquire",
                "arguments": { "branch_id": br_main.0 }
            }
        })),
    );
    assert_eq!(m_code, 200);
    assert_eq!(m_val["result"]["isError"], json!(true));
}
