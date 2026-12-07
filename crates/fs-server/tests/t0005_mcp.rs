use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::post;
use fs_core::{
    CapabilitySet, OverlayCopyUpMode, PortabilityProfile, QuotaConfig, VolumeId,
};
use fs_server::mcp::{JsonRpcResponse, mcp_http_handler, run_mcp_stdio};
use fs_server::{
    CreateManagedWorkspaceReq, CreateOverlayWorkspaceReq, DaemonState, OverlayLowerSpec,
    ServerConfig,
};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use serde_json::{Value, json};
use std::sync::Arc;
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tower::ServiceExt;

fn setup_state(dir: &std::path::Path) -> Arc<DaemonState> {
    let core = Arc::new(
        open_pool(
            StorageBackendKind::Pack {
                path: dir.join("pool"),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 100,
                },
                segment_size_bytes: 0,
            },
            PoolOpenOptions::default(),
        )
        .unwrap(),
    );
    let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let state = DaemonState::new(core, &ServerConfig::default());
    state
        .workspaces
        .create_managed(CreateManagedWorkspaceReq {
            workspace_id: Some(1),
            volume_id: 1,
            branch_id: br.0,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();
    state
}

#[tokio::test]
async fn mcp_stdio_and_streamable_http_share_core_and_enforce_auth() {
    let dir = tempdir().unwrap();
    let state = setup_state(dir.path());
    let tok = state.tokens.issue(
        fs_core::WorkspaceId(1),
        CapabilitySet::read_write(),
        "mcp-agent",
    );
    let principal = state.tokens.authenticate(&tok.secret).unwrap();

    // 1. Test stdio MCP over duplex streams
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let (srv_r, srv_w) = tokio::io::split(server_io);
    let (cli_r, mut cli_w) = tokio::io::split(client_io);

    let srv_task = tokio::spawn(run_mcp_stdio(
        state.clone(),
        principal,
        BufReader::new(srv_r),
        srv_w,
    ));

    let mut lines = BufReader::new(cli_r).lines();

    // initialize + tools/list + write_file + apply_batch
    let req1 = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}});
    let s1 = serde_json::to_string(&req1).unwrap();
    cli_w.write_all(s1.as_bytes()).await.unwrap();
    cli_w.write_all(b"\n").await.unwrap();
    cli_w.flush().await.unwrap();
    let resp1: JsonRpcResponse =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(resp1.result.unwrap()["serverInfo"]["name"], "hoopafs-mcp");

    let req2 = json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}});
    cli_w
        .write_all(format!("{}\n", req2).as_bytes())
        .await
        .unwrap();
    cli_w.flush().await.unwrap();
    let resp2: JsonRpcResponse =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    let tools = resp2.result.unwrap()["tools"].as_array().unwrap().clone();
    assert!(tools.iter().any(|t| t["name"] == "apply_batch"));

    // Write via stdio MCP
    let req3 = json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "write_file", "arguments": { "path": "/hello.txt", "content": "from-stdio" } }
    });
    cli_w
        .write_all(format!("{}\n", req3).as_bytes())
        .await
        .unwrap();
    cli_w.flush().await.unwrap();
    let resp3: JsonRpcResponse =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(resp3.result.unwrap()["isError"], false);

    // Atomic apply_batch failure via stdio MCP leaves zero partial changes (INV-030)
    let req4 = json!({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": { "name": "apply_batch", "arguments": { "ops": [
            { "op": "create_dir", "path": "/bad_dir" },
            { "op": "unlink", "path": "/missing" }
        ] } }
    });
    cli_w
        .write_all(format!("{}\n", req4).as_bytes())
        .await
        .unwrap();
    cli_w.flush().await.unwrap();
    let resp4: JsonRpcResponse =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(resp4.result.unwrap()["isError"], true);

    // Namespace escape attempt via stdio MCP returns EACCES_ESCAPE (INV-012)
    let req5 = json!({
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": { "name": "stat", "arguments": { "path": "/../etc/passwd" } }
    });
    cli_w
        .write_all(format!("{}\n", req5).as_bytes())
        .await
        .unwrap();
    cli_w.flush().await.unwrap();
    let resp5: JsonRpcResponse =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    let r5 = resp5.result.unwrap();
    assert_eq!(r5["isError"], true);
    assert!(r5["content"][0]["text"].as_str().unwrap().contains("EACCES_ESCAPE"));

    drop(lines);
    drop(cli_w);
    srv_task.await.unwrap().unwrap();

    // 2. Test Streamable HTTP MCP reading the file written via stdio (INV-013)
    let app = Router::new()
        .route("/mcp", post(mcp_http_handler))
        .with_state(state.clone());

    let http_req = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header("Authorization", format!("Bearer {}", tok.secret))
        .header("Content-Type", "application/json")
        .body(Body::from(
            json!({
                "jsonrpc": "2.0", "id": 10, "method": "tools/call",
                "params": { "name": "read_file", "arguments": { "path": "/hello.txt" } }
            })
            .to_string(),
        ))
        .unwrap();
    let resp = app.clone().oneshot(http_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let rpc: JsonRpcResponse = serde_json::from_slice(&body_bytes).unwrap();
    let text = rpc.result.unwrap()["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(text.contains("from-stdio"));

    // Snapshot & Overlay workspace via MCP HTTP
    let snap_req = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header("Authorization", format!("Bearer {}", tok.secret))
        .header("Content-Type", "application/json")
        .body(Body::from(
            json!({
                "jsonrpc": "2.0", "id": 11, "method": "tools/call",
                "params": { "name": "create_snapshot", "arguments": { "name": "s1" } }
            })
            .to_string(),
        ))
        .unwrap();
    let snap_resp = app.clone().oneshot(snap_req).await.unwrap();
    let snap_bytes = axum::body::to_bytes(snap_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let snap_rpc: JsonRpcResponse = serde_json::from_slice(&snap_bytes).unwrap();
    let snap_json: Value =
        serde_json::from_str(snap_rpc.result.unwrap()["content"][0]["text"].as_str().unwrap())
            .unwrap();
    let commit_id = snap_json["commit_id"].as_u64().unwrap();

    state
        .workspaces
        .create_overlay(CreateOverlayWorkspaceReq {
            workspace_id: Some(2),
            upper_volume_id: Some(2),
            lower: OverlayLowerSpec::SnapshotCommit {
                volume_id: 1,
                commit_id,
            },
            copy_up_mode: OverlayCopyUpMode::ExtentCopyUp,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();
    let ov_tok = state
        .tokens
        .issue(fs_core::WorkspaceId(2), CapabilitySet::read_write(), "ov-mcp");

    let ov_req = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header("Authorization", format!("Bearer {}", ov_tok.secret))
        .header("Content-Type", "application/json")
        .body(Body::from(
            json!({
                "jsonrpc": "2.0", "id": 12, "method": "tools/call",
                "params": { "name": "read_file", "arguments": { "path": "/hello.txt" } }
            })
            .to_string(),
        ))
        .unwrap();
    let ov_resp = app.clone().oneshot(ov_req).await.unwrap();
    assert_eq!(ov_resp.status(), StatusCode::OK);
    let ov_bytes = axum::body::to_bytes(ov_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let ov_rpc: JsonRpcResponse = serde_json::from_slice(&ov_bytes).unwrap();
    assert!(ov_rpc.result.unwrap()["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("from-stdio"));

    // Revoking token immediately returns 403 Forbidden
    state.tokens.revoke(tok.token_id).unwrap();
    let revoked_req = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header("Authorization", format!("Bearer {}", tok.secret))
        .header("Content-Type", "application/json")
        .body(Body::from(
            json!({"jsonrpc":"2.0","id":13,"method":"ping"}).to_string(),
        ))
        .unwrap();
    let revoked_resp = app.oneshot(revoked_req).await.unwrap();
    assert_eq!(revoked_resp.status(), StatusCode::FORBIDDEN);
}
