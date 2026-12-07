use axum::body::Body;
use axum::http::{Request, StatusCode};
use fs_core::CapabilitySet;
use fs_server::{DaemonState, ServerConfig, build_router};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use serde_json::{Value, json};
use std::sync::Arc;
use tempfile::tempdir;
use tower::ServiceExt;

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn http_data_control_plane_overlay_and_mcp_coherence() {
    let dir = tempdir().unwrap();
    let core = Arc::new(
        open_pool(
            StorageBackendKind::Pack {
                path: dir.path().join("pool"),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 100,
                },
                segment_size_bytes: 0,
            },
            PoolOpenOptions::default(),
        )
        .unwrap(),
    );
    let cfg = ServerConfig {
        max_blocking_ops: 16,
        admin_token: "admin-secret".into(),
        bind_addr: "127.0.0.1:0".into(),
    };
    let state = DaemonState::new(core, &cfg);
    let app = build_router(state);

    // 1. Admin auth enforcement
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/health")
                .header("Authorization", "Bearer admin-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    // 2. Init volume, create workspace, issue token via HTTP control plane
    let vol_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/volumes")
                .header("Authorization", "Bearer admin-secret")
                .header("Content-Type", "application/json")
                .body(Body::from(json!({"volume_id": 1}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(vol_resp.status(), StatusCode::CREATED);
    let vol_json = json_body(vol_resp).await;
    let br_id = vol_json["branch_id"].as_u64().unwrap();

    let ws_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/workspaces")
                .header("Authorization", "Bearer admin-secret")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"workspace_id": 1, "volume_id": 1, "branch_id": br_id}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ws_resp.status(), StatusCode::CREATED);

    let tok_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/tokens")
                .header("Authorization", "Bearer admin-secret")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "workspace_id": 1,
                        "capabilities": CapabilitySet::read_write(),
                        "caller_identity": "http-user"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tok_resp.status(), StatusCode::CREATED);
    let tok_json = json_body(tok_resp).await;
    let token_id = tok_json["token_id"].as_u64().unwrap();
    let bearer = tok_json["token"].as_str().unwrap().to_string();

    // 3. Write via HTTP PUT, read back via Streamable HTTP MCP (INV-013)
    let put_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/fs/file?path=/via_http.txt")
                .header("Authorization", format!("Bearer {}", bearer))
                .body(Body::from("hello-http-mcp"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    let mcp_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {}", bearer))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": { "name": "read_file", "arguments": { "path": "/via_http.txt" } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mcp_resp.status(), StatusCode::OK);
    let mcp_json = json_body(mcp_resp).await;
    assert!(mcp_json["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("hello-http-mcp"));

    // 4. Control-plane FUSE mount on Windows host returns 501 ENOTSUP (zero silent downgrade)
    #[cfg(not(target_os = "linux"))]
    {
        let fuse_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/admin/fuse/mounts")
                    .header("Authorization", "Bearer admin-secret")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({
                            "workspace_id": 1,
                            "mountpoint": dir.path().join("mnt")
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(fuse_resp.status(), StatusCode::NOT_IMPLEMENTED);
    }

    // 5. Revoke token and verify immediate rejection
    let rev_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/v1/admin/tokens/{}", token_id))
                .header("Authorization", "Bearer admin-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rev_resp.status(), StatusCode::OK);

    let denied = app
        .oneshot(
            Request::builder()
                .uri("/v1/fs/file?path=/via_http.txt")
                .header("Authorization", format!("Bearer {}", bearer))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
}
