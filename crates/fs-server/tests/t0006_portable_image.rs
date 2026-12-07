use axum::body::Body;
use axum::http::{Request, StatusCode};
use fs_core::CapabilitySet;
use fs_image::{ExportOptions, export_directory};
use fs_server::{DaemonState, ServerConfig, build_router};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use serde_json::{Value, json};
use std::fs;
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
async fn daemon_serves_portable_ro_lazy_mount_and_writable_overlay_across_http_and_mcp() {
    let dir = tempdir().unwrap();
    let src_dir = dir.path().join("src_tree");
    fs::create_dir_all(src_dir.join("sub")).unwrap();
    let mut big_payload = vec![b'A'; 128 * 1024];
    big_payload[70 * 1024] = b'Z';
    fs::write(src_dir.join("big.bin"), &big_payload).unwrap();
    fs::write(src_dir.join("sub/note.txt"), b"from-pfs").unwrap();

    let pfs_path = dir.path().join("work.pfs");
    export_directory(&src_dir, &pfs_path, &ExportOptions::default()).unwrap();

    let core = Arc::new(
        open_pool(
            StorageBackendKind::Pack {
                path: dir.path().join("pool"),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 64,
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

    // 1. Mount read-only .pfs Lazy Mount workspace via POST /v1/admin/portable-mounts
    let ro_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/portable-mounts")
                .header("Authorization", "Bearer admin-secret")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "workspace_id": 501,
                        "path": pfs_path,
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ro_resp.status(), StatusCode::CREATED);

    // Issue token requesting read_write -> must be clamped to read_only on RO portable mount
    let ro_tok_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/tokens")
                .header("Authorization", "Bearer admin-secret")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "workspace_id": 501,
                        "capabilities": CapabilitySet::read_write(),
                        "caller_identity": "ro-client",
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ro_tok_resp.status(), StatusCode::CREATED);
    let ro_token = json_body(ro_tok_resp).await["token"]
        .as_str()
        .unwrap()
        .to_string();

    // HTTP read succeeds on RO .pfs mount
    let get_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/fs/file?path=/sub/note.txt")
                .header("Authorization", format!("Bearer {ro_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let got_bytes = axum::body::to_bytes(get_resp.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(got_bytes.as_ref(), b"from-pfs");

    // HTTP & MCP writes on RO .pfs mount are rejected (PermissionDenied -> FORBIDDEN / MCP error)
    let put_ro = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/fs/file?path=/sub/note.txt")
                .header("Authorization", format!("Bearer {ro_token}"))
                .body(Body::from("hacked"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_ro.status(), StatusCode::FORBIDDEN);

    let mcp_ro_write = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {ro_token}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "write_file",
                            "arguments": { "path": "/new.txt", "content": "nope" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mcp_ro_write.status(), StatusCode::OK);
    let mcp_ro_json = json_body(mcp_ro_write).await;
    assert_eq!(mcp_ro_json["result"]["isError"], true);

    // 2. Mount PortableImage + Writable Overlay via POST /v1/admin/overlays
    let ov_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/overlays")
                .header("Authorization", "Bearer admin-secret")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "workspace_id": 502,
                        "lower": {
                            "kind": "portable_image",
                            "path": pfs_path,
                        },
                        "portable": true,
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ov_resp.status(), StatusCode::CREATED);

    let ov_tok_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/tokens")
                .header("Authorization", "Bearer admin-secret")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "workspace_id": 502,
                        "caller_identity": "rw-overlay",
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let ov_token = json_body(ov_tok_resp).await["token"]
        .as_str()
        .unwrap()
        .to_string();

    // Snapshot initial overlay state, perform Extent Copy-up patch via MCP, observe via HTTP, then rollback
    let snap_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/version/snapshots")
                .header("Authorization", format!("Bearer {ov_token}"))
                .header("Content-Type", "application/json")
                .body(Body::from(json!({"name": "base", "durable": true}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(snap_resp.status(), StatusCode::CREATED);
    let base_commit = json_body(snap_resp).await["commit_id"].as_u64().unwrap();

    let mcp_patch = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {ov_token}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "apply_batch",
                            "arguments": {
                                "ops": [
                                    { "op": "patch_range", "path": "/big.bin", "offset": 4096, "content": "PATCH" }
                                ]
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mcp_patch.status(), StatusCode::OK);
    let mcp_patch_json = json_body(mcp_patch).await;
    assert_ne!(mcp_patch_json["result"]["isError"], true);

    let http_big = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/fs/file?path=/big.bin")
                .header("Authorization", format!("Bearer {ov_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http_big.status(), StatusCode::OK);
    let patched = axum::body::to_bytes(http_big.into_body(), 256 * 1024)
        .await
        .unwrap();
    assert_eq!(&patched[4096..4101], b"PATCH");
    assert_eq!(patched[70 * 1024], b'Z');

    // Rollback to base snapshot via HTTP -> original lower byte restored
    let rb_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/version/rollback")
                .header("Authorization", format!("Bearer {ov_token}"))
                .header("Content-Type", "application/json")
                .body(Body::from(json!({"target_commit": base_commit}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rb_resp.status(), StatusCode::OK);

    let http_after_rb = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/fs/file?path=/big.bin")
                .header("Authorization", format!("Bearer {ov_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let restored = axum::body::to_bytes(http_after_rb.into_body(), 256 * 1024)
        .await
        .unwrap();
    assert_eq!(&restored[4096..4101], b"AAAAA");
}
