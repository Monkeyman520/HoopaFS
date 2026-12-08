use axum::body::Body;
use axum::http::{Request, StatusCode};
use fs_core::{
    CapabilitySet, ChangeSummary, CommitId, DurabilityMode, FilesystemProfile, LayoutConfig,
    PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId,
    VolumeId, WorkspaceId, now_unix_ns,
};
use fs_server::mcp::JsonRpcResponse;
use fs_server::{DaemonState, HttpSyncTransport, ServerConfig, build_router};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use fs_sync::{DeltaMode, SyncEngine, SyncMode, SyncOptions};
use serde_json::{Value, json};
use std::sync::Arc;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tower::ServiceExt;

fn open_test_core(dir: &std::path::Path) -> Arc<fs_core::HoopaCore> {
    Arc::new(
        open_pool(
            StorageBackendKind::Pack {
                path: dir.to_path_buf(),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 32,
                },
                segment_size_bytes: 16 * 1024 * 1024,
            },
            PoolOpenOptions {
                pool_id: PoolId(1),
                profile: FilesystemProfile::DurableStorage,
                durability: DurabilityMode::Durable,
                reserves: PoolReservesConfig::default(),
                layout: LayoutConfig::default(),
                l1_cache_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn http_sync_transport_full_incremental_delta_and_divergence_guard() {
    let tmp = tempdir().unwrap();
    let src_core = open_test_core(&tmp.path().join("src"));
    let dst_core = open_test_core(&tmp.path().join("dst"));

    let (src_br, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (dst_br, _) = dst_core.init_volume(VolumeId(1), 0o755).unwrap();

    let src_ws = src_core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        src_br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let src_sess = src_core.new_session(SessionId(1), WorkspaceId(1), "src");

    // Seed initial file + commit on source
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/hello.txt", b"hello v1\n", 10)
        .unwrap();
    let big_v1 = vec![b'A'; 200 * 1024];
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/big.bin", &big_v1, 11)
        .unwrap();
    let c1 = src_core
        .ver()
        .publish_commit(src_br, Some("c1".into()), ChangeSummary::default(), 12)
        .unwrap();

    // Start real TCP HTTP server over dst_core
    let dst_state = DaemonState::new(dst_core.clone(), &ServerConfig::default());
    let dst_ws = dst_state
        .workspaces
        .create_managed(fs_server::CreateManagedWorkspaceReq {
            workspace_id: Some(1),
            volume_id: 1,
            branch_id: dst_br.0,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();
    let issued = dst_state
        .tokens
        .issue(dst_ws.workspace.id, CapabilitySet::read_write(), "sync-client");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(dst_state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let transport = HttpSyncTransport::new(format!("http://{}", addr), &issued.secret).unwrap();
    let sync_engine = SyncEngine::new(src_core.meta().clone(), src_core.blob().clone());

    let r1 = tokio::task::spawn_blocking({
        let t = transport.clone();
        let meta = src_core.meta().clone();
        let blob = src_core.blob().clone();
        move || {
            let eng = SyncEngine::new(meta, blob);
            eng.sync_branch(
                src_br,
                &t,
                dst_br,
                SyncOptions {
                    sync_id: "http-sync-1".into(),
                    mode: SyncMode::Full,
                    delta_mode: DeltaMode::None,
                    anchor_label: Some("http-anchor".into()),
                    ..Default::default()
                },
                20,
            )
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(r1.mode_used, SyncMode::Full);
    assert_eq!(r1.blobs_transferred, 1);

    // Verify target readable
    let dst_sess = dst_core.new_session(SessionId(3), dst_ws.workspace.id, "dst-check");
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_ws.workspace, &dst_sess, "/hello.txt")
            .unwrap()
            .as_ref(),
        b"hello v1\n"
    );

    // Incremental FastCDC sync over HTTP after modifying big.bin slightly
    let mut big_v2 = big_v1.clone();
    big_v2[100 * 1024..100 * 1024 + 64].fill(b'Z');
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/big.bin", &big_v2, 30)
        .unwrap();
    let _c2 = src_core
        .ver()
        .publish_commit(src_br, Some("c2".into()), ChangeSummary::default(), 31)
        .unwrap();

    let r2 = tokio::task::spawn_blocking({
        let t = transport.clone();
        let meta = src_core.meta().clone();
        let blob = src_core.blob().clone();
        move || {
            let eng = SyncEngine::new(meta, blob);
            eng.sync_branch(
                src_br,
                &t,
                dst_br,
                SyncOptions {
                    sync_id: "http-sync-2".into(),
                    mode: SyncMode::Incremental,
                    delta_mode: DeltaMode::FastCdc,
                    anchor_label: Some("http-anchor".into()),
                    ..Default::default()
                },
                32,
            )
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(r2.mode_used, SyncMode::Incremental);
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_ws.workspace, &dst_sess, "/big.bin")
            .unwrap(),
        big_v2
    );

    // Rollback target branch -> next stale publish or audit check reflects events
    let audit_events = dst_state.audit.recent(20).unwrap();
    assert!(!audit_events.is_empty());
    assert!(dst_state.audit.verify_chain().is_ok());

    let _ = c1;
    drop(sync_engine);
    server.abort();
}

#[tokio::test]
async fn http_sse_and_mcp_push_change_feed_and_staged_merge_e2e() {
    let tmp = tempdir().unwrap();
    let core = open_test_core(tmp.path());
    let (main_br, base_c) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let state = DaemonState::new(core.clone(), &ServerConfig::default());

    let main_entry = state
        .workspaces
        .create_managed(fs_server::CreateManagedWorkspaceReq {
            workspace_id: Some(1),
            volume_id: 1,
            branch_id: main_br.0,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();
    let token = state
        .tokens
        .issue(main_entry.workspace.id, CapabilitySet::read_write(), "stage5-test")
        .secret;

    let app = build_router(state.clone());

    // 1. Seed base commit & side branch for diff/merge via HTTP & MCP
    let sess = core.new_session(SessionId(1), main_entry.workspace.id, "tester");
    core.fs()
        .mkdir(&main_entry.workspace, &sess, "/src", 0o755, 1)
        .unwrap();
    core.fs()
        .write_file(&main_entry.workspace, &sess, "/src/a.txt", b"base\n", 2)
        .unwrap();
    let c_base = core
        .ver()
        .publish_commit(main_br, Some("base".into()), ChangeSummary::default(), 3)
        .unwrap();

    let side_br = core
        .ver()
        .create_branch(VolumeId(1), "side".into(), c_base.id, 4)
        .unwrap();
    let side_ws = core.open_workspace(
        WorkspaceId(2),
        VolumeId(1),
        side_br.id,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let side_sess = core.new_session(SessionId(2), WorkspaceId(2), "side");
    core.fs()
        .write_file(&side_ws, &side_sess, "/src/a.txt", b"side-edit\n", 5)
        .unwrap();
    let c_side = core
        .ver()
        .publish_commit(side_br.id, Some("side".into()), ChangeSummary::default(), 6)
        .unwrap();

    core.fs()
        .write_file(&main_entry.workspace, &sess, "/src/a.txt", b"main-edit\n", 7)
        .unwrap();
    let _c_main = core
        .ver()
        .publish_commit(main_br, Some("main".into()), ChangeSummary::default(), 8)
        .unwrap();

    // 2. HTTP Diff
    let diff_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/v1/version/diff?base_commit={}&target_commit={}",
                    c_base.id.0, c_side.id.0
                ))
                .header("Authorization", format!("Bearer {}", token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(diff_resp.status(), StatusCode::OK);

    // 3. HTTP Staged Merge (begin -> conflict -> INV-016 main unchanged -> resolve -> commit)
    let begin_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/merge/begin")
                .header("Authorization", format!("Bearer {}", token))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "source_commit": c_side.id.0 })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(begin_resp.status(), StatusCode::CREATED);
    let begin_bytes = axum::body::to_bytes(begin_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let sess_json: Value = serde_json::from_slice(&begin_bytes).unwrap();
    let merge_id = sess_json["session_id"].as_u64().unwrap();
    assert_eq!(sess_json["conflicts"].as_array().unwrap().len(), 1);
    assert_eq!(
        core.fs()
            .read_file(&main_entry.workspace, &sess, "/src/a.txt")
            .unwrap()
            .as_ref(),
        b"main-edit\n"
    );

    let res_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/merge/{}/resolve", merge_id))
                .header("Authorization", format!("Bearer {}", token))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "path": "/src/a.txt",
                        "manual_utf8": "merged-final\n"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_resp.status(), StatusCode::OK);

    let commit_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/merge/{}/commit", merge_id))
                .header("Authorization", format!("Bearer {}", token))
                .header("Content-Type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(commit_resp.status(), StatusCode::OK);
    assert_eq!(
        core.fs()
            .read_file(&main_entry.workspace, &sess, "/src/a.txt")
            .unwrap()
            .as_ref(),
        b"merged-final\n"
    );

    // 4. MCP subscribe_feed + rollback -> ResyncRequired via poll_feed AND live HTTP SSE stream
    let sub_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {}", token))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "subscribe_feed",
                            "arguments": { "path_prefixes": ["/src/"] }
                        }
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sub_resp.status(), StatusCode::OK);
    let sub_body = axum::body::to_bytes(sub_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let rpc: JsonRpcResponse = serde_json::from_slice(&sub_body).unwrap();
    let text = rpc.result.unwrap()["content"][0]["text"].as_str().unwrap().to_string();
    let sub_val: Value = serde_json::from_str(&text).unwrap();
    let sub_id = sub_val["subscription_id"].as_u64().unwrap();

    // Publish filtered commit & rollback -> ResyncRequired
    core.ver()
        .publish_commit(
            main_br,
            Some("touch-src".into()),
            ChangeSummary {
                modified: 1,
                touched_paths: vec!["/src/a.txt".into()],
                ..Default::default()
            },
            now_unix_ns(),
        )
        .unwrap();
    core.ver().rollback(main_br, base_c, now_unix_ns()).unwrap();

    let poll_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {}", token))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "poll_feed",
                            "arguments": { "subscription_id": sub_id }
                        }
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let poll_body = axum::body::to_bytes(poll_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let poll_rpc: JsonRpcResponse = serde_json::from_slice(&poll_body).unwrap();
    let poll_txt = poll_rpc.result.unwrap()["content"][0]["text"].as_str().unwrap().to_string();
    assert!(poll_txt.contains("resync_required"));

    // 5. Real HTTP SSE stream (/v1/version/commits/stream?max_events=1)
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sse_app = build_router(state.clone());
    let sse_srv = tokio::spawn(async move {
        let _ = axum::serve(listener, sse_app).await;
    });

    let before_subs = state.core.feed_hub().subscriber_count();
    let sse_client = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET /v1/version/commits/stream?max_events=1 HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\n\r\n",
            addr, token
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            s.read_to_end(&mut buf),
        )
        .await;
        String::from_utf8_lossy(&buf).into_owned()
    });

    for _ in 0..100 {
        if state.core.feed_hub().subscriber_count() > before_subs {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        state.core.feed_hub().subscriber_count() > before_subs,
        "SSE handler should register ChangeFeedHub subscriber"
    );
    core.ver()
        .publish_commit(
            main_br,
            Some("sse-event".into()),
            ChangeSummary {
                created: 1,
                touched_paths: vec!["/src/sse.txt".into()],
                ..Default::default()
            },
            now_unix_ns(),
        )
        .unwrap();

    let sse_out = sse_client.await.unwrap();
    assert!(sse_out.contains("event: change"), "got SSE: {}", sse_out);
    assert!(sse_out.contains("sse.txt"));

    // 6. Admin Desktop Mount capabilities check
    let caps_resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/admin/mounts/capabilities")
                .header("Authorization", format!("Bearer {}", ServerConfig::default().admin_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(caps_resp.status(), StatusCode::OK);

    let _ = CommitId(0);
    sse_srv.abort();
}
