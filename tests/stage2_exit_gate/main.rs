use axum::body::Body;
use axum::http::{Request, StatusCode};
use fs_core::{
    CapabilitySet, FsError, OpenFlags, OverlayCopyUpMode, PortabilityProfile, QuotaConfig,
    VolumeId,
};
use fs_server::mcp::{JsonRpcResponse, run_mcp_stdio};
use fs_server::{
    CreateManagedWorkspaceReq, CreateOverlayWorkspaceReq, DaemonState, OverlayLowerSpec,
    ServerConfig, build_router,
};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use serde_json::json;
use std::sync::Arc;
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tower::ServiceExt;

fn build_daemon(dir: &std::path::Path) -> Arc<DaemonState> {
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
    let cfg = ServerConfig {
        max_blocking_ops: 32,
        admin_token: "exit-gate-admin".into(),
        bind_addr: "127.0.0.1:0".into(),
    };
    DaemonState::new(core, &cfg)
}

#[tokio::test]
async fn stage2_cross_protocol_visibility_and_overlay_extent_copy_up() {
    let dir = tempdir().unwrap();
    let state = build_daemon(dir.path());
    let app = build_router(state.clone());

    let (base_br, _) = state.core.init_volume(VolumeId(1), 0o755).unwrap();
    let managed = state
        .workspaces
        .create_managed(CreateManagedWorkspaceReq {
            workspace_id: Some(1),
            volume_id: 1,
            branch_id: base_br.0,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();

    // Seed a 2 MiB base file via SDK & snapshot it for SnapshotLower Overlay
    let sdk_tok = state
        .tokens
        .issue(managed.workspace.id, CapabilitySet::read_write(), "sdk");
    let sdk_sess = state.tokens.authenticate(&sdk_tok.secret).unwrap().to_session();
    let big = vec![0x33u8; 2 * 1024 * 1024];
    managed
        .provider
        .write_file(&managed.workspace, &sdk_sess, "/model.bin", &big, 1)
        .unwrap();
    managed
        .provider
        .write_file(&managed.workspace, &sdk_sess, "/shared.txt", b"v1", 2)
        .unwrap();
    let snap = state
        .core
        .ver()
        .create_snapshot(VolumeId(1), base_br, "base".into(), true, 3)
        .unwrap();

    // Create SnapshotLower Overlay workspace + HostDirFrozenLower Overlay workspace
    let ov_snap = state
        .workspaces
        .create_overlay(CreateOverlayWorkspaceReq {
            workspace_id: Some(2),
            upper_volume_id: Some(2),
            lower: OverlayLowerSpec::SnapshotCommit {
                volume_id: 1,
                commit_id: snap.commit_id.0,
            },
            copy_up_mode: OverlayCopyUpMode::ExtentCopyUp,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();

    let host_dir = dir.path().join("host_lower");
    std::fs::create_dir_all(&host_dir).unwrap();
    std::fs::write(host_dir.join("host_big.bin"), &big).unwrap();
    let ov_host = state
        .workspaces
        .create_overlay(CreateOverlayWorkspaceReq {
            workspace_id: Some(3),
            upper_volume_id: Some(3),
            lower: OverlayLowerSpec::HostDirectory { path: host_dir },
            copy_up_mode: OverlayCopyUpMode::ExtentCopyUp,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();

    let tok_ov_http = state
        .tokens
        .issue(ov_snap.workspace.id, CapabilitySet::read_write(), "http");
    let tok_ov_mcp = state
        .tokens
        .issue(ov_snap.workspace.id, CapabilitySet::read_write(), "mcp");

    // 1. Write via HTTP PUT -> Read via MCP Streamable HTTP -> Patch via MCP stdio -> Read via SDK (INV-013)
    let put_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/fs/file?path=/collab.txt")
                .header("Authorization", format!("Bearer {}", tok_ov_http.secret))
                .body(Body::from("step1-http"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    // Read via Streamable HTTP MCP
    let mcp_http_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {}", tok_ov_mcp.secret))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": { "name": "read_file", "arguments": { "path": "/collab.txt" } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mcp_http_resp.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(mcp_http_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let rpc: JsonRpcResponse = serde_json::from_slice(&bytes).unwrap();
    assert!(rpc.result.unwrap()["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("step1-http"));

    // Mutate via MCP stdio apply_batch
    let principal = state.tokens.authenticate(&tok_ov_mcp.secret).unwrap();
    let (cli_io, srv_io) = tokio::io::duplex(64 * 1024);
    let (srv_r, srv_w) = tokio::io::split(srv_io);
    let (cli_r, mut cli_w) = tokio::io::split(cli_io);
    let srv_task = tokio::spawn(run_mcp_stdio(
        state.clone(),
        principal.clone(),
        BufReader::new(srv_r),
        srv_w,
    ));
    let mut lines = BufReader::new(cli_r).lines();

    let batch_req = json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {
            "name": "apply_batch",
            "arguments": {
                "ops": [
                    { "op": "patch_range", "path": "/collab.txt", "offset": 6, "content": "mcp!" },
                    { "op": "write_file", "path": "/extra.txt", "content": "created-in-batch" }
                ]
            }
        }
    });
    cli_w
        .write_all(format!("{}\n", batch_req).as_bytes())
        .await
        .unwrap();
    cli_w.flush().await.unwrap();
    let batch_resp: JsonRpcResponse =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(batch_resp.result.unwrap()["isError"], false);
    drop(lines);
    drop(cli_w);
    srv_task.await.unwrap().unwrap();

    // SDK reads exact combined mutation from HTTP + MCP stdio immediately (INV-013)
    let sdk_ov_sess = principal.to_session();
    assert_eq!(
        ov_snap
            .provider
            .read_file(&ov_snap.workspace, &sdk_ov_sess, "/collab.txt")
            .unwrap()
            .as_ref(),
        b"step1-mcp!"
    );

    // 2. HostDirFrozenLower Extent Copy-up: 4 KiB overwrite on 2 MiB host file charges <= 8 KiB exclusive write budget
    let host_tok = state
        .tokens
        .issue(ov_host.workspace.id, CapabilitySet::read_write(), "host-ov");
    let host_sess = state
        .tokens
        .authenticate(&host_tok.secret)
        .unwrap()
        .to_session();
    let h = ov_host
        .provider
        .open(
            &ov_host.workspace,
            &host_sess,
            "/host_big.bin",
            OpenFlags::read_write(),
            0o644,
            10,
        )
        .unwrap();
    ov_host
        .provider
        .fast_path()
        .write_at_scoped(ov_host.workspace.id, host_sess.id, h.id, 8192, &[0xEFu8; 4096])
        .unwrap();
    ov_host
        .provider
        .close_scoped(&ov_host.workspace, &host_sess, h.id, 11)
        .unwrap();
    let usage = state.core.quota().usage(ov_host.workspace.id);
    assert!(usage.exclusive_write_bytes <= 8192);
    let verify_h = ov_host
        .provider
        .open(
            &ov_host.workspace,
            &host_sess,
            "/host_big.bin",
            OpenFlags::read_only(),
            0o644,
            12,
        )
        .unwrap();
    let slice = ov_host
        .provider
        .fast_path()
        .read_at_scoped(ov_host.workspace.id, host_sess.id, verify_h.id, 4096, 8192)
        .unwrap();
    assert_eq!(&slice[..4096], &vec![0x33u8; 4096][..]);
    assert_eq!(&slice[4096..8192], &vec![0xEFu8; 4096][..]);
    ov_host
        .provider
        .close_scoped(&ov_host.workspace, &host_sess, verify_h.id, 13)
        .unwrap();
}

#[test]
fn stage2_security_isolation_and_dual_track_quota_stress() {
    let dir = tempdir().unwrap();
    let state = build_daemon(dir.path());
    let (br_tight, _) = state.core.init_volume(VolumeId(10), 0o755).unwrap();
    let (br_healthy, _) = state.core.init_volume(VolumeId(11), 0o755).unwrap();

    let ws_tight = state
        .workspaces
        .create_managed(CreateManagedWorkspaceReq {
            workspace_id: Some(10),
            volume_id: 10,
            branch_id: br_tight.0,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig {
                max_logical_bytes: Some(24 * 1024),
                max_inodes: Some(32),
                max_exclusive_write_bytes: Some(24 * 1024),
                max_dirty_bytes: 8 * 1024,
                max_concurrent_ops: 2,
            },
            ephemeral: false,
        })
        .unwrap();

    let ws_healthy = state
        .workspaces
        .create_managed(CreateManagedWorkspaceReq {
            workspace_id: Some(11),
            volume_id: 11,
            branch_id: br_healthy.0,
            portability: PortabilityProfile::Native,
            capabilities: CapabilitySet::read_write(),
            quota: QuotaConfig::default(),
            ephemeral: false,
        })
        .unwrap();

    let tok_tight = state
        .tokens
        .issue(ws_tight.workspace.id, CapabilitySet::read_write(), "tight");
    let tok_healthy = state
        .tokens
        .issue(ws_healthy.workspace.id, CapabilitySet::read_write(), "healthy");
    let s_tight = state
        .tokens
        .authenticate(&tok_tight.secret)
        .unwrap()
        .to_session();
    let s_healthy = state
        .tokens
        .authenticate(&tok_healthy.secret)
        .unwrap()
        .to_session();

    // 1. Multi-hop symlink root escape & handle ownership forgery checks (INV-011, INV-012, INV-021)
    ws_tight
        .provider
        .mkdir(&ws_tight.workspace, &s_tight, "/d", 0o755, 1)
        .unwrap();
    ws_tight
        .provider
        .symlink(&ws_tight.workspace, &s_tight, "/d/s1", "s2", 2)
        .unwrap();
    ws_tight
        .provider
        .symlink(&ws_tight.workspace, &s_tight, "/d/s2", "../../host_secret", 3)
        .unwrap();
    assert!(matches!(
        ws_tight
            .provider
            .stat(&ws_tight.workspace, &s_tight, "/d/s1")
            .unwrap_err(),
        FsError::NamespaceEscape(_)
    ));

    ws_healthy
        .provider
        .write_file(&ws_healthy.workspace, &s_healthy, "/mine.txt", b"ok", 4)
        .unwrap();
    let h_healthy = ws_healthy
        .provider
        .open(
            &ws_healthy.workspace,
            &s_healthy,
            "/mine.txt",
            OpenFlags::read_only(),
            0o644,
            5,
        )
        .unwrap();
    assert!(matches!(
        ws_tight
            .provider
            .fast_path()
            .read_at_scoped(ws_tight.workspace.id, s_tight.id, h_healthy.id, 0, 2)
            .unwrap_err(),
        FsError::PermissionDenied(_)
    ));
    ws_healthy
        .provider
        .close_scoped(&ws_healthy.workspace, &s_healthy, h_healthy.id, 6)
        .unwrap();

    // 2. Dirty buffer budget (max_dirty_bytes = 8 KiB) and per-workspace concurrency stress
    let h_tight = ws_tight
        .provider
        .open(
            &ws_tight.workspace,
            &s_tight,
            "/dirty_cap.bin",
            OpenFlags::read_write(),
            0o644,
            7,
        )
        .unwrap();
    assert!(matches!(
        ws_tight
            .provider
            .fast_path()
            .write_at_scoped(
                ws_tight.workspace.id,
                s_tight.id,
                h_tight.id,
                0,
                &vec![0x55u8; 16 * 1024]
            )
            .unwrap_err(),
        FsError::QuotaExceeded(_)
    ));
    ws_tight
        .provider
        .close_scoped(&ws_tight.workspace, &s_tight, h_tight.id, 8)
        .unwrap();

    // Hold max_concurrent_ops = 2 on ws_tight and confirm ws_healthy progresses unhindered
    let _p1 = state
        .core
        .quota()
        .acquire_workspace_op_permit(ws_tight.workspace.id)
        .unwrap();
    let _p2 = state
        .core
        .quota()
        .acquire_workspace_op_permit(ws_tight.workspace.id)
        .unwrap();
    assert!(matches!(
        ws_tight
            .provider
            .stat(&ws_tight.workspace, &s_tight, "/")
            .unwrap_err(),
        FsError::QuotaExceeded(_)
    ));

    // Concurrent multi-thread writes in ws_healthy succeed while ws_tight is saturated
    std::thread::scope(|scope| {
        for i in 0..4u64 {
            let prov = ws_healthy.provider.clone();
            let ws = ws_healthy.workspace.clone();
            let sess = s_healthy.clone();
            scope.spawn(move || {
                let path = format!("/worker_{}.txt", i);
                prov.write_file(&ws, &sess, &path, b"concurrent-ok", 20 + i)
                    .unwrap();
                assert_eq!(prov.read_file(&ws, &sess, &path).unwrap().as_ref(), b"concurrent-ok");
            });
        }
    });
    drop((_p1, _p2));

    // 3. Exclusive Write Budget exceeds after repeated 6 KiB writes even if files are unlinked (un-reclaimed blobs)
    for idx in 0..4u64 {
        let path = format!("/f_{}.bin", idx);
        ws_tight
            .provider
            .write_file(&ws_tight.workspace, &s_tight, &path, &vec![0x77u8; 6 * 1024], 30 + idx)
            .unwrap();
        ws_tight
            .provider
            .unlink(&ws_tight.workspace, &s_tight, &path)
            .unwrap();
    }
    // 4 * 6 KiB = 24 KiB Exclusive Write Budget used; next 4 KiB write must hit QuotaExceeded
    assert!(matches!(
        ws_tight
            .provider
            .write_file(&ws_tight.workspace, &s_tight, "/over.bin", &vec![0x88u8; 4096], 40)
            .unwrap_err(),
        FsError::QuotaExceeded(_)
    ));

    // 4. Live token revocation blocks existing session immediately
    state.tokens.revoke(tok_healthy.token_id).unwrap();
    assert!(matches!(
        ws_healthy
            .provider
            .stat(&ws_healthy.workspace, &s_healthy, "/mine.txt")
            .unwrap_err(),
        FsError::PermissionDenied(_)
    ));
}

#[cfg(target_os = "linux")]
mod linux_fuse_exit_gate {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use fs_core::BranchId;
    use fs_platform::FuseCoherenceMode;
    use fs_server::MountFuseReq;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::os::unix::fs::MetadataExt;

    #[tokio::test]
    async fn fuse_strict_coherence_cross_protocol_and_rollback_estale() {
        let dir = tempdir().unwrap();
        let mnt_managed = dir.path().join("mnt_managed");
        let mnt_overlay = dir.path().join("mnt_overlay");
        std::fs::create_dir_all(&mnt_managed).unwrap();
        std::fs::create_dir_all(&mnt_overlay).unwrap();

        let state = build_daemon(dir.path());
        let app = build_router(state.clone());

        let (br1, _) = state.core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws1 = state
            .workspaces
            .create_managed(CreateManagedWorkspaceReq {
                workspace_id: Some(1),
                volume_id: 1,
                branch_id: br1.0,
                portability: PortabilityProfile::Native,
                capabilities: CapabilitySet::read_write(),
                quota: QuotaConfig::default(),
                ephemeral: false,
            })
            .unwrap();

        let tok1 = state
            .tokens
            .issue(ws1.workspace.id, CapabilitySet::read_write(), "fuse-test");
        let sess1 = state.tokens.authenticate(&tok1.secret).unwrap().to_session();

        ws1.provider
            .write_file(&ws1.workspace, &sess1, "/doc.txt", b"epoch1-initial", 1)
            .unwrap();
        let snap1 = state
            .core
            .ver()
            .create_snapshot(VolumeId(1), br1, "s1".into(), true, 2)
            .unwrap();

        // Also create an Overlay workspace over snap1 and mount both via FuseMountManager (StrictCoherence default)
        let ws2 = state
            .workspaces
            .create_overlay(CreateOverlayWorkspaceReq {
                workspace_id: Some(2),
                upper_volume_id: Some(2),
                lower: OverlayLowerSpec::SnapshotCommit {
                    volume_id: 1,
                    commit_id: snap1.commit_id.0,
                },
                copy_up_mode: OverlayCopyUpMode::ExtentCopyUp,
                portability: PortabilityProfile::Native,
                capabilities: CapabilitySet::read_write(),
                quota: QuotaConfig::default(),
                ephemeral: false,
            })
            .unwrap();

        let _m1 = state
            .fuse_mgr
            .mount(MountFuseReq {
                workspace_id: 1,
                mountpoint: mnt_managed.clone(),
                coherence: FuseCoherenceMode::StrictCoherence,
                allow_other: false,
                passthrough: None,
            })
            .unwrap();
        let _m2 = state
            .fuse_mgr
            .mount(MountFuseReq {
                workspace_id: 2,
                mountpoint: mnt_overlay.clone(),
                coherence: FuseCoherenceMode::StrictCoherence,
                allow_other: false,
                passthrough: None,
            })
            .unwrap();

        // Stage 4: Hardlink on FUSE succeeds (FS-009) and preserves INV-007 nlink == 2 -> 1
        std::fs::hard_link(mnt_managed.join("doc.txt"), mnt_managed.join("hl.txt")).unwrap();
        assert_eq!(
            std::fs::metadata(mnt_managed.join("doc.txt"))
                .unwrap()
                .nlink(),
            2
        );
        std::fs::remove_file(mnt_managed.join("hl.txt")).unwrap();
        assert_eq!(
            std::fs::metadata(mnt_managed.join("doc.txt"))
                .unwrap()
                .nlink(),
            1
        );

        // Open FUSE FD under StrictCoherence, then write via HTTP & MCP -> already-open FD sees update (INV-013)
        let mut fuse_fd = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt_managed.join("doc.txt"))
            .unwrap();
        let mut buf = Vec::new();
        fuse_fd.read_to_end(&mut buf).unwrap();
        assert_eq!(buf, b"epoch1-initial");

        // Update via HTTP PUT
        let put = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/v1/fs/file?path=/doc.txt")
                    .header("Authorization", format!("Bearer {}", tok1.secret))
                    .body(Body::from("epoch1-via-http!"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::OK);

        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        buf.clear();
        fuse_fd.read_to_end(&mut buf).unwrap();
        assert_eq!(buf, b"epoch1-via-http!");

        // Write via FUSE FD, verify MCP Streamable HTTP immediately observes it (INV-013)
        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        fuse_fd.write_all(b"from-linux-fuse!").unwrap();
        fuse_fd.flush().unwrap();

        let mcp_read = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("Authorization", format!("Bearer {}", tok1.secret))
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                            "params": { "name": "read_file", "arguments": { "path": "/doc.txt" } }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let mcp_bytes = axum::body::to_bytes(mcp_read.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let mcp_rpc: JsonRpcResponse = serde_json::from_slice(&mcp_bytes).unwrap();
        assert!(mcp_rpc.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("from-linux-fuse!"));

        // Verify Overlay FUSE mount sees lower snapshot file and supports writes
        assert_eq!(
            std::fs::read(mnt_overlay.join("doc.txt")).unwrap(),
            b"epoch1-initial"
        );
        std::fs::write(mnt_overlay.join("upper.txt"), b"overlay-fuse-ok").unwrap();
        let tok2 = state
            .tokens
            .issue(ws2.workspace.id, CapabilitySet::read_write(), "ov-http");
        let sess2 = state.tokens.authenticate(&tok2.secret).unwrap().to_session();
        assert_eq!(
            ws2.provider
                .read_file(&ws2.workspace, &sess2, "/upper.txt")
                .unwrap()
                .as_ref(),
            b"overlay-fuse-ok"
        );

        // Hold open Core HandleFastPath handle AND open FUSE FD, trigger Rollback via HTTP -> BOTH return ESTALE (INV-029)
        let core_h = ws1
            .provider
            .open(
                &ws1.workspace,
                &sess1,
                "/doc.txt",
                OpenFlags::read_only(),
                0o644,
                10,
            )
            .unwrap();

        let rb = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/version/rollback")
                    .header("Authorization", format!("Bearer {}", tok1.secret))
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({ "target_commit": snap1.commit_id.0 }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rb.status(), StatusCode::OK);

        assert_eq!(
            ws1.provider
                .fast_path()
                .read_at_scoped(ws1.workspace.id, sess1.id, core_h.id, 0, 8)
                .unwrap_err(),
            FsError::StaleEpoch
        );

        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        let mut stale_buf = [0u8; 8];
        let fuse_err = fuse_fd.read(&mut stale_buf).unwrap_err();
        assert_eq!(fuse_err.raw_os_error(), Some(libc::ESTALE));

        // Fresh open after rollback reads rolled-back snapshot cleanly
        assert_eq!(
            std::fs::read(mnt_managed.join("doc.txt")).unwrap(),
            b"epoch1-initial"
        );
        let _ = BranchId(br1.0);
    }

    #[tokio::test]
    async fn fuse_balanced_mode_active_cache_invalidation_on_rollback() {
        let dir = tempdir().unwrap();
        let mnt = dir.path().join("mnt_balanced");
        std::fs::create_dir_all(&mnt).unwrap();

        let state = build_daemon(dir.path());
        let (br, _) = state.core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws = state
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
        let tok = state
            .tokens
            .issue(ws.workspace.id, CapabilitySet::read_write(), "bal");
        let sess = state.tokens.authenticate(&tok.secret).unwrap().to_session();
        ws.provider
            .write_file(&ws.workspace, &sess, "/cached.txt", b"v1-clean", 1)
            .unwrap();
        let snap1 = state
            .core
            .ver()
            .create_snapshot(VolumeId(1), br, "v1".into(), true, 2)
            .unwrap();

        ws.provider
            .write_file(&ws.workspace, &sess, "/cached.txt", b"v2-dirty", 3)
            .unwrap();

        let _mnt_guard = state
            .fuse_mgr
            .mount(MountFuseReq {
                workspace_id: 1,
                mountpoint: mnt.clone(),
                coherence: FuseCoherenceMode::Balanced,
                allow_other: false,
                passthrough: None,
            })
            .unwrap();

        // Populate kernel page cache via Balanced FUSE read, keeping FD open across rollback
        let mut fd = std::fs::File::open(mnt.join("cached.txt")).unwrap();
        let mut s = String::new();
        fd.read_to_string(&mut s).unwrap();
        assert_eq!(s, "v2-dirty");

        // Rollback via Core VersionEngine -> triggers FuseRollbackHook -> Notifier::inval_inode/inc_epoch
        state.core.ver().rollback(br, snap1.commit_id, 4).unwrap();

        fd.seek(SeekFrom::Start(0)).unwrap();
        let mut buf = [0u8; 8];
        let err = fd.read(&mut buf).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ESTALE));

        // Fresh open immediately reflects rolled-back v1-clean despite 250ms Balanced TTL
        assert_eq!(std::fs::read(mnt.join("cached.txt")).unwrap(), b"v1-clean");
    }
}
