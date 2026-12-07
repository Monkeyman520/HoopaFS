use fs_core::{
    CapabilitySet, FsError, OpenFlags, OverlayCopyUpMode, PortabilityProfile, QuotaConfig,
    RequiredCap, VolumeId,
};
use fs_server::{
    CreateManagedWorkspaceReq, CreateOverlayWorkspaceReq, DaemonState, OverlayLowerSpec,
    ServerConfig,
};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use std::sync::Arc;
use tempfile::tempdir;

#[tokio::test]
async fn daemon_state_workspace_registry_and_token_revocation() {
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
    let (base_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let cfg = ServerConfig {
        max_blocking_ops: 8,
        admin_token: "secret-admin".into(),
        bind_addr: "127.0.0.1:0".into(),
    };
    let state = DaemonState::new(core.clone(), &cfg);

    // Admin verification
    state.tokens.verify_admin("secret-admin").unwrap();
    assert!(matches!(
        state.tokens.verify_admin("wrong").unwrap_err(),
        FsError::PermissionDenied(_)
    ));

    // Create managed workspace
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

    // Seed file and snapshot, then mount SnapshotLower overlay workspace
    let tok = state
        .tokens
        .issue(managed.workspace.id, CapabilitySet::read_write(), "alice");
    let principal = state.tokens.authenticate(&tok.secret).unwrap();
    let sess = principal.to_session();

    let st_clone = state.clone();
    let ws_clone = managed.workspace.clone();
    let sess_clone = sess.clone();
    state
        .dispatcher
        .run(move || {
            let e = st_clone.workspaces.get(ws_clone.id)?;
            e.provider
                .write_file(&e.workspace, &sess_clone, "/seed.txt", b"seed-data", 1)
        })
        .await
        .unwrap();

    let snap = core
        .ver()
        .create_snapshot(VolumeId(1), base_br, "v1".into(), true, 2)
        .unwrap();

    let overlay = state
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
    assert_eq!(state.workspaces.list().len(), 2);

    let ov_tok = state
        .tokens
        .issue(overlay.workspace.id, CapabilitySet::read_write(), "bob");
    let ov_principal = state.tokens.authenticate(&ov_tok.secret).unwrap();
    let ov_sess = ov_principal.to_session();
    assert_eq!(
        overlay
            .provider
            .read_file(&overlay.workspace, &ov_sess, "/seed.txt")
            .unwrap()
            .as_ref(),
        b"seed-data"
    );

    // Open a handle, then revoke token: BOTH auth AND existing handle must immediately fail!
    let h = managed
        .provider
        .open(
            &managed.workspace,
            &sess,
            "/seed.txt",
            OpenFlags::read_only(),
            0o644,
            3,
        )
        .unwrap();

    state.tokens.revoke(tok.token_id).unwrap();
    assert!(matches!(
        state.tokens.authenticate(&tok.secret).unwrap_err(),
        FsError::PermissionDenied(_)
    ));
    assert!(matches!(
        managed
            .provider
            .fast_path()
            .read_at_scoped(managed.workspace.id, sess.id, h.id, 0, 9)
            .unwrap_err(),
        FsError::PermissionDenied(_)
    ));

    // Expired token is rejected deterministically and revokes its session in CapabilityRegistry.
    let expired = state.tokens.issue_with_ttl(
        managed.workspace.id,
        CapabilitySet::read_write(),
        "expired-agent",
        Some(std::time::Duration::ZERO),
    );
    let exp_err = state.tokens.authenticate(&expired.secret).unwrap_err();
    assert!(
        matches!(exp_err, FsError::PermissionDenied(ref msg) if msg.contains("expired")),
        "unexpected error for expired token: {:?}",
        exp_err
    );
    assert!(matches!(
        core.caps()
            .check(
                managed.workspace.id,
                expired.session_id,
                &CapabilitySet::read_write(),
                RequiredCap::Read,
            )
            .unwrap_err(),
        FsError::PermissionDenied(_)
    ));
}
