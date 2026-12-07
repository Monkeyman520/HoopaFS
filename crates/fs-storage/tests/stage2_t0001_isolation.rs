use bytes::Bytes;
use fs_core::{
    CapabilityRegistry, CapabilitySet, DirtyBufferManager, DualTrackQuota, DurabilityMode,
    FileLayoutEngine, FilesystemProfile, FilesystemProvider, FsError, HandleFastPath,
    HandleRegistry, L1ImmutableBlobCache, LayoutConfig, ManagedProvider, MetadataStore, Namespace,
    OpenFlags, PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, ReaderPinRegistry, Session,
    SessionId, TxgConfig, TxgCoordinator, VolumeId, Workspace, WorkspaceId,
};
use fs_storage::{MemoryBlobStore, MemoryMetadataStore};
use std::sync::Arc;

fn make_mem_provider() -> (
    Arc<MemoryMetadataStore>,
    Arc<DualTrackQuota>,
    Arc<ManagedProvider>,
) {
    let meta = Arc::new(MemoryMetadataStore::new(PoolId(1)));
    let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let txg = Arc::new(
        TxgCoordinator::new(
            meta.clone(),
            blob.clone(),
            TxgConfig {
                profile: FilesystemProfile::EphemeralAgent,
                default_durability: DurabilityMode::Volatile,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let quota = Arc::new(DualTrackQuota::new(32));
    let caps = Arc::new(CapabilityRegistry::new());
    let dirty = Arc::new(DirtyBufferManager::new(quota.clone()));
    let cache = Arc::new(L1ImmutableBlobCache::default());
    let pins = Arc::new(ReaderPinRegistry::new());
    let layout = Arc::new(
        FileLayoutEngine::new(LayoutConfig::default(), meta.clone(), blob, cache, pins).unwrap(),
    );
    let handles = Arc::new(HandleRegistry::new());
    let fast_path = Arc::new(HandleFastPath::new(
        meta.clone(),
        txg.clone(),
        layout.clone(),
        dirty.clone(),
        caps.clone(),
        quota.clone(),
        handles.clone(),
    ));
    let provider = Arc::new(ManagedProvider::new(
        meta.clone(),
        txg,
        layout,
        fast_path,
        dirty,
        caps,
        quota.clone(),
        handles,
    ));
    (meta, quota, provider)
}

#[test]
fn multi_hop_symlinks_loops_and_root_escape_containment() {
    let (meta, quota, fs) = make_mem_provider();
    let (br, _) = meta.init_volume(VolumeId(1), 0o755, 1).unwrap();
    let ws_id = WorkspaceId(1);
    let qcfg = QuotaConfig::default();
    quota.register_workspace(ws_id, qcfg);

    let ws = Workspace {
        id: ws_id,
        volume_id: VolumeId(1),
        branch_id: br,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Native),
        capabilities: CapabilitySet::read_write(),
        quota: qcfg,
        ephemeral: true,
    };
    let sess = Session {
        id: SessionId(1),
        workspace_id: ws_id,
        caller_identity: "tester".into(),
    };

    let p: &dyn FilesystemProvider = fs.as_ref();
    p.mkdir(&ws, &sess, "/a", 0o755, 2).unwrap();
    p.mkdir(&ws, &sess, "/a/b", 0o755, 3).unwrap();
    p.mkdir(&ws, &sess, "/target_dir", 0o755, 4).unwrap();
    p.write_file(&ws, &sess, "/target_dir/data.txt", b"chained-ok", 5)
        .unwrap();

    // Chained relative -> relative -> absolute symlinks (used to fail in Stage 1)
    p.symlink(&ws, &sess, "/a/b/s1", "../s2", 6).unwrap();
    p.symlink(&ws, &sess, "/a/s2", "/s3", 7).unwrap();
    p.symlink(&ws, &sess, "/s3", "target_dir", 8).unwrap();

    assert_eq!(
        p.read_file(&ws, &sess, "/a/b/s1/data.txt").unwrap().as_ref(),
        b"chained-ok"
    );

    // Multi-hop symlink root escape must return NamespaceEscape (INV-012)
    p.symlink(&ws, &sess, "/a/b/esc1", "esc2", 9).unwrap();
    p.symlink(&ws, &sess, "/a/b/esc2", "../../../outside", 10)
        .unwrap();
    assert!(matches!(
        p.stat(&ws, &sess, "/a/b/esc1").unwrap_err(),
        FsError::NamespaceEscape(_)
    ));

    // Symlink loop (>40 hops) must fail deterministically
    p.symlink(&ws, &sess, "/loop_a", "loop_b", 11).unwrap();
    p.symlink(&ws, &sess, "/loop_b", "loop_a", 12).unwrap();
    assert!(matches!(
        p.stat(&ws, &sess, "/loop_a").unwrap_err(),
        FsError::InvalidArgument(_)
    ));
}

#[test]
fn scoped_handle_ownership_and_session_workspace_binding() {
    let (meta, quota, fs) = make_mem_provider();
    let (br1, _) = meta.init_volume(VolumeId(1), 0o755, 1).unwrap();
    let (br2, _) = meta.init_volume(VolumeId(2), 0o755, 1).unwrap();

    let ws1_id = WorkspaceId(10);
    let ws2_id = WorkspaceId(20);
    let qcfg = QuotaConfig::default();
    quota.register_workspace(ws1_id, qcfg);
    quota.register_workspace(ws2_id, qcfg);

    let ws1 = Workspace {
        id: ws1_id,
        volume_id: VolumeId(1),
        branch_id: br1,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Native),
        capabilities: CapabilitySet::read_write(),
        quota: qcfg,
        ephemeral: true,
    };
    let ws2 = Workspace {
        id: ws2_id,
        volume_id: VolumeId(2),
        branch_id: br2,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Native),
        capabilities: CapabilitySet::read_write(),
        quota: qcfg,
        ephemeral: true,
    };
    let s1 = Session {
        id: SessionId(100),
        workspace_id: ws1_id,
        caller_identity: "tenant-1".into(),
    };
    let s1_other = Session {
        id: SessionId(101),
        workspace_id: ws1_id,
        caller_identity: "tenant-1-other-session".into(),
    };
    let s2 = Session {
        id: SessionId(200),
        workspace_id: ws2_id,
        caller_identity: "tenant-2".into(),
    };

    // Session bound to ws2 cannot call path ops on ws1
    assert!(matches!(
        fs.stat(&ws1, &s2, "/").unwrap_err(),
        FsError::PermissionDenied(_)
    ));

    fs.write_file(&ws1, &s1, "/secret.txt", b"top-secret", 2)
        .unwrap();
    let h1 = fs
        .open(&ws1, &s1, "/secret.txt", OpenFlags::read_write(), 0o644, 3)
        .unwrap();

    // Cross-workspace or cross-session scoped handle operations fail (INV-011, INV-021)
    assert!(matches!(
        fs.fast_path()
            .read_at_scoped(ws2.id, s2.id, h1.id, 0, 10)
            .unwrap_err(),
        FsError::PermissionDenied(_)
    ));
    assert!(matches!(
        fs.fast_path()
            .write_at_scoped(ws1.id, s1_other.id, h1.id, 0, b"hack")
            .unwrap_err(),
        FsError::PermissionDenied(_)
    ));
    assert!(matches!(
        fs.close_scoped(&ws2, &s2, h1.id, 4).unwrap_err(),
        FsError::PermissionDenied(_)
    ));

    // Owner still succeeds
    let got = fs
        .fast_path()
        .readv_scoped(ws1.id, s1.id, h1.id, &[(0, 10)])
        .unwrap();
    assert_eq!(got[0], Bytes::from_static(b"top-secret"));
    fs.close_scoped(&ws1, &s1, h1.id, 5).unwrap();
}
