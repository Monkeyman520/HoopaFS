use bytes::Bytes;
use fs_core::{
    CapabilityRegistry, CapabilitySet, DirtyBufferManager, DualTrackQuota, DurabilityMode,
    FileLayoutEngine, FilesystemProfile, FsError, HandleFastPath, HandleRegistry,
    L1ImmutableBlobCache, LayoutConfig, ManagedProvider, MetadataStore, Namespace, OpenFlags,
    PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, ReaderPinRegistry,
    Session, SessionId, SetAttr, TxgConfig, TxgCoordinator, VolumeId, Workspace, WorkspaceId,
};
use fs_storage::{PackConfig, PackSegmentStore, RouteDMetadataStore};
use std::sync::Arc;
use tempfile::tempdir;

fn make_managed_stack(dir: &std::path::Path) -> (Arc<RouteDMetadataStore>, Arc<PackSegmentStore>, Arc<TxgCoordinator>, Arc<CapabilityRegistry>, Arc<DualTrackQuota>, Arc<ManagedProvider>) {
    let meta = Arc::new(
        RouteDMetadataStore::open_dir(
            &dir.join("meta"),
            PoolId(1),
            DurabilityMode::Durable,
            100,
        )
        .unwrap(),
    );
    let pack = Arc::new(
        PackSegmentStore::open_dir(
            &dir.join("pack"),
            PackConfig {
                durability: DurabilityMode::Durable,
                reserves: PoolReservesConfig::default(),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let txg = Arc::new(
        TxgCoordinator::new(
            meta.clone(),
            pack.clone(),
            TxgConfig {
                profile: FilesystemProfile::DurableStorage,
                default_durability: DurabilityMode::Durable,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let quota = Arc::new(DualTrackQuota::new(64));
    let caps = Arc::new(CapabilityRegistry::new());
    let dirty = Arc::new(DirtyBufferManager::new(quota.clone()));
    let cache = Arc::new(L1ImmutableBlobCache::default());
    let pins = Arc::new(ReaderPinRegistry::new());
    let layout = Arc::new(
        FileLayoutEngine::new(LayoutConfig::default(), meta.clone(), pack.clone(), cache, pins)
            .unwrap(),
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
        txg.clone(),
        layout,
        fast_path,
        dirty,
        caps.clone(),
        quota.clone(),
        handles,
    ));
    (meta, pack, txg, caps, quota, provider)
}

#[test]
fn managed_posix_isolation_quota_and_fast_path() {
    let dir = tempdir().unwrap();
    let (meta, _pack, _txg, caps, quota, fs) = make_managed_stack(dir.path());
    let vol = VolumeId(1);
    let (br, _) = meta.init_volume(vol, 0o755, 1).unwrap();

    let ws_id = WorkspaceId(1);
    let qcfg = QuotaConfig {
        max_logical_bytes: Some(16_384),
        max_inodes: Some(32),
        max_exclusive_write_bytes: Some(16_384),
        max_dirty_bytes: 1024 * 1024,
        max_concurrent_ops: 32,
    };
    quota.register_workspace(ws_id, qcfg);

    let ws = Workspace {
        id: ws_id,
        volume_id: vol,
        branch_id: br,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Portable),
        capabilities: CapabilitySet::read_write(),
        quota: qcfg,
        ephemeral: false,
    };
    let s1 = Session {
        id: SessionId(1),
        workspace_id: ws_id,
        caller_identity: "agent-1".into(),
    };
    let s2 = Session {
        id: SessionId(2),
        workspace_id: ws_id,
        caller_identity: "agent-2".into(),
    };

    // FS-001..008 + FS-012 zero-fill + FS-009 Hardlink + INV-007
    fs.mkdir(&ws, &s1, "/sub", 0o755, 2).unwrap();
    fs.create_file(&ws, &s1, "/sub/hello.txt", 0o644, 3).unwrap();
    fs.write_file(&ws, &s1, "/sub/hello.txt", b"hello world", 4)
        .unwrap();

    // link() creates a hardlink sharing InodeId with nlink = 2 and passes INV-007
    fs.link(&ws, &s1, "/sub/hello.txt", "/sub/hard.txt")
        .unwrap();
    let st = fs.stat(&ws, &s1, "/sub/hello.txt").unwrap();
    let hard_st = fs.stat(&ws, &s1, "/sub/hard.txt").unwrap();
    assert_eq!(hard_st.id, st.id);
    assert_eq!(st.nlink, 2);
    assert_eq!(hard_st.nlink, 2);
    assert_eq!(st.size, 11);
    assert_eq!(
        fs.read_file(&ws, &s1, "/sub/hard.txt").unwrap().as_ref(),
        b"hello world"
    );
    assert!(meta.verify_integrity().unwrap().is_empty());
    fs.unlink(&ws, &s1, "/sub/hard.txt").unwrap();
    let st_after_unlink = fs.stat(&ws, &s1, "/sub/hello.txt").unwrap();
    assert_eq!(st_after_unlink.nlink, 1);
    assert!(meta.verify_integrity().unwrap().is_empty());
    // Truncate past EOF zero-fills (FS-012)
    fs.truncate(&ws, &s1, "/sub/hello.txt", 20, 5).unwrap();
    let read_back = fs.read_file(&ws, &s1, "/sub/hello.txt").unwrap();
    assert_eq!(&read_back[..11], b"hello world");
    assert_eq!(&read_back[11..20], &[0u8; 9]);

    // Symlink + attr
    fs.symlink(&ws, &s1, "/sub/link.txt", "hello.txt", 6)
        .unwrap();
    assert_eq!(
        fs.readlink(&ws, &s1, "/sub/link.txt").unwrap(),
        "hello.txt"
    );
    let st2 = fs
        .set_attr(
            &ws,
            &s1,
            "/sub/hello.txt",
            SetAttr {
                mode: Some(0o600),
                ..Default::default()
            },
            7,
        )
        .unwrap();
    assert_eq!(st2.mode, 0o600);

    // Namespace escape check (INV-012)
    assert!(matches!(
        fs.stat(&ws, &s1, "/../secret").unwrap_err(),
        FsError::NamespaceEscape(_)
    ));

    // Portability diagnostics (INV-018): Windows reserved name & case collision
    assert!(matches!(
        fs.create_file(&ws, &s1, "/sub/CON.txt", 0o644, 8)
            .unwrap_err(),
        FsError::PortabilityViolation(_)
    ));
    assert!(matches!(
        fs.create_file(&ws, &s1, "/sub/HELLO.TXT", 0o644, 9)
            .unwrap_err(),
        FsError::PortabilityViolation(_)
    ));

    // Rename + cycle prevention (FS-005)
    assert_eq!(
        fs.rename(&ws, &s1, "/sub", "/sub/inside").unwrap_err(),
        FsError::RenameCycle
    );
    fs.rename(&ws, &s1, "/sub/hello.txt", "/moved.txt").unwrap();
    assert_eq!(fs.stat(&ws, &s1, "/moved.txt").unwrap().id, st.id);

    // Vectored IO + single-Core multi-session coherence (INV-013) + INV-008 open-unlinked
    let h1 = fs
        .open(&ws, &s1, "/moved.txt", OpenFlags::read_write(), 0o644, 10)
        .unwrap();
    let h2 = fs
        .open(&ws, &s2, "/moved.txt", OpenFlags::read_only(), 0o644, 11)
        .unwrap();

    fs.fast_path()
        .writev(
            h1.id,
            0,
            &[Bytes::from_static(b"AAAA"), Bytes::from_static(b"BBBB")],
        )
        .unwrap();
    // Session 2 immediately observes Session 1's buffered write (INV-013)
    let v = fs.fast_path().readv(h2.id, &[(0, 4), (4, 4)]).unwrap();
    assert_eq!(v[0].as_ref(), b"AAAA");
    assert_eq!(v[1].as_ref(), b"BBBB");

    // Unlink while h1 & h2 are open in same epoch (INV-008)
    fs.unlink(&ws, &s1, "/moved.txt").unwrap();
    assert_eq!(fs.stat(&ws, &s1, "/moved.txt").unwrap_err(), FsError::NotFound);
    let mut buf = [0u8; 8];
    assert_eq!(fs.fast_path().read_into(h2.id, 0, &mut buf).unwrap(), 8);
    assert_eq!(&buf, b"AAAABBBB");

    // Revoking Session 2 blocks further fast-path reads (INV-021)
    caps.revoke_session(s2.id);
    assert!(matches!(
        fs.fast_path().read_at(h2.id, 0, 4).unwrap_err(),
        FsError::PermissionDenied(_)
    ));

    fs.close(h1.id, 12).unwrap();
    fs.close(h2.id, 13).unwrap();
    // After last open-unlinked handle closes, inode is cleaned up
    assert!(meta.get_inode(br, st.id).unwrap().is_none());

    // Quota enforcement (> 16 KiB logical/physical)
    let big = vec![0x5au8; 20_000];
    assert!(matches!(
        fs.write_file(&ws, &s1, "/too_big.bin", &big, 14)
            .unwrap_err(),
        FsError::QuotaExceeded(_)
    ));
}
