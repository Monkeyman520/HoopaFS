use fs_core::{
    BatchOp, BranchEpoch, BranchId, CapabilityRegistry, CapabilitySet, ChangeSummary,
    DirtyBufferManager, DualTrackQuota, DurabilityMode, FileLayoutEngine, FilesystemProfile,
    FsError, HandleFastPath, HandleRegistry, InvalidationHook, L1ImmutableBlobCache, LayoutConfig,
    ManagedProvider, MetadataStore, Namespace, OpenFlags, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, ReaderPinRegistry, Session, SessionId,
    TxgConfig, TxgCoordinator, VersionEngine, VolumeId, Workspace, WorkspaceId,
};
use fs_storage::{PackConfig, PackSegmentStore, RouteDMetadataStore};
use parking_lot::Mutex;
use std::sync::Arc;
use tempfile::tempdir;

struct RecordingHook(Mutex<Vec<(BranchId, BranchEpoch)>>);

impl InvalidationHook for RecordingHook {
    fn on_branch_rollback(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        self.0.lock().push((branch_id, new_epoch));
    }
}

#[test]
fn version_epoch_rollback_and_ai_primitives() {
    let dir = tempdir().unwrap();
    let meta = Arc::new(
        RouteDMetadataStore::open_dir(
            &dir.path().join("meta"),
            PoolId(1),
            DurabilityMode::Durable,
            100,
        )
        .unwrap(),
    );
    let pack = Arc::new(
        PackSegmentStore::open_dir(
            &dir.path().join("pack"),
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
    let fs = Arc::new(ManagedProvider::new(
        meta.clone(),
        txg.clone(),
        layout,
        fast_path.clone(),
        dirty.clone(),
        caps,
        quota.clone(),
        handles.clone(),
    ));
    let ver = Arc::new(VersionEngine::new(
        meta.clone(),
        txg,
        fast_path.clone(),
        dirty,
        handles,
    ));
    let hook = Arc::new(RecordingHook(Mutex::new(Vec::new())));
    ver.register_invalidation_hook(hook.clone());

    let vol = VolumeId(1);
    let (main_br, _) = meta.init_volume(vol, 0o755, 1).unwrap();
    let qcfg = QuotaConfig {
        max_logical_bytes: Some(4096),
        max_inodes: Some(32),
        max_exclusive_write_bytes: Some(8192),
        max_dirty_bytes: 1024 * 1024,
        max_concurrent_ops: 32,
    };
    let ws1_id = WorkspaceId(1);
    quota.register_workspace(ws1_id, qcfg);
    let ws1 = Workspace {
        id: ws1_id,
        volume_id: vol,
        branch_id: main_br,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Native),
        capabilities: CapabilitySet::read_write(),
        quota: qcfg,
        ephemeral: false,
    };
    let sess = Session {
        id: SessionId(1),
        workspace_id: ws1_id,
        caller_identity: "agent".into(),
    };

    // Write initial file & create durable snapshot
    fs.write_file(&ws1, &sess, "/app.rs", b"fn main() { v1 }", 2)
        .unwrap();
    let snap1 = ver
        .create_snapshot(vol, main_br, "v1".into(), true, 3)
        .unwrap();
    assert!(snap1.durable);

    // Clone child branch from snap1 (INV-006)
    let child_meta = ver
        .clone_from_snapshot(vol, snap1.id, "feature".into(), 4)
        .unwrap();
    let ws2_id = WorkspaceId(2);
    quota.register_workspace(ws2_id, qcfg);
    let ws2 = Workspace {
        id: ws2_id,
        volume_id: vol,
        branch_id: child_meta.id,
        namespace: Namespace::new(ROOT_INODE_ID, PortabilityProfile::Native),
        capabilities: CapabilitySet::read_write(),
        quota: qcfg,
        ephemeral: false,
    };
    let sess2 = Session {
        id: SessionId(2),
        workspace_id: ws2_id,
        caller_identity: "subagent".into(),
    };

    // Mutate main and watch_commits (EVT-001)
    fs.write_file(&ws1, &sess, "/app.rs", b"fn main() { v2 }", 5)
        .unwrap();
    let c2 = ver
        .publish_commit(
            main_br,
            Some("v2".into()),
            ChangeSummary {
                modified: 1,
                ..Default::default()
            },
            6,
        )
        .unwrap();
    let feed = ver.watch_commits(main_br, 0, 10).unwrap();
    assert!(feed.len() >= 2);
    let last_seq = feed.last().unwrap().seq;

    // Child branch remained isolated at v1 (INV-006) & Snapshot immutable (INV-005, INV-019)
    assert_eq!(fs.read_file(&ws2, &sess2, "/app.rs").unwrap().as_ref(), b"fn main() { v1 }");
    let snap_ino = meta
        .lookup_dentry_at_commit(snap1.commit_id, ROOT_INODE_ID, "app.rs")
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.get_inode_at_commit(snap1.commit_id, snap_ino)
            .unwrap()
            .unwrap()
            .inline_data
            .unwrap(),
        b"fn main() { v1 }"
    );

    // VER-013 Ephemeral Turn Checkpoint: fast rollback + promote
    let ckpt = ver.create_ephemeral_checkpoint(child_meta.id, 7).unwrap();
    fs.write_file(&ws2, &sess2, "/app.rs", b"fn main() { bad }", 8)
        .unwrap();
    ver.rollback_ephemeral_checkpoint(ckpt).unwrap();
    assert_eq!(
        fs.read_file(&ws2, &sess2, "/app.rs").unwrap().as_ref(),
        b"fn main() { v1 }"
    );
    let promoted = ver
        .promote_ephemeral_checkpoint(ckpt, "promoted".into(), 9)
        .unwrap();
    assert!(promoted.durable);

    // FS-017 apply_batch atomicity (INV-030): failing mid-batch leaves zero partial state
    let batch_err = fs
        .apply_batch(
            &ws2,
            &sess2,
            vec![
                BatchOp::CreateDir {
                    path: "/src".into(),
                    mode: 0o755,
                },
                BatchOp::WriteFile {
                    path: "/src/ok.txt".into(),
                    data: b"should rollback".to_vec(),
                },
                BatchOp::WriteFile {
                    path: "/src/too_big.bin".into(),
                    data: vec![0x11u8; 8192], // exceeds 4096 logical quota!
                },
            ],
            10,
        )
        .unwrap_err();
    assert!(matches!(batch_err, FsError::QuotaExceeded(_)));
    assert_eq!(fs.stat(&ws2, &sess2, "/src").unwrap_err(), FsError::NotFound);

    // Valid apply_batch commits atomically
    fs.apply_batch(
        &ws2,
        &sess2,
        vec![
            BatchOp::CreateDir {
                path: "/src".into(),
                mode: 0o755,
            },
            BatchOp::WriteFile {
                path: "/src/lib.rs".into(),
                data: b"pub fn ok() {}".to_vec(),
            },
        ],
        11,
    )
    .unwrap();
    assert_eq!(
        fs.read_file(&ws2, &sess2, "/src/lib.rs").unwrap().as_ref(),
        b"pub fn ok() {}"
    );

    // Epoch-forced Rollback (INV-029) & EVT-001 ResyncRequired (INV-027)
    let open_h = fs
        .open(&ws1, &sess, "/app.rs", OpenFlags::read_write(), 0o644, 12)
        .unwrap();
    fast_path.write_at(open_h.id, 0, b"dirty_uncommitted").unwrap();

    let rolled = ver.rollback(main_br, snap1.commit_id, 13).unwrap();
    assert_eq!(rolled.epoch.0, 2);
    assert_eq!(hook.0.lock().as_slice(), &[(main_br, BranchEpoch(2))]);
    assert_eq!(
        fs.read_file(&ws1, &sess, "/app.rs").unwrap().as_ref(),
        b"fn main() { v1 }"
    );
    // Prior-epoch handle returns ESTALE on read, write, and flush (INV-029)
    assert_eq!(fast_path.read_at(open_h.id, 0, 4).unwrap_err(), FsError::StaleEpoch);
    assert_eq!(fast_path.write_at(open_h.id, 0, b"x").unwrap_err(), FsError::StaleEpoch);
    assert_eq!(fast_path.flush(open_h.id, 14).unwrap_err(), FsError::StaleEpoch);

    // watch_commits across rollback returns ResyncRequired (INV-027)
    assert_eq!(
        ver.watch_commits(main_br, last_seq, 10).unwrap_err(),
        FsError::ResyncRequired
    );
    let _ = c2;
}
