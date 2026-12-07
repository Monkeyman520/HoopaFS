use bytes::Bytes;
use fs_core::{
    AdvisoryLockKind, BackendCapabilities, BatchOp, BlobId, BlobState, BranchId, BranchMeta,
    CapabilitySet, ChangeFeedEntry, ChangeSummary, CommitId, CommitNode, CommitOutcome,
    ContainmentLevel, ContainmentPolicy, CoreConfig, FallocateMode, FilesystemProvider, FsError,
    FsResult, HoopaCore, InodeId, InodeMeta, LocationGeneration, LogicalLineageId,
    MetadataMemoryStats, MetadataStore, MutationPlan, ObjectRecord, OpenFlags,
    OperationId, PhysicalLocation, PoolCapacityStats, PoolId, PortabilityProfile, PosixLockRange,
    QuotaConfig, ReaddirCookie, ReaddirPage, ReserveClass, RetentionRoots, SeekWhence, Session,
    SessionId, SetAttr, SnapshotId, SnapshotMeta, SyncAnchor, ThrottleConfig, ThrottleMode,
    VolumeId, Workspace, WorkspaceId, XattrLimits, XattrSetFlags, now_unix_ns,
};
use fs_platform::{PassthroughConfig, PassthroughProvider};
use std::sync::Arc;
use tempfile::TempDir;

struct StubMeta;
impl MetadataStore for StubMeta {
    fn capabilities(&self) -> BackendCapabilities { BackendCapabilities::default() }
    fn pool_id(&self) -> PoolId { PoolId(1) }
    fn init_volume(&self, _: VolumeId, _: u32, _: u64) -> FsResult<(BranchId, CommitId)> {
        Ok((BranchId(1), CommitId(1)))
    }
    fn apply_plan(&self, _: MutationPlan) -> FsResult<CommitOutcome> { Err(FsError::NotSupported) }
    fn lookup_operation(&self, _: OperationId, _: [u8; 32]) -> FsResult<Option<CommitOutcome>> { Ok(None) }
    fn sync_durable(&self) -> FsResult<u64> { Ok(0) }
    fn get_inode(&self, _: BranchId, _: InodeId) -> FsResult<Option<InodeMeta>> { Ok(None) }
    fn get_inode_at_commit(&self, _: CommitId, _: InodeId) -> FsResult<Option<InodeMeta>> { Ok(None) }
    fn lookup_dentry(&self, _: BranchId, _: InodeId, _: &str) -> FsResult<Option<InodeId>> { Ok(None) }
    fn lookup_dentry_at_commit(&self, _: CommitId, _: InodeId, _: &str) -> FsResult<Option<InodeId>> { Ok(None) }
    fn readdir(&self, _: BranchId, _: InodeId, _: Option<&ReaddirCookie>, _: usize) -> FsResult<ReaddirPage> {
        Ok(ReaddirPage { entries: vec![], next_cookie: None })
    }
    fn readdir_at_commit(&self, _: CommitId, _: InodeId, _: Option<&ReaddirCookie>, _: usize) -> FsResult<ReaddirPage> {
        Ok(ReaddirPage { entries: vec![], next_cookie: None })
    }
    fn get_branch(&self, _: BranchId) -> FsResult<Option<BranchMeta>> { Ok(None) }
    fn list_branches(&self, _: VolumeId) -> FsResult<Vec<BranchMeta>> { Ok(vec![]) }
    fn get_commit(&self, _: CommitId) -> FsResult<Option<CommitNode>> { Ok(None) }
    fn get_snapshot(&self, _: SnapshotId) -> FsResult<Option<SnapshotMeta>> { Ok(None) }
    fn list_snapshots(&self, _: VolumeId) -> FsResult<Vec<SnapshotMeta>> { Ok(vec![]) }
    fn create_snapshot(&self, _: VolumeId, _: BranchId, _: String, _: bool, _: u64) -> FsResult<SnapshotMeta> { Err(FsError::NotSupported) }
    fn delete_snapshot(&self, _: SnapshotId) -> FsResult<()> { Err(FsError::NotSupported) }
    fn create_branch(&self, _: VolumeId, _: String, _: CommitId, _: u64) -> FsResult<BranchMeta> { Err(FsError::NotSupported) }
    fn delete_branch(&self, _: BranchId) -> FsResult<()> { Err(FsError::NotSupported) }
    fn rollback_branch(&self, _: BranchId, _: CommitId, _: u64) -> FsResult<BranchMeta> { Err(FsError::NotSupported) }
    fn publish_commit(&self, _: BranchId, _: Option<String>, _: ChangeSummary, _: u64) -> FsResult<CommitNode> { Err(FsError::NotSupported) }
    fn watch_commits(&self, _: BranchId, _: u64, _: usize) -> FsResult<Vec<ChangeFeedEntry>> { Ok(vec![]) }
    fn register_sync_anchor(&self, _: SyncAnchor) -> FsResult<()> { Ok(()) }
    fn remove_sync_anchor(&self, _: u64) -> FsResult<()> { Ok(()) }
    fn get_object(&self, _: BlobId) -> FsResult<Option<ObjectRecord>> { Ok(None) }
    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> { Ok(vec![]) }
    fn put_object(&self, _: ObjectRecord) -> FsResult<()> { Ok(()) }
    fn transition_object_state(&self, _: BlobId, _: BlobState, _: BlobState) -> FsResult<ObjectRecord> { Err(FsError::NotSupported) }
    fn update_object_location(&self, _: BlobId, _: LocationGeneration, _: PhysicalLocation) -> FsResult<ObjectRecord> { Err(FsError::NotSupported) }
    fn collect_retention_roots(&self, _: &[InodeId], _: &[BlobId]) -> FsResult<RetentionRoots> { Err(FsError::NotSupported) }
    fn capture_active_view(&self, _: BranchId) -> FsResult<u64> { Err(FsError::NotSupported) }
    fn restore_active_view(&self, _: BranchId, _: u64) -> FsResult<()> { Err(FsError::NotSupported) }
    fn drop_active_view(&self, _: u64) -> FsResult<()> { Ok(()) }
    fn promote_active_view(&self, _: BranchId, _: u64, _: String, _: u64) -> FsResult<SnapshotMeta> { Err(FsError::NotSupported) }
    fn allocate_ids(&self, _: u64) -> FsResult<u64> { Ok(1) }
    fn memory_stats(&self) -> MetadataMemoryStats { MetadataMemoryStats::default() }
    fn durable_revision(&self) -> u64 { 0 }
    fn active_revision(&self, _: BranchId) -> FsResult<u64> { Ok(0) }
    fn verify_integrity(&self) -> FsResult<Vec<String>> { Ok(vec![]) }
    fn list_volumes(&self) -> FsResult<Vec<VolumeId>> { Ok(vec![]) }
    fn list_commits(&self, _: VolumeId) -> FsResult<Vec<CommitNode>> { Ok(vec![]) }
    fn list_sync_anchors(&self, _: VolumeId) -> FsResult<Vec<SyncAnchor>> { Ok(vec![]) }
    fn publish_restored_commit(&self, _: VolumeId, _: BranchId, _: Vec<CommitId>, _: LogicalLineageId, _: Option<String>, _: u64) -> FsResult<CommitNode> { Err(FsError::NotSupported) }
}

struct StubBlob;
impl fs_core::BlobStore for StubBlob {
    fn capabilities(&self) -> BackendCapabilities { BackendCapabilities::default() }
    fn allocate_blob_id(&self) -> BlobId { BlobId(1) }
    fn write_blob(&self, _: BlobId, _: &[u8], _: ReserveClass) -> FsResult<PhysicalLocation> { Err(FsError::NotSupported) }
    fn sync_staged(&self) -> FsResult<()> { Ok(()) }
    fn read_blob(&self, _: &PhysicalLocation) -> FsResult<Bytes> { Err(FsError::NotSupported) }
    fn read_blob_range(&self, _: &PhysicalLocation, _: u64, _: usize) -> FsResult<Bytes> { Err(FsError::NotSupported) }
    fn verify_blob(&self, _: &PhysicalLocation) -> FsResult<()> { Ok(()) }
    fn delete_blob(&self, _: &PhysicalLocation) -> FsResult<()> { Ok(()) }
    fn capacity_stats(&self) -> PoolCapacityStats { PoolCapacityStats::default() }
}

struct TestHarness {
    _tmp: TempDir,
    root_dir: std::path::PathBuf,
    #[allow(dead_code)]
    outside_dir: std::path::PathBuf,
    outside_file: std::path::PathBuf,
    core: HoopaCore,
    provider: PassthroughProvider,
    ws: Workspace,
    sess: Session,
}

fn setup_harness(
    policy: ContainmentPolicy,
    xattr_limits: XattrLimits,
) -> Result<TestHarness, FsError> {
    let tmp = tempfile::tempdir().unwrap();
    let root_dir = tmp.path().join("root");
    let outside_dir = tmp.path().join("outside");
    std::fs::create_dir_all(&root_dir).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();
    let outside_file = outside_dir.join("secret.txt");
    std::fs::write(&outside_file, b"OUTSIDE_SECRET").unwrap();

    let meta = Arc::new(StubMeta);
    let blob = Arc::new(StubBlob);
    let core = HoopaCore::new(meta, blob, CoreConfig::default()).unwrap();
    let (branch_id, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let ws = core.open_workspace(
        WorkspaceId(10),
        VolumeId(1),
        branch_id,
        fs_core::ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(100), ws.id, "test-agent");

    let cfg = PassthroughConfig {
        root_path: root_dir.clone(),
        containment_policy: policy,
        xattr_limits,
    };
    let provider = PassthroughProvider::open(
        cfg,
        core.fast_path().clone(),
        core.caps().clone(),
        core.quota().clone(),
        core.throttle().clone(),
        core.handles().clone(),
    )?;

    Ok(TestHarness {
        _tmp: tmp,
        root_dir,
        outside_dir,
        outside_file,
        core,
        provider,
        ws,
        sess,
    })
}

#[test]
fn passthrough_capabilities_and_strict_policy_honesty() {
    #[cfg(target_os = "linux")]
    {
        let h = setup_harness(ContainmentPolicy::StrictKernelContainment, XattrLimits::default())
            .expect("Linux should support StrictKernelContainment via openat2");
        let caps = h.provider.capabilities();
        assert_eq!(caps.containment_level, ContainmentLevel::KernelAtomicOpenat2);
        assert!(caps.supports_hardlink);
        assert!(caps.supports_sparse);
        assert!(caps.supports_xattr);
        assert!(caps.supports_advisory_locks);
        assert!(!caps.supports_versioning);
        assert!(!caps.supports_mmap_under_strict_coherence);
    }

    #[cfg(not(target_os = "linux"))]
    {
        let err = match setup_harness(
            ContainmentPolicy::StrictKernelContainment,
            XattrLimits::default(),
        ) {
            Ok(_) => panic!("non-Linux must reject StrictKernelContainment"),
            Err(e) => e,
        };
        assert!(
            matches!(err, FsError::CapabilityUnsupported(_)),
            "expected CapabilityUnsupported, got {err:?}"
        );

        let h = setup_harness(ContainmentPolicy::BestEffort, XattrLimits::default())
            .expect("BestEffort should succeed");
        let caps = h.provider.capabilities();
        assert_eq!(
            caps.containment_level,
            ContainmentLevel::BestEffortHandleVerified
        );
        assert!(caps.supports_hardlink);
        assert!(caps.supports_advisory_locks);
        assert!(!caps.supports_versioning);
        #[cfg(target_os = "windows")]
        {
            assert!(caps.supports_sparse);
            assert!(!caps.supports_xattr);
        }
    }
}

#[test]
fn passthrough_root_containment_and_escape_rejection() {
    let h = setup_harness(ContainmentPolicy::BestEffort, XattrLimits::default()).unwrap();
    let p = &h.provider;
    let ws = &h.ws;
    let sess = &h.sess;
    let now = now_unix_ns();

    p.mkdir(ws, sess, "/sub", 0o755, now).unwrap();
    p.write_file(ws, sess, "/inside.txt", b"safe-data", now).unwrap();

    // Traversal escapes via `..`
    for bad in [
        "/../outside/secret.txt",
        "../outside/secret.txt",
        "/sub/../../outside/secret.txt",
        "..",
        "/..",
    ] {
        assert!(
            matches!(p.stat(ws, sess, bad), Err(FsError::NamespaceEscape(_))),
            "stat({bad:?}) should fail with NamespaceEscape"
        );
        assert!(
            matches!(p.open(ws, sess, bad, OpenFlags::read_only(), 0o644, now), Err(FsError::NamespaceEscape(_))),
            "open({bad:?}) should fail with NamespaceEscape"
        );
    }

    // Platform-specific symlink / magiclink / junction escapes
    #[cfg(target_os = "linux")]
    {
        use fs_core::NodeKind;
        // Relative symlink pointing outside root
        p.symlink(ws, sess, "/rel_escape", "../outside/secret.txt", now)
            .unwrap();
        assert!(matches!(
            p.stat(ws, sess, "/rel_escape"),
            Err(FsError::NamespaceEscape(_))
        ));
        assert!(matches!(
            p.read_file(ws, sess, "/rel_escape"),
            Err(FsError::NamespaceEscape(_))
        ));
        // lstat & readlink on the symlink itself still work safely
        assert_eq!(p.lstat(ws, sess, "/rel_escape").unwrap().kind, NodeKind::Symlink);
        assert_eq!(
            p.readlink(ws, sess, "/rel_escape").unwrap(),
            "../outside/secret.txt"
        );

        // Absolute symlink pointing to external file
        p.symlink(
            ws,
            sess,
            "/abs_escape",
            h.outside_file.to_str().unwrap(),
            now,
        )
        .unwrap();
        assert!(matches!(
            p.open(ws, sess, "/abs_escape", OpenFlags::read_only(), 0o644, now),
            Err(FsError::NamespaceEscape(_))
        ));

        // Magiclink escape via /proc/self/fd
        p.symlink(ws, sess, "/magic_escape", "/proc/self/fd/0", now)
            .unwrap();
        assert!(matches!(
            p.stat(ws, sess, "/magic_escape"),
            Err(FsError::NamespaceEscape(_))
        ));

        // Valid in-root relative symlink works!
        p.symlink(ws, sess, "/sub/valid_link", "../inside.txt", now)
            .unwrap();
        assert_eq!(
            p.read_file(ws, sess, "/sub/valid_link").unwrap().as_ref(),
            b"safe-data"
        );
    }

    #[cfg(target_os = "windows")]
    {
        // Drive letter, UNC, ADS, and backslash traversal escapes
        for bad in [
            "C:\\Windows\\System32\\drivers\\etc\\hosts",
            "\\\\localhost\\c$\\Windows",
            "inside.txt:ads_stream",
            "..\\outside\\secret.txt",
        ] {
            assert!(
                matches!(p.stat(ws, sess, bad), Err(FsError::NamespaceEscape(_))),
                "Windows path {bad:?} must fail with NamespaceEscape"
            );
        }

        // NTFS Junction pointing outside root (unprivileged via `mklink /J`)
        let junction_path = h.root_dir.join("ext_junction");
        let status = std::process::Command::new("cmd")
            .args([
                "/C",
                "mklink",
                "/J",
                junction_path.to_str().unwrap(),
                h.outside_dir.to_str().unwrap(),
            ])
            .status()
            .expect("spawn cmd mklink /J");
        assert!(status.success(), "mklink /J should succeed");

        assert!(matches!(
            p.stat(ws, sess, "/ext_junction"),
            Err(FsError::NamespaceEscape(_))
        ));
        assert!(matches!(
            p.read_file(ws, sess, "/ext_junction/secret.txt"),
            Err(FsError::NamespaceEscape(_))
        ));
    }

    // Outside sentinel file remains untouched
    assert_eq!(
        std::fs::read(&h.outside_file).unwrap(),
        b"OUTSIDE_SECRET"
    );
}

#[test]
fn passthrough_concurrent_toctou_rename_symlink_fuzz() {
    let h = Arc::new(setup_harness(ContainmentPolicy::BestEffort, XattrLimits::default()).unwrap());
    let now = now_unix_ns();
    h.provider.mkdir(&h.ws, &h.sess, "/a", 0o755, now).unwrap();
    h.provider.mkdir(&h.ws, &h.sess, "/b", 0o755, now).unwrap();
    h.provider
        .write_file(&h.ws, &h.sess, "/a/data.txt", b"hello", now)
        .unwrap();

    #[cfg(unix)]
    {
        let _ = std::os::unix::fs::symlink(&h.outside_file, h.root_dir.join("b/escape"));
    }

    let mut handles = Vec::new();
    for t in 0..4u64 {
        let h_clone = Arc::clone(&h);
        handles.push(std::thread::spawn(move || {
            for i in 0..100u64 {
                if t == 0 {
                    let _ = h_clone.provider.rename(&h_clone.ws, &h_clone.sess, "/a/data.txt", "/b/data.txt");
                    let _ = h_clone.provider.rename(&h_clone.ws, &h_clone.sess, "/b/data.txt", "/a/data.txt");
                } else {
                    let _ = h_clone.provider.read_file(&h_clone.ws, &h_clone.sess, "/a/data.txt");
                    let _ = h_clone.provider.read_file(&h_clone.ws, &h_clone.sess, "/b/escape");
                    let _ = h_clone.provider.stat(&h_clone.ws, &h_clone.sess, "/b/escape");
                    if i % 10 == 0 {
                        let _ = h_clone.provider.readdir(&h_clone.ws, &h_clone.sess, "/", None, 64);
                    }
                }
            }
        }));
    }
    for th in handles {
        th.join().unwrap();
    }
    assert_eq!(
        std::fs::read(&h.outside_file).unwrap(),
        b"OUTSIDE_SECRET"
    );
}

#[test]
fn passthrough_full_posix_inode_and_batch_ops() {
    let h = setup_harness(ContainmentPolicy::BestEffort, XattrLimits::default()).unwrap();
    let p = &h.provider;
    let ws = &h.ws;
    let sess = &h.sess;
    let now = now_unix_ns();

    let dir_ino = p.mkdir(ws, sess, "/work", 0o755, now).unwrap();
    let f_ino = p.create_in_dir(ws, sess, dir_ino, "alpha.txt", 0o644, now).unwrap();
    assert_eq!(p.lookup_child(ws, sess, dir_ino, "alpha.txt").unwrap(), f_ino);
    assert_eq!(p.lookup(ws, sess, "/work/alpha.txt").unwrap(), f_ino);

    let oh = p.open_inode(ws, sess, f_ino, OpenFlags::read_write(), now).unwrap();
    assert_eq!(p.write_at_scoped(ws, sess, oh.id, 0, b"hello ").unwrap(), 6);
    assert_eq!(
        p.writev_scoped(
            ws,
            sess,
            oh.id,
            6,
            &[Bytes::from_static(b"world"), Bytes::from_static(b"!")],
        )
        .unwrap(),
        6
    );
    p.flush_scoped(ws, sess, oh.id, now).unwrap();
    p.fsync_scoped(ws, sess, oh.id, now).unwrap();

    let st = p.stat_handle_scoped(ws, sess, oh.id).unwrap();
    assert_eq!(st.size, 12);
    assert_eq!(
        p.read_at_scoped(ws, sess, oh.id, 0, 12).unwrap().as_ref(),
        b"hello world!"
    );
    let slices = p
        .readv_scoped(ws, sess, oh.id, &[(0, 5), (6, 6)])
        .unwrap();
    assert_eq!(slices[0].as_ref(), b"hello");
    assert_eq!(slices[1].as_ref(), b"world!");
    p.close_scoped(ws, sess, oh.id, now).unwrap();

    // Setattr & truncate
    let st2 = p
        .setattr_inode(
            ws,
            sess,
            f_ino,
            SetAttr {
                atime_ns: Some(1_700_000_000_000_000_000),
                mtime_ns: Some(1_700_000_000_000_000_000),
                ..Default::default()
            },
            Some(5),
            now,
        )
        .unwrap();
    assert_eq!(st2.size, 5);
    assert_eq!(p.read_file(ws, sess, "/work/alpha.txt").unwrap().as_ref(), b"hello");

    // Readdir pagination
    p.create_in_dir(ws, sess, dir_ino, "beta.txt", 0o644, now).unwrap();
    p.create_in_dir(ws, sess, dir_ino, "gamma.txt", 0o644, now).unwrap();
    let page1 = p.readdir_inode(ws, sess, dir_ino, None, 2).unwrap();
    assert_eq!(page1.entries.len(), 2);
    assert!(page1.next_cookie.is_some());
    let page2 = p
        .readdir_inode(ws, sess, dir_ino, page1.next_cookie.as_ref(), 2)
        .unwrap();
    assert_eq!(page2.entries.len(), 1);
    assert!(page2.next_cookie.is_none());

    // Batch with rollback on failure
    let batch_err = p
        .apply_batch(
            ws,
            sess,
            vec![
                BatchOp::CreateDir {
                    path: "/batch_dir".into(),
                    mode: 0o755,
                },
                BatchOp::WriteFile {
                    path: "/work/alpha.txt".into(),
                    data: b"mutated".to_vec(),
                },
                BatchOp::Unlink {
                    path: "/does_not_exist".into(),
                },
            ],
            now,
        )
        .unwrap_err();
    assert!(matches!(batch_err, FsError::NotFound));
    assert!(matches!(p.stat(ws, sess, "/batch_dir"), Err(FsError::NotFound)));
    assert_eq!(p.read_file(ws, sess, "/work/alpha.txt").unwrap().as_ref(), b"hello");

    // Successful batch
    p.apply_batch(
        ws,
        sess,
        vec![
            BatchOp::CreateDir {
                path: "/batch_dir".into(),
                mode: 0o755,
            },
            BatchOp::WriteFile {
                path: "/batch_dir/ok.txt".into(),
                data: b"batch-ok".to_vec(),
            },
        ],
        now,
    )
    .unwrap();
    assert_eq!(p.read_file(ws, sess, "/batch_dir/ok.txt").unwrap().as_ref(), b"batch-ok");
    p.fsync_dir(ws, sess, "/batch_dir").unwrap();
    p.fsync_dir_inode(ws, sess, dir_ino).unwrap();

    // Rename, unlink, rmdir via path and *_in_dir
    p.rename_in_dir(ws, sess, dir_ino, "beta.txt", dir_ino, "beta_renamed.txt")
        .unwrap();
    assert!(matches!(
        p.lookup_child(ws, sess, dir_ino, "beta.txt"),
        Err(FsError::NotFound)
    ));
    assert!(p.lookup_child(ws, sess, dir_ino, "beta_renamed.txt").is_ok());
    p.unlink_in_dir(ws, sess, dir_ino, "beta_renamed.txt").unwrap();
    p.unlink(ws, sess, "/batch_dir/ok.txt").unwrap();
    p.rmdir(ws, sess, "/batch_dir").unwrap();
    let sub_dir = p.mkdir_in_dir(ws, sess, dir_ino, "sub", 0o755, now).unwrap();
    assert!(p.stat_inode(ws, sess, sub_dir).is_ok());
    p.rmdir_in_dir(ws, sess, dir_ino, "sub").unwrap();

    // PortabilityProfile::Portable checks
    let mut portable_ws = ws.clone();
    portable_ws.namespace.portability = PortabilityProfile::Portable;
    assert!(matches!(
        p.create_file(&portable_ws, sess, "/CON.txt", 0o644, now),
        Err(FsError::PortabilityViolation(_))
    ));
    assert!(matches!(
        p.create_in_dir(&portable_ws, sess, dir_ino, "ALPHA.TXT", 0o644, now),
        Err(FsError::PortabilityViolation(_))
    ));
}

#[test]
fn passthrough_hardlink_fs009() {
    let h = setup_harness(ContainmentPolicy::BestEffort, XattrLimits::default()).unwrap();
    let p = &h.provider;
    let ws = &h.ws;
    let sess = &h.sess;
    let now = now_unix_ns();

    p.mkdir(ws, sess, "/dir", 0o755, now).unwrap();
    let orig_ino = p.create_file(ws, sess, "/a.txt", 0o644, now).unwrap();
    p.write_file(ws, sess, "/a.txt", b"shared-inode", now).unwrap();

    p.link(ws, sess, "/a.txt", "/b.txt").unwrap();
    let b_stat = p.stat(ws, sess, "/b.txt").unwrap();
    assert_eq!(b_stat.id, orig_ino);
    assert_eq!(b_stat.nlink, 2);

    let root_ino = fs_core::ROOT_INODE_ID;
    let c_stat = p.link_in_dir(ws, sess, orig_ino, root_ino, "c.txt").unwrap();
    assert_eq!(c_stat.id, orig_ino);
    assert_eq!(c_stat.nlink, 3);

    // Unlink original path: remaining hardlink keeps data & same inode alive
    p.unlink(ws, sess, "/a.txt").unwrap();
    assert_eq!(p.stat_inode(ws, sess, orig_ino).unwrap().nlink, 2);
    assert_eq!(p.read_file(ws, sess, "/b.txt").unwrap().as_ref(), b"shared-inode");

    // Directory hardlinks must fail with EPERM / PermissionDenied
    let dir_err = p.link(ws, sess, "/dir", "/dir_link").unwrap_err();
    assert!(matches!(dir_err, FsError::PermissionDenied(_)));
}

#[test]
fn passthrough_sparse_fs012() {
    let h = setup_harness(ContainmentPolicy::BestEffort, XattrLimits::default()).unwrap();
    let p = &h.provider;
    let ws = &h.ws;
    let sess = &h.sess;
    let now = now_unix_ns();

    let ino = p.create_file(ws, sess, "/sparse.bin", 0o644, now).unwrap();
    let total_size = 256 * 1024usize;
    let payload = vec![0xABu8; total_size];
    p.write_file(ws, sess, "/sparse.bin", &payload, now).unwrap();

    // Punch a 64 KiB hole in the middle [64 KiB .. 128 KiB)
    p.punch_hole(ws, sess, "/sparse.bin", 64 * 1024, 64 * 1024, now)
        .unwrap();

    let st = p.stat_inode(ws, sess, ino).unwrap();
    assert_eq!(st.size, total_size as u64);

    let read_back = p.read_file(ws, sess, "/sparse.bin").unwrap();
    assert_eq!(read_back.len(), total_size);
    assert!(read_back[..64 * 1024].iter().all(|&b| b == 0xAB));
    assert!(read_back[64 * 1024..128 * 1024].iter().all(|&b| b == 0));
    assert!(read_back[128 * 1024..].iter().all(|&b| b == 0xAB));

    // SEEK_HOLE / SEEK_DATA
    let hole_pos = p.lseek_hole(ws, sess, ino, 0, SeekWhence::Hole).unwrap();
    assert!(
        hole_pos <= 64 * 1024 || hole_pos == total_size as u64,
        "hole_pos={hole_pos}"
    );
    if hole_pos < total_size as u64 {
        let data_pos = p
            .lseek_hole(ws, sess, ino, hole_pos, SeekWhence::Data)
            .unwrap();
        assert!(data_pos >= 128 * 1024 || data_pos > hole_pos);
    }

    // Offset >= EOF must return ENXIO (InvalidArgument)
    assert!(matches!(
        p.lseek_hole(ws, sess, ino, total_size as u64, SeekWhence::Data),
        Err(FsError::InvalidArgument(_))
    ));

    // Allocate extending file size
    p.fallocate_inode(
        ws,
        sess,
        ino,
        FallocateMode::Allocate,
        total_size as u64,
        4096,
        now,
    )
    .unwrap();
    assert_eq!(
        p.stat_inode(ws, sess, ino).unwrap().size,
        (total_size + 4096) as u64
    );
}

#[test]
fn passthrough_xattr_fs013() {
    let limits = XattrLimits {
        max_key_len: 32,
        max_value_len: 128,
        max_attrs_per_inode: 2,
    };
    let h = setup_harness(ContainmentPolicy::BestEffort, limits).unwrap();
    let p = &h.provider;
    let ws = &h.ws;
    let sess = &h.sess;
    let now = now_unix_ns();

    let ino = p.create_file(ws, sess, "/xfile.txt", 0o644, now).unwrap();

    #[cfg(target_os = "windows")]
    {
        assert!(matches!(
            p.setxattr(ws, sess, "/xfile.txt", "user.k", b"v", XattrSetFlags::Default, now),
            Err(FsError::NotSupported)
        ));
        assert!(matches!(
            p.getxattr_inode(ws, sess, ino, "user.k"),
            Err(FsError::NotSupported)
        ));
        assert!(matches!(
            p.listxattr(ws, sess, "/xfile.txt"),
            Err(FsError::NotSupported)
        ));
        assert!(matches!(
            p.removexattr_inode(ws, sess, ino, "user.k", now),
            Err(FsError::NotSupported)
        ));
    }

    #[cfg(target_os = "linux")]
    {
        // On Linux tmpfs/ext4 user.* xattrs work; if host fs rejects user.* (e.g. restricted mount), skip cleanly.
        match p.setxattr(
            ws,
            sess,
            "/xfile.txt",
            "user.k1",
            b"val1",
            XattrSetFlags::Create,
            now,
        ) {
            Err(FsError::NotSupported) => return,
            other => other.unwrap(),
        }
        assert_eq!(
            p.getxattr_inode(ws, sess, ino, "user.k1").unwrap(),
            b"val1"
        );
        // XATTR_CREATE fails on duplicate
        assert!(matches!(
            p.setxattr(ws, sess, "/xfile.txt", "user.k1", b"v2", XattrSetFlags::Create, now),
            Err(FsError::AlreadyExists)
        ));
        // XATTR_REPLACE updates existing
        p.setxattr_inode(ws, sess, ino, "user.k1", b"val1_new", XattrSetFlags::Replace, now)
            .unwrap();
        assert_eq!(p.getxattr(ws, sess, "/xfile.txt", "user.k1").unwrap(), b"val1_new");

        // XattrLimits enforcement
        let long_key = "user.".to_string() + &"k".repeat(40);
        assert!(matches!(
            p.setxattr(ws, sess, "/xfile.txt", &long_key, b"v", XattrSetFlags::Default, now),
            Err(FsError::InvalidArgument(_))
        ));
        assert!(matches!(
            p.setxattr(ws, sess, "/xfile.txt", "user.big", &[1u8; 256], XattrSetFlags::Default, now),
            Err(FsError::QuotaExceeded(_))
        ));
        p.setxattr(ws, sess, "/xfile.txt", "user.k2", b"v2", XattrSetFlags::Create, now)
            .unwrap();
        assert!(matches!(
            p.setxattr(ws, sess, "/xfile.txt", "user.k3", b"v3", XattrSetFlags::Create, now),
            Err(FsError::QuotaExceeded(_))
        ));

        let list = p.listxattr_inode(ws, sess, ino).unwrap();
        assert_eq!(list, vec!["user.k1".to_string(), "user.k2".to_string()]);
        p.removexattr(ws, sess, "/xfile.txt", "user.k1", now).unwrap();
        assert!(matches!(
            p.getxattr(ws, sess, "/xfile.txt", "user.k1"),
            Err(FsError::NotFound)
        ));
    }
}

#[test]
fn passthrough_advisory_locks_fs014() {
    let h = setup_harness(ContainmentPolicy::BestEffort, XattrLimits::default()).unwrap();
    let p = &h.provider;
    let ws = &h.ws;
    let sess = &h.sess;
    let now = now_unix_ns();

    p.create_file(ws, sess, "/lock.txt", 0o644, now).unwrap();
    p.link(ws, sess, "/lock.txt", "/lock_hardlink.txt").unwrap();

    let h1 = p.open(ws, sess, "/lock.txt", OpenFlags::read_write(), 0o644, now).unwrap();
    let h2 = p
        .open(ws, sess, "/lock_hardlink.txt", OpenFlags::read_write(), 0o644, now)
        .unwrap();

    p.flock(ws, sess, h1.id, AdvisoryLockKind::Shared, true).unwrap();
    p.flock(ws, sess, h2.id, AdvisoryLockKind::Shared, true).unwrap();
    assert!(matches!(
        p.flock(ws, sess, h1.id, AdvisoryLockKind::Exclusive, true),
        Err(FsError::WouldBlock(_))
    ));

    // Range lock across hardlink paths shares same (branch_id, inode_id)
    p.setlk(
        ws,
        sess,
        h1.id,
        PosixLockRange {
            kind: AdvisoryLockKind::Exclusive,
            start: 0,
            len: Some(64),
            owner_id: 1,
            pid: 10,
        },
    )
    .unwrap();
    let conflict = p
        .getlk(
            ws,
            sess,
            h2.id,
            PosixLockRange {
                kind: AdvisoryLockKind::Shared,
                start: 32,
                len: Some(16),
                owner_id: 2,
                pid: 20,
            },
        )
        .unwrap()
        .expect("should detect conflict on hardlinked inode");
    assert_eq!(conflict.start, 0);

    // Closing h1 automatically releases h1's flock and range locks
    p.close_scoped(ws, sess, h1.id, now).unwrap();
    p.flock(ws, sess, h2.id, AdvisoryLockKind::Exclusive, true).unwrap();
    p.close_scoped(ws, sess, h2.id, now).unwrap();
}

#[test]
fn passthrough_security_quota_throttle_and_revocation_inv021() {
    let h = setup_harness(ContainmentPolicy::BestEffort, XattrLimits::default()).unwrap();
    let p = &h.provider;
    let ws = &h.ws;
    let sess = &h.sess;
    let now = now_unix_ns();

    let ino = p.create_file(ws, sess, "/sec.txt", 0o644, now).unwrap();
    let oh = p.open_inode(ws, sess, ino, OpenFlags::read_write(), now).unwrap();
    p.write_at_scoped(ws, sess, oh.id, 0, b"abc").unwrap();

    // Cross-workspace session mismatch rejected
    let other_sess = Session {
        id: SessionId(999),
        workspace_id: WorkspaceId(999),
        caller_identity: "intruder".into(),
    };
    assert!(matches!(
        p.stat(ws, &other_sess, "/sec.txt"),
        Err(FsError::PermissionDenied(_))
    ));
    assert!(matches!(
        p.read_at_scoped(ws, &other_sess, oh.id, 0, 3),
        Err(FsError::PermissionDenied(_))
    ));

    // Read-only workspace denies mutations
    let mut ro_ws = ws.clone();
    ro_ws.capabilities = CapabilitySet::read_only();
    assert!(matches!(
        p.create_file(&ro_ws, sess, "/nope.txt", 0o644, now),
        Err(FsError::PermissionDenied(_))
    ));

    // Throttle enforcement on handle and metadata ops (SEC-008, INV-021)
    h.core.throttle().register_workspace(
        ws.id,
        ThrottleConfig {
            read_iops: Some(1),
            burst_ops: Some(1),
            mode: ThrottleMode::Reject,
            ..Default::default()
        },
    );
    assert!(p.read_at_scoped(ws, sess, oh.id, 0, 3).is_ok());
    assert!(matches!(
        p.read_at_scoped(ws, sess, oh.id, 0, 3),
        Err(FsError::RateLimited(_))
    ));
    assert!(matches!(
        p.stat(ws, sess, "/sec.txt"),
        Err(FsError::RateLimited(_))
    ));
    h.core.throttle().clear_workspace(ws.id);

    // Capability revocation blocks even already-open handle fast path!
    h.core.caps().revoke_session(sess.id);
    assert!(matches!(
        p.read_at_scoped(ws, sess, oh.id, 0, 3),
        Err(FsError::PermissionDenied(_))
    ));
    assert!(matches!(
        p.write_at_scoped(ws, sess, oh.id, 0, b"xyz"),
        Err(FsError::PermissionDenied(_))
    ));
    assert!(matches!(
        p.stat_handle_scoped(ws, sess, oh.id),
        Err(FsError::PermissionDenied(_))
    ));
    assert!(matches!(
        p.stat(ws, sess, "/sec.txt"),
        Err(FsError::PermissionDenied(_))
    ));
}
