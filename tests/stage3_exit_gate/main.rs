use axum::body::Body;
use axum::http::{Request, StatusCode};
use fs_cli::run_cli_args;
use fs_core::{
    CapabilitySet, DurabilityMode, FilesystemProfile, FrozenLower, FsError,
    INLINE_THRESHOLD_DEFAULT, LayoutConfig, PoolId,
    PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId, SetAttr,
    SyncAnchor, VolumeId, WorkspaceId,
};
use fs_image::{
    BackupLayoutKind, ExportOptions, FEATURE_P1_INCREMENTAL, GitDependencyKind, ImageViewSelector,
    PfsEntry, PfsEntryKind, PfsHeader, PfsManifest, PfsMetadata, PfsTree, PortableImageLower,
    RestoreOptions, TargetHostPlatform, create_native_backup, export_branch, export_directory,
    export_pool, export_snapshot, export_volume, export_workspace, host_symlinks_supported,
    inspect_image, restore_native_backup, restore_to_directory, restore_to_pool,
    validate_tree_portability, verify_image, verify_native_backup, write_pfs_atomic,
};
use fs_server::mcp::JsonRpcResponse;
use fs_server::{DaemonState, ServerConfig, build_router};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use tempfile::tempdir;
use tower::ServiceExt;

fn run_git(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(cwd)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed in {}: stdout={} stderr={}",
        args,
        cwd.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).to_string()
}

fn init_git_repo(repo: &Path, file_name: &str, v1: &str, dirty: &str, untracked: &str) {
    fs::create_dir_all(repo).unwrap();
    run_git(repo, &["init"]);
    run_git(repo, &["config", "user.name", "HoopaFS Test"]);
    run_git(repo, &["config", "user.email", "test@hoopafs.local"]);
    fs::write(repo.join(file_name), v1).unwrap();
    run_git(repo, &["add", "."]);
    run_git(repo, &["commit", "-m", "initial commit"]);
    fs::write(repo.join(file_name), dirty).unwrap();
    fs::write(repo.join("untracked.txt"), untracked).unwrap();
}

#[test]
fn stage3_inv_014_multi_granularity_pfs_export_and_cross_backend_atomic_restore() {
    let tmp = tempdir().unwrap();
    let src_core = open_pool(
        StorageBackendKind::Pack {
            path: tmp.path().join("src_pack"),
            meta_kind: MetadataBackendKind::RouteD {
                checkpoint_every: 32,
            },
            segment_size_bytes: 16 * 1024 * 1024,
        },
        PoolOpenOptions {
            pool_id: PoolId(101),
            profile: FilesystemProfile::DurableStorage,
            durability: DurabilityMode::Durable,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig::default(),
            l1_cache_bytes: 4 * 1024 * 1024,
        },
    )
    .unwrap();

    // Populate 2 volumes with branches, snapshots, symlinks, executable bits, and sync anchors
    let (v1_main, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (v2_main, _) = src_core.init_volume(VolumeId(2), 0o755).unwrap();

    let ws1 = src_core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        v1_main,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let s1 = src_core.new_session(SessionId(1), WorkspaceId(1), "s1");
    src_core.fs().mkdir(&ws1, &s1, "/bin", 0o755, 10).unwrap();
    src_core
        .fs()
        .write_file(&ws1, &s1, "/bin/tool.sh", b"#!/bin/sh\necho tool\n", 11)
        .unwrap();
    src_core
        .fs()
        .set_attr(
            &ws1,
            &s1,
            "/bin/tool.sh",
            SetAttr {
                mode: Some(0o755),
                ..Default::default()
            },
            12,
        )
        .unwrap();
    src_core
        .fs()
        .symlink(&ws1, &s1, "/bin/cur", "tool.sh", 13)
        .unwrap();
    let snap1 = src_core
        .ver()
        .create_snapshot(VolumeId(1), v1_main, "release-1".into(), true, 14)
        .unwrap();
    src_core
        .meta()
        .register_sync_anchor(SyncAnchor {
            anchor_id: 901,
            volume_id: VolumeId(1),
            commit_id: snap1.commit_id,
            label: "anchor-r1".into(),
        })
        .unwrap();
    let feat1 = src_core
        .ver()
        .create_branch(VolumeId(1), "feat".into(), snap1.commit_id, 15)
        .unwrap();
    let ws1_feat = src_core.open_workspace(
        WorkspaceId(2),
        VolumeId(1),
        feat1.id,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let s1_feat = src_core.new_session(SessionId(2), WorkspaceId(2), "s1-feat");
    src_core
        .fs()
        .write_file(&ws1_feat, &s1_feat, "/bin/feat.txt", b"feat-data", 16)
        .unwrap();

    let ws2 = src_core.open_workspace(
        WorkspaceId(3),
        VolumeId(2),
        v2_main,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let s2 = src_core.new_session(SessionId(3), WorkspaceId(3), "s2");
    src_core
        .fs()
        .write_file(&ws2, &s2, "/v2.txt", b"volume-two", 17)
        .unwrap();

    let opts = ExportOptions::default();
    let p_snap = tmp.path().join("snap.pfs");
    let p_branch = tmp.path().join("branch.pfs");
    let p_ws = tmp.path().join("ws.pfs");
    let p_vol = tmp.path().join("vol1.pfs");
    let p_pool = tmp.path().join("pool.pfs");
    let p_dir = tmp.path().join("dir.pfs");

    let host_dir = tmp.path().join("host_dir");
    fs::create_dir_all(&host_dir).unwrap();
    fs::write(host_dir.join("h.txt"), b"host").unwrap();

    export_snapshot(&src_core, VolumeId(1), snap1.id, &p_snap, &opts).unwrap();
    export_branch(&src_core, VolumeId(1), feat1.id, &p_branch, &opts).unwrap();
    export_workspace(src_core.fs().as_ref(), &ws1_feat, &s1_feat, &p_ws, &opts).unwrap();
    export_volume(&src_core, VolumeId(1), &p_vol, &opts).unwrap();
    export_pool(&src_core, &p_pool, &opts).unwrap();
    export_directory(&host_dir, &p_dir, &opts).unwrap();

    // Restore full Pool .pfs across Memory, Pack(RouteC), DualRegionImage, and RedbSingleFile
    let targets = vec![
        open_pool(
            StorageBackendKind::Memory,
            PoolOpenOptions {
                profile: FilesystemProfile::EphemeralAgent,
                durability: DurabilityMode::Volatile,
                ..Default::default()
            },
        )
        .unwrap(),
        open_pool(
            StorageBackendKind::Pack {
                path: tmp.path().join("dst_rc_pack"),
                meta_kind: MetadataBackendKind::RouteC {
                    max_chain_depth: Some(4),
                },
                segment_size_bytes: 16 * 1024 * 1024,
            },
            PoolOpenOptions::default(),
        )
        .unwrap(),
        open_pool(
            StorageBackendKind::DualRegionImage {
                path: tmp.path().join("dst_dual.img"),
            },
            PoolOpenOptions::default(),
        )
        .unwrap(),
        open_pool(
            StorageBackendKind::RedbSingleFile {
                path: tmp.path().join("dst_redb.img"),
                inline_threshold: Some(INLINE_THRESHOLD_DEFAULT),
            },
            PoolOpenOptions::default(),
        )
        .unwrap(),
    ];

    for dst in targets {
        let rep = restore_to_pool(&p_pool, &dst, &RestoreOptions::default()).unwrap();
        assert_eq!(rep.restored_volumes, vec![VolumeId(1), VolumeId(2)]);
        assert_eq!(rep.restored_snapshots, 1);
        assert_eq!(rep.restored_sync_anchors, 1);

        let v1_branches = dst.meta().list_branches(VolumeId(1)).unwrap();
        let feat_br = v1_branches.iter().find(|b| b.name == "feat").unwrap();
        let r_ws = dst.open_workspace(
            WorkspaceId(50),
            VolumeId(1),
            feat_br.id,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let r_sess = dst.new_session(SessionId(50), WorkspaceId(50), "verify");
        assert_eq!(
            dst.fs().read_file(&r_ws, &r_sess, "/bin/feat.txt").unwrap().as_ref(),
            b"feat-data"
        );
        assert_eq!(
            dst.fs().lstat(&r_ws, &r_sess, "/bin/tool.sh").unwrap().mode & 0o777,
            0o755
        );
        assert_eq!(
            dst.fs().readlink(&r_ws, &r_sess, "/bin/cur").unwrap(),
            "tool.sh"
        );

        let v2_br = dst.meta().list_branches(VolumeId(2)).unwrap()[0].id;
        let r_ws2 = dst.open_workspace(
            WorkspaceId(51),
            VolumeId(2),
            v2_br,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let r_sess2 = dst.new_session(SessionId(51), WorkspaceId(51), "verify2");
        assert_eq!(
            dst.fs().read_file(&r_ws2, &r_sess2, "/v2.txt").unwrap().as_ref(),
            b"volume-two"
        );
        assert_eq!(dst.meta().list_sync_anchors(VolumeId(1)).unwrap().len(), 1);
    }

    // Corrupt .pfs restore fails before touching existing Memory pool state (INV-014)
    let guard_pool = open_pool(
        StorageBackendKind::Memory,
        PoolOpenOptions {
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Volatile,
            ..Default::default()
        },
    )
    .unwrap();
    let mut raw = fs::read(&p_branch).unwrap();
    let hdr = PfsHeader::from_bytes(&raw).unwrap();
    raw[hdr.data_offset as usize] ^= 0x55;
    let bad_pfs = tmp.path().join("bad_branch.pfs");
    fs::write(&bad_pfs, &raw).unwrap();
    assert!(matches!(
        restore_to_pool(&bad_pfs, &guard_pool, &RestoreOptions::default()),
        Err(FsError::CorruptionDetected(_))
    ));
    assert!(guard_pool.meta().list_volumes().unwrap().is_empty());
}

#[test]
fn stage3_inv_026_031_lazy_mount_and_adversarial_rejection() {
    let tmp = tempdir().unwrap();
    let src = tmp.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let mut big = vec![0x42u8; 300 * 1024];
    for (i, b) in big.iter_mut().enumerate() {
        *b = ((i * 31) % 251) as u8;
    }
    fs::write(src.join("weights.bin"), &big).unwrap();

    let pfs = tmp.path().join("weights.pfs");
    export_directory(&src, &pfs, &ExportOptions::default()).unwrap();
    verify_image(&pfs).unwrap();

    // Cold Lazy Mount reads 0 unread data bytes
    let lower = PortableImageLower::open(&pfs, ImageViewSelector::Default).unwrap();
    assert_eq!(lower.telemetry().data_bytes_read, 0);
    let ino = lower.lookup(ROOT_INODE_ID, "weights.bin").unwrap().unwrap();
    let slice = lower.read_range(ino, 150 * 1024, 4096).unwrap();
    assert_eq!(slice.as_ref(), &big[150 * 1024..150 * 1024 + 4096]);
    assert!(lower.telemetry().block_verifications >= 1);

    // 1-byte tamper in block 2: block 0 stays valid, block 2 fails O(log N) verification immediately (INV-031)
    let raw = fs::read(&pfs).unwrap();
    let hdr = PfsHeader::from_bytes(&raw).unwrap();
    let mut tampered = raw.clone();
    tampered[hdr.data_offset as usize + 2 * 64 * 1024 + 17] ^= 0x80;
    let tampered_pfs = tmp.path().join("tampered.pfs");
    fs::write(&tampered_pfs, &tampered).unwrap();

    let t_lower = PortableImageLower::open(&tampered_pfs, ImageViewSelector::Default).unwrap();
    let t_ino = t_lower.lookup(ROOT_INODE_ID, "weights.bin").unwrap().unwrap();
    assert_eq!(t_lower.read_range(t_ino, 0, 1024).unwrap().as_ref(), &big[..1024]);
    assert!(matches!(
        t_lower.read_range(t_ino, 2 * 64 * 1024, 1024),
        Err(FsError::CorruptionDetected(_))
    ));

    // Adversarial rejection (INV-026):
    // 1. Unknown incompat_features
    let mut bad_feat_hdr = hdr;
    bad_feat_hdr.incompat_features |= FEATURE_P1_INCREMENTAL;
    let mut bad_feat = raw.clone();
    bad_feat[..176].copy_from_slice(&bad_feat_hdr.to_bytes());
    let bad_feat_pfs = tmp.path().join("bad_feat.pfs");
    fs::write(&bad_feat_pfs, &bad_feat).unwrap();
    assert!(matches!(
        PortableImageLower::open(&bad_feat_pfs, ImageViewSelector::Default),
        Err(FsError::IncompatibleFormat(_))
    ));

    // 2. Truncated file
    let trunc_pfs = tmp.path().join("trunc.pfs");
    fs::write(&trunc_pfs, &raw[..raw.len() - 10]).unwrap();
    assert!(matches!(
        PortableImageLower::open(&trunc_pfs, ImageViewSelector::Default),
        Err(FsError::CorruptionDetected(_))
    ));

    // 3. Manifest length bomb
    let mut bomb_hdr = hdr;
    bomb_hdr.manifest_len = u64::MAX / 2;
    let mut bomb = raw.clone();
    bomb[..176].copy_from_slice(&bomb_hdr.to_bytes());
    let bomb_pfs = tmp.path().join("bomb.pfs");
    fs::write(&bomb_pfs, &bomb).unwrap();
    assert!(matches!(
        PortableImageLower::open(&bomb_pfs, ImageViewSelector::Default),
        Err(FsError::CorruptionDetected(_))
    ));

    // 4. Path traversal inside manifest/metadata
    let evil_manifest = PfsManifest {
        scope: fs_image::ImageScope::Directory {
            source_label: "evil".into(),
        },
        portability: PortabilityProfile::Native,
        created_ns: 1,
        total_logical_bytes: 4,
        total_unique_data_bytes: 4,
        views: Vec::new(),
        portability_diagnostics: Vec::new(),
        git_report: Default::default(),
        compressed_blocks: Vec::new(),
    };
    let evil_meta = PfsMetadata {
        trees: vec![PfsTree {
            tree_id: 1,
            volume_id: None,
            branch_id: None,
            branch_name: None,
            snapshot_id: None,
            snapshot_name: None,
            commit_id: None,
            entries: vec![PfsEntry {
                nlink: 1,
                canonical_inode_id: None,
                xattrs: std::collections::BTreeMap::new(),
                path: "../escape.txt".into(),
                kind: PfsEntryKind::File,
                mode: 0o644,
                uid: 0,
                gid: 0,
                size: 0,
                atime_ns: 1,
                mtime_ns: 1,
                ctime_ns: 1,
                extents: Vec::new(),
                symlink_target: None,
            }],
        }],
        volumes: Vec::new(),
    };
    let evil_pfs = tmp.path().join("evil.pfs");
    write_pfs_atomic(&evil_pfs, &evil_manifest, &evil_meta, b"evil").unwrap();
    assert!(matches!(
        PortableImageLower::open(&evil_pfs, ImageViewSelector::Default),
        Err(FsError::CorruptionDetected(_))
    ));
}

#[test]
fn stage3_img_009_native_backup_all_persistent_layouts() {
    let tmp = tempdir().unwrap();
    let layouts = vec![
        (
            "route_d_pack",
            BackupLayoutKind::RouteDPack,
            tmp.path().join("rd_pack"),
            StorageBackendKind::Pack {
                path: tmp.path().join("rd_pack"),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 16,
                },
                segment_size_bytes: 16 * 1024 * 1024,
            },
        ),
        (
            "route_c_dir",
            BackupLayoutKind::RouteCLocalDir,
            tmp.path().join("rc_dir"),
            StorageBackendKind::LocalDir {
                path: tmp.path().join("rc_dir"),
                meta_kind: MetadataBackendKind::RouteC {
                    max_chain_depth: Some(4),
                },
            },
        ),
        (
            "dual_region",
            BackupLayoutKind::DualRegionImage,
            tmp.path().join("dual.img"),
            StorageBackendKind::DualRegionImage {
                path: tmp.path().join("dual.img"),
            },
        ),
        (
            "redb_single",
            BackupLayoutKind::RedbSingleFile,
            tmp.path().join("redb.img"),
            StorageBackendKind::RedbSingleFile {
                path: tmp.path().join("redb.img"),
                inline_threshold: Some(INLINE_THRESHOLD_DEFAULT),
            },
        ),
    ];

    for (label, b_layout, pool_path, kind) in layouts {
        {
            let core = open_pool(kind.clone(), PoolOpenOptions::default()).unwrap();
            let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
            let ws = core.open_workspace(
                WorkspaceId(1),
                VolumeId(1),
                br,
                ROOT_INODE_ID,
                PortabilityProfile::Portable,
                CapabilitySet::read_write(),
                QuotaConfig::default(),
                false,
            );
            let sess = core.new_session(SessionId(1), WorkspaceId(1), "bkp");
            core.fs()
                .write_file(&ws, &sess, "/state.txt", format!("ok-{label}").as_bytes(), 1)
                .unwrap();
            core.ver()
                .create_snapshot(VolumeId(1), br, "s1".into(), true, 2)
                .unwrap();
            core.blob().sync_staged().unwrap();
            core.meta().sync_durable().unwrap();
        }

        let bkp_dir = tmp.path().join(format!("bkp_{label}"));
        let manifest = create_native_backup(&pool_path, b_layout, &bkp_dir, None).unwrap();
        verify_native_backup(&bkp_dir).unwrap();

        let restored_path = tmp.path().join(format!("restored_{label}"));
        restore_native_backup(&bkp_dir, &restored_path, false).unwrap();

        let restored_kind = match b_layout {
            BackupLayoutKind::RouteDPack => StorageBackendKind::Pack {
                path: restored_path.clone(),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 16,
                },
                segment_size_bytes: 16 * 1024 * 1024,
            },
            BackupLayoutKind::RouteCLocalDir => StorageBackendKind::LocalDir {
                path: restored_path.clone(),
                meta_kind: MetadataBackendKind::RouteC {
                    max_chain_depth: Some(4),
                },
            },
            BackupLayoutKind::DualRegionImage => StorageBackendKind::DualRegionImage {
                path: restored_path.clone(),
            },
            BackupLayoutKind::RedbSingleFile => StorageBackendKind::RedbSingleFile {
                path: restored_path.clone(),
                inline_threshold: Some(INLINE_THRESHOLD_DEFAULT),
            },
            _ => unreachable!(),
        };
        let r_core = open_pool(restored_kind, PoolOpenOptions::default()).unwrap();
        assert!(r_core.meta().verify_integrity().unwrap().is_empty());
        assert!(r_core.scrub().run_scrub(None).unwrap().is_clean());
        let br = r_core.meta().list_branches(VolumeId(1)).unwrap()[0].id;
        let ws = r_core.open_workspace(
            WorkspaceId(2),
            VolumeId(1),
            br,
            ROOT_INODE_ID,
            PortabilityProfile::Portable,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = r_core.new_session(SessionId(2), WorkspaceId(2), "r");
        assert_eq!(
            r_core.fs().read_file(&ws, &sess, "/state.txt").unwrap().as_ref(),
            format!("ok-{label}").as_bytes()
        );

        // Tamper 1 byte -> verify & restore must fail without modifying target
        let payload_path = bkp_dir.join("payload").join(&manifest.artifacts[0].relative_path);
        let mut raw = fs::read(&payload_path).unwrap();
        raw[0] ^= 0xFF;
        fs::write(&payload_path, &raw).unwrap();
        assert!(matches!(
            verify_native_backup(&bkp_dir),
            Err(FsError::CorruptionDetected(_))
        ));
    }
}

#[test]
fn stage3_inv_018_multi_git_workspace_carry_restore_and_external_diagnostics() {
    let tmp = tempdir().unwrap();
    let ws_dir = tmp.path().join("multi_git_ws");
    let repo_a = ws_dir.join("services/api");
    let repo_b = ws_dir.join("libs/core");
    init_git_repo(&repo_a, "main.rs", "fn a() {}\n", "fn a() { /* dirty */ }\n", "todo.md");
    init_git_repo(&repo_b, "lib.rs", "pub fn b() {}\n", "pub fn b() { /* edit */ }\n", "notes.txt");

    // Preserve executable script + symlink when host supports symlinks
    let sh_path = repo_a.join("build.sh");
    fs::write(&sh_path, b"#!/bin/sh\necho build\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&sh_path, fs::Permissions::from_mode(0o755)).unwrap();
        std::os::unix::fs::symlink("build.sh", repo_a.join("build_link")).unwrap();
    }

    let pfs = tmp.path().join("multi_git.pfs");
    let res = export_directory(
        &ws_dir,
        &pfs,
        &ExportOptions {
            portability: PortabilityProfile::Portable,
            strict_git: false,
            now_ns: 100,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(res.manifest.git_report.repositories.len(), 2);
    assert!(!res.manifest.git_report.has_external_dependencies());

    // Restore to host directory & verify real git status/log + mode + symlink
    let restored_dir = tmp.path().join("restored_multi_git");
    restore_to_directory(&pfs, &restored_dir, &RestoreOptions::default()).unwrap();

    for (rel_repo, fname) in [("services/api", "main.rs"), ("libs/core", "lib.rs")] {
        let rr = restored_dir.join(rel_repo);
        let status = run_git(&rr, &["status", "--short"]);
        assert!(status.contains(fname), "status missing {fname}: {status}");
        assert!(status.contains("untracked.txt"), "status missing untracked.txt: {status}");
        let log = run_git(&rr, &["log", "--oneline"]);
        assert!(log.contains("initial commit"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(restored_dir.join("services/api/build.sh"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o755);
        assert_eq!(
            fs::read_link(restored_dir.join("services/api/build_link")).unwrap(),
            Path::new("build.sh")
        );
    }

    // External Git dependency diagnostics (default emits diagnostics; strict_git fails closed)
    let ext_ws = tmp.path().join("ext_git_ws");
    fs::create_dir_all(ext_ws.join("wt")).unwrap();
    fs::write(ext_ws.join("wt/.git"), b"gitdir: /external/main/.git/worktrees/wt\n").unwrap();
    fs::create_dir_all(ext_ws.join("alt/.git/objects/info")).unwrap();
    fs::write(ext_ws.join("alt/.git/objects/info/alternates"), b"/shared/objects\n").unwrap();
    fs::create_dir_all(ext_ws.join("lfs_repo/.git")).unwrap();
    fs::write(ext_ws.join("lfs_repo/.gitattributes"), b"*.bin filter=lfs diff=lfs\n").unwrap();
    fs::write(
        ext_ws.join("lfs_repo/model.bin"),
        b"version https://git-lfs.github.com/spec/v1\noid sha256:abc\nsize 10\n",
    )
    .unwrap();
    fs::write(
        ext_ws.join("lfs_repo/.gitmodules"),
        b"[submodule \"ext\"]\n\tpath = ext\n\turl = ../external-sub.git\n",
    )
    .unwrap();

    let ext_pfs = tmp.path().join("ext_git.pfs");
    let ext_res = export_directory(
        &ext_ws,
        &ext_pfs,
        &ExportOptions {
            portability: PortabilityProfile::Portable,
            strict_git: false,
            now_ns: 101,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(ext_res.manifest.git_report.has_external_dependencies());
    let kinds: Vec<GitDependencyKind> = ext_res
        .manifest
        .git_report
        .diagnostics
        .iter()
        .map(|d| d.kind)
        .collect();
    assert!(kinds.contains(&GitDependencyKind::WorktreePointer));
    assert!(kinds.contains(&GitDependencyKind::AlternatesFile));
    assert!(kinds.contains(&GitDependencyKind::LfsFilterAttribute));
    assert!(kinds.contains(&GitDependencyKind::LfsPointer));
    assert!(kinds.contains(&GitDependencyKind::ExternalSubmodule));
    let ext_inspect = inspect_image(&ext_pfs).unwrap();
    assert!(ext_inspect.manifest.git_report.has_external_dependencies());

    assert!(matches!(
        export_directory(
            &ext_ws,
            &tmp.path().join("strict_fail.pfs"),
            &ExportOptions {
                portability: PortabilityProfile::Portable,
                strict_git: true,
                now_ns: 102,
                ..Default::default()
            },
        ),
        Err(FsError::PortabilityViolation(_))
    ));
    assert!(matches!(
        restore_to_directory(
            &ext_pfs,
            &tmp.path().join("strict_restore"),
            &RestoreOptions {
                strict_git: true,
                ..Default::default()
            },
        ),
        Err(FsError::PortabilityViolation(_))
    ));
}

#[test]
fn stage3_inv_018_025_three_platform_portability_and_parity_matrix() {
    fn entry(path: &str, kind: PfsEntryKind) -> PfsEntry {
        PfsEntry {
            nlink: 1,
            canonical_inode_id: None,
            xattrs: std::collections::BTreeMap::new(),
            path: path.into(),
            kind,
            mode: if kind == PfsEntryKind::Symlink { 0o777 } else { 0o644 },
            uid: 0,
            gid: 0,
            size: 0,
            atime_ns: 1,
            mtime_ns: 1,
            ctime_ns: 1,
            extents: Vec::new(),
            symlink_target: (kind == PfsEntryKind::Symlink).then(|| "target".into()),
        }
    }

    // 1. macOS APFS NFD vs NFC collision + case collision
    let nfc_nfd = vec![
        entry("caf\u{00E9}.txt", PfsEntryKind::File),
        entry("cafe\u{0301}.txt", PfsEntryKind::File),
    ];
    assert!(!validate_tree_portability(
        &nfc_nfd,
        PortabilityProfile::Portable,
        TargetHostPlatform::PortableAll,
        false
    )
    .unwrap()
    .is_empty());
    assert!(!validate_tree_portability(
        &nfc_nfd,
        PortabilityProfile::Native,
        TargetHostPlatform::MacOsApfs,
        false
    )
    .unwrap()
    .is_empty());
    assert!(validate_tree_portability(
        &nfc_nfd,
        PortabilityProfile::Native,
        TargetHostPlatform::Linux,
        false
    )
    .unwrap()
    .is_empty());

    // 2. Windows reserved names, forbidden chars, trailing dot/space
    let win_hazards = vec![
        entry("CON", PfsEntryKind::File),
        entry("nul.txt", PfsEntryKind::File),
        entry("a:b.txt", PfsEntryKind::File),
        entry("trail.", PfsEntryKind::File),
    ];
    assert_eq!(
        validate_tree_portability(
            &win_hazards,
            PortabilityProfile::Portable,
            TargetHostPlatform::PortableAll,
            false
        )
        .unwrap()
        .len(),
        4
    );
    assert_eq!(
        validate_tree_portability(
            &win_hazards,
            PortabilityProfile::Native,
            TargetHostPlatform::WindowsNtfs,
            false
        )
        .unwrap()
        .len(),
        4
    );

    // 3. Symlink portability check
    let syms = vec![entry("sym", PfsEntryKind::Symlink)];
    let win_sym_diags = validate_tree_portability(
        &syms,
        PortabilityProfile::Native,
        TargetHostPlatform::WindowsNtfs,
        true,
    )
    .unwrap();
    assert_eq!(win_sym_diags.is_empty(), host_symlinks_supported());

    // 4. Capability honesty (INV-025): DurableStorage rejected on Memory backend
    assert!(matches!(
        open_pool(StorageBackendKind::Memory, PoolOpenOptions::default()),
        Err(FsError::CapabilityUnsupported(_))
    ));
}

#[tokio::test]
async fn stage3_daemon_and_cli_portable_ro_and_overlay_integration() {
    let tmp = tempdir().unwrap();
    let src = tmp.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let mut big = vec![b'X'; 128 * 1024];
    big[80_000] = b'Y';
    fs::write(src.join("data.bin"), &big).unwrap();
    let pfs = tmp.path().join("ro.pfs");
    export_directory(&src, &pfs, &ExportOptions::default()).unwrap();

    // CLI verify & lazy mount check
    let out = run_cli_args(&[
        "--json".into(),
        "image".into(),
        "verify".into(),
        pfs.to_string_lossy().into_owned(),
    ])
    .unwrap();
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["verify"]["blocks_verified"], 2);

    // Daemon HTTP + MCP
    let core = Arc::new(
        open_pool(
            StorageBackendKind::Pack {
                path: tmp.path().join("daemon_pool"),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 64,
                },
                segment_size_bytes: 0,
            },
            PoolOpenOptions::default(),
        )
        .unwrap(),
    );
    let state = DaemonState::new(
        core,
        &ServerConfig {
            max_blocking_ops: 16,
            admin_token: "adm".into(),
            bind_addr: "127.0.0.1:0".into(),
        },
    );
    let app = build_router(state.clone());

    let ro = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/portable-mounts")
                .header("Authorization", "Bearer adm")
                .header("Content-Type", "application/json")
                .body(Body::from(json!({"workspace_id": 701, "path": pfs}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ro.status(), StatusCode::CREATED);

    let tok_ro = state
        .tokens
        .issue(WorkspaceId(701), CapabilitySet::read_only(), "ro");
    let put_ro = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/fs/file?path=/data.bin")
                .header("Authorization", format!("Bearer {}", tok_ro.secret))
                .body(Body::from("denied"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_ro.status(), StatusCode::FORBIDDEN);

    let ov = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/overlays")
                .header("Authorization", "Bearer adm")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "workspace_id": 702,
                        "lower": { "kind": "portable_image", "path": pfs },
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ov.status(), StatusCode::CREATED);
    let tok_ov = state
        .tokens
        .issue(WorkspaceId(702), CapabilitySet::read_write(), "ov");

    // Patch via MCP -> read via HTTP -> INV-013
    let mcp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", format!("Bearer {}", tok_ov.secret))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": {
                            "name": "apply_batch",
                            "arguments": {
                                "ops": [{ "op": "patch_range", "path": "/data.bin", "offset": 0, "content": "Z" }]
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let rpc: JsonRpcResponse = serde_json::from_slice(
        &axum::body::to_bytes(mcp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(rpc.result.unwrap()["isError"], false);

    let get_ov = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/fs/file?path=/data.bin")
                .header("Authorization", format!("Bearer {}", tok_ov.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = axum::body::to_bytes(get_ov.into_body(), 256 * 1024)
        .await
        .unwrap();
    assert_eq!(body[0], b'Z');
    assert_eq!(body[80_000], b'Y');
}

#[cfg(target_os = "linux")]
mod linux_fuse_stage3_exit_gate {
    use super::*;
    use fs_core::OverlayCopyUpMode;
    use fs_platform::FuseCoherenceMode;
    use fs_server::{CreatePortableRoWorkspaceReq, MountFuseReq};
    use std::io::{Read, Seek, SeekFrom};

    #[tokio::test]
    async fn linux_fuse_portable_ro_lazy_mount_and_writable_overlay_estale() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("src");
        fs::create_dir_all(&src).unwrap();
        let mut big = vec![b'M'; 128 * 1024];
        big[70_000] = b'K';
        fs::write(src.join("blob.bin"), &big).unwrap();
        fs::write(src.join("readme.txt"), b"hello-fuse-pfs").unwrap();

        let pfs = dir.path().join("fuse.pfs");
        export_directory(&src, &pfs, &ExportOptions::default()).unwrap();

        let mnt_ro = dir.path().join("mnt_ro");
        let mnt_ov = dir.path().join("mnt_ov");
        fs::create_dir_all(&mnt_ro).unwrap();
        fs::create_dir_all(&mnt_ov).unwrap();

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
        let state = DaemonState::new(
            core,
            &ServerConfig {
                max_blocking_ops: 32,
                admin_token: "adm".into(),
                bind_addr: "127.0.0.1:0".into(),
            },
        );
        let app = build_router(state.clone());

        let ws_ro = state
            .workspaces
            .create_portable_ro(CreatePortableRoWorkspaceReq {
                workspace_id: Some(801),
                upper_volume_id: Some(801),
                path: pfs.clone(),
                selector: None,
                portability: PortabilityProfile::Portable,
                quota: QuotaConfig::default(),
            })
            .unwrap();

        let ws_ov = state
            .workspaces
            .create_overlay(fs_server::CreateOverlayWorkspaceReq {
                workspace_id: Some(802),
                upper_volume_id: Some(802),
                lower: fs_server::OverlayLowerSpec::PortableImage {
                    path: pfs,
                    selector: None,
                },
                copy_up_mode: OverlayCopyUpMode::ExtentCopyUp,
                portability: PortabilityProfile::Portable,
                capabilities: CapabilitySet::read_write(),
                quota: QuotaConfig::default(),
                ephemeral: false,
            })
            .unwrap();

        let _m_ro = state
            .fuse_mgr
            .mount(MountFuseReq {
                workspace_id: ws_ro.workspace.id.0,
                mountpoint: mnt_ro.clone(),
                coherence: FuseCoherenceMode::StrictCoherence,
                allow_other: false,
                passthrough: None,
            })
            .unwrap();
        let _m_ov = state
            .fuse_mgr
            .mount(MountFuseReq {
                workspace_id: ws_ov.workspace.id.0,
                mountpoint: mnt_ov.clone(),
                coherence: FuseCoherenceMode::StrictCoherence,
                allow_other: false,
                passthrough: None,
            })
            .unwrap();

        // Read-only .pfs FUSE mount serves reads and rejects writes
        assert_eq!(fs::read(mnt_ro.join("readme.txt")).unwrap(), b"hello-fuse-pfs");
        let ro_err = fs::write(mnt_ro.join("blocked.txt"), b"nope").unwrap_err();
        assert!(matches!(
            ro_err.raw_os_error(),
            Some(libc::EACCES) | Some(libc::EROFS) | Some(libc::EPERM)
        ));

        // Writable overlay FUSE mount: snapshot base, write via FUSE, verify HTTP sees it (INV-013),
        // then rollback via HTTP and verify open FUSE FD gets ESTALE (INV-029)
        let snap = state
            .core
            .ver()
            .create_snapshot(ws_ov.workspace.volume_id, ws_ov.workspace.branch_id, "base".into(), true, 1)
            .unwrap();
        fs::write(mnt_ov.join("upper.txt"), b"via-fuse-overlay").unwrap();

        let tok = state
            .tokens
            .issue(ws_ov.workspace.id, CapabilitySet::read_write(), "fuse-ov");
        let http_rd = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/v1/fs/file?path=/upper.txt")
                    .header("Authorization", format!("Bearer {}", tok.secret))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(http_rd.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(http_rd.into_body(), 1024).await.unwrap().as_ref(),
            b"via-fuse-overlay"
        );

        let mut fd = fs::File::open(mnt_ov.join("upper.txt")).unwrap();
        let mut s = [0u8; 4];
        fd.read_exact(&mut s).unwrap();
        assert_eq!(&s, b"via-");

        let rb = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/version/rollback")
                    .header("Authorization", format!("Bearer {}", tok.secret))
                    .header("Content-Type", "application/json")
                    .body(Body::from(json!({"target_commit": snap.commit_id.0}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rb.status(), StatusCode::OK);

        fd.seek(SeekFrom::Start(0)).unwrap();
        let err = fd.read(&mut s).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ESTALE));
        assert!(!mnt_ov.join("upper.txt").exists());
        assert_eq!(fs::read(mnt_ov.join("readme.txt")).unwrap(), b"hello-fuse-pfs");
    }
}
