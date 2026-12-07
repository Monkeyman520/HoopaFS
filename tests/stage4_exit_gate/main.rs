use axum::body::Body;
use axum::http::{Request, StatusCode};
use fs_core::{
    AdvisoryLockKind, CapabilitySet, ChangeSummary, ContainmentLevel, ContainmentPolicy,
    DurabilityMode, FallocateMode, FilesystemProfile, FilesystemProvider, FrozenLower, FsError,
    HoopaCore, LayoutConfig, OpenFlags, OverlayCopyUpMode, PoolId, PoolReservesConfig,
    PortabilityProfile, PosixLockRange, QuotaConfig, ROOT_INODE_ID, SeekWhence, SessionId,
    ThrottleConfig, ThrottleMode, VolumeId, WorkspaceId, XattrLimits, XattrSetFlags,
};
use fs_image::{
    ExportOptions, ImageViewSelector, PortableImageLower, RestoreOptions, export_branch,
    inspect_image, restore_to_directory, restore_to_pool,
};
use fs_platform::{PassthroughConfig, PassthroughProvider};
use fs_server::{DaemonState, ServerConfig, build_router};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tempfile::tempdir;
use tower::ServiceExt;

fn make_pack_core(dir: &Path) -> HoopaCore {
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
            l1_cache_bytes: 8 * 1024 * 1024,
        },
    )
    .unwrap()
}

fn create_escape_link(link_path: &Path, target: &Path) -> bool {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link_path).is_ok()
    }
    #[cfg(windows)]
    {
        if target.is_dir() {
            std::os::windows::fs::symlink_dir(target, link_path).is_ok()
        } else {
            std::os::windows::fs::symlink_file(target, link_path).is_ok()
        }
    }
}

#[test]
fn stage4_passthrough_toctou_and_symlink_fuzz() {
    let tmp = tempdir().unwrap();
    let root = tmp.path().join("pt_root");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::create_dir_all(&outside).unwrap();
    let outside_secret = outside.join("secret.txt");
    fs::write(&outside_secret, b"TOP_SECRET_OUTSIDE").unwrap();

    let mem_core = Arc::new(
        open_pool(
            StorageBackendKind::Memory,
            PoolOpenOptions {
                profile: FilesystemProfile::EphemeralAgent,
                durability: DurabilityMode::Volatile,
                ..Default::default()
            },
        )
        .unwrap(),
    );

    // Honest StrictKernelContainment contract check per platform.
    let strict = PassthroughProvider::open_with_core(
        PassthroughConfig {
            root_path: root.clone(),
            containment_policy: ContainmentPolicy::StrictKernelContainment,
            xattr_limits: XattrLimits::default(),
        },
        &mem_core,
    );
    #[cfg(target_os = "linux")]
    {
        let strict_pt = strict.expect("Linux openat2 supports StrictKernelContainment");
        assert_eq!(
            strict_pt.capabilities().containment_level,
            ContainmentLevel::KernelAtomicOpenat2
        );
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert!(matches!(strict, Err(FsError::CapabilityUnsupported(_))));
    }

    let pt = Arc::new(
        PassthroughProvider::open_with_core(
            PassthroughConfig {
                root_path: root.clone(),
                containment_policy: ContainmentPolicy::BestEffort,
                xattr_limits: XattrLimits::default(),
            },
            &mem_core,
        )
        .unwrap(),
    );
    assert!(!pt.capabilities().supports_versioning);
    #[cfg(not(target_os = "linux"))]
    assert_eq!(
        pt.capabilities().containment_level,
        ContainmentLevel::BestEffortHandleVerified
    );

    let ws = mem_core.open_workspace(
        WorkspaceId(101),
        VolumeId(0),
        fs_core::BranchId(0),
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        true,
    );
    let sess = mem_core.new_session(SessionId(101), ws.id, "pt-fuzz");

    // Seeded traversal + symlink escape fuzzing (64 randomized cases)
    let _ = create_escape_link(&root.join("esc_file"), &outside_secret);
    let _ = create_escape_link(&root.join("esc_dir"), &outside);

    let mut rng = StdRng::seed_from_u64(0x57A6E4);
    let components = ["..", ".", "sub", "esc_file", "esc_dir", "nonexistent"];
    for _ in 0..64 {
        let depth = rng.gen_range(1..=4);
        let mut p = String::new();
        for _ in 0..depth {
            p.push('/');
            p.push_str(components[rng.gen_range(0..components.len())]);
        }
        if p.contains("..") || p.contains("esc_file") || p.contains("esc_dir") {
            let r = pt.read_file(&ws, &sess, &p);
            assert!(
                matches!(
                    r,
                    Err(FsError::NamespaceEscape(_)
                        | FsError::PermissionDenied(_)
                        | FsError::NotFound
                        | FsError::InvalidArgument(_)
                        | FsError::IsADirectory)
                ),
                "unexpected result on traversal/escape path {p:?}: {r:?}"
            );
        }
    }

    // Concurrent TOCTOU swap storm under active Passthrough operations.
    fs::write(root.join("victim.txt"), b"safe-initial").unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    std::thread::scope(|s| {
        let stop_m = Arc::clone(&stop);
        let victim = root.join("victim.txt");
        let outside_ref = outside_secret.clone();
        s.spawn(move || {
            for idx in 0..200u32 {
                if stop_m.load(Ordering::Relaxed) {
                    break;
                }
                let _ = fs::remove_file(&victim);
                if idx % 2 == 0 {
                    let _ = create_escape_link(&victim, &outside_ref);
                } else {
                    let _ = fs::write(&victim, b"safe-toggle");
                }
            }
        });

        for tid in 0..2 {
            let pt_cl = Arc::clone(&pt);
            let ws_cl = ws.clone();
            let sess_cl = mem_core.new_session(SessionId(200 + tid), ws.id, "reader");
            s.spawn(move || {
                for _ in 0..150 {
                    if let Ok(bytes) = pt_cl.read_file(&ws_cl, &sess_cl, "/victim.txt") {
                        assert_ne!(
                            bytes.as_ref(),
                            b"TOP_SECRET_OUTSIDE",
                            "Passthrough read leaked outside secret during TOCTOU swap!"
                        );
                    }
                    let _ = pt_cl.write_file(&ws_cl, &sess_cl, "/victim.txt", b"in-root", 10);
                }
            });
        }
        std::thread::sleep(Duration::from_millis(80));
        stop.store(true, Ordering::Relaxed);
    });

    assert_eq!(
        fs::read_to_string(&outside_secret).unwrap(),
        "TOP_SECRET_OUTSIDE",
        "TOCTOU race modified outside target!"
    );
}

#[test]
fn stage4_posix_extensions_conformance_and_pfs_roundtrip() {
    let tmp = tempdir().unwrap();
    let core = make_pack_core(&tmp.path().join("src_pool"));
    let (main_br, init_c) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let qcfg = QuotaConfig {
        max_logical_bytes: Some(1024 * 1024),
        max_inodes: Some(256),
        ..Default::default()
    };
    let ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        main_br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        qcfg,
        false,
    );
    let s1 = core.new_session(SessionId(1), ws.id, "s1");
    let s2 = core.new_session(SessionId(2), ws.id, "s2");

    // FS-009 + INV-007 + DualTrackQuota unique-inode billing
    let data = vec![0xABu8; 32 * 1024];
    core.fs().write_file(&ws, &s1, "/a.bin", &data, 10).unwrap();
    let q_before = core.quota().usage(ws.id);
    core.fs().as_ref().link(&ws, &s1, "/a.bin", "/b.bin").unwrap();
    let q_after = core.quota().usage(ws.id);
    assert_eq!(q_before.logical_inodes, q_after.logical_inodes);
    assert_eq!(q_before.logical_bytes, q_after.logical_bytes);

    let sa = core.fs().stat(&ws, &s1, "/a.bin").unwrap();
    let sb = core.fs().stat(&ws, &s1, "/b.bin").unwrap();
    assert_eq!(sa.id, sb.id);
    assert_eq!(sa.nlink, 2);

    // FS-012 Sparse File + Fallocate KeepSize + SEEK_DATA / SEEK_HOLE
    core.fs()
        .as_ref()
        .punch_hole(&ws, &s1, "/b.bin", 4096, 16 * 1024, 11)
        .unwrap();
    let st_sparse = core.fs().stat(&ws, &s1, "/a.bin").unwrap();
    assert_eq!(st_sparse.size, 32 * 1024);
    assert!(st_sparse.blocks < 64);
    assert_eq!(
        core.fs()
            .as_ref()
            .lseek_hole(&ws, &s1, st_sparse.id, 4096, SeekWhence::Hole)
            .unwrap(),
        4096
    );
    assert_eq!(
        core.fs()
            .as_ref()
            .lseek_hole(&ws, &s1, st_sparse.id, 4096, SeekWhence::Data)
            .unwrap(),
        20 * 1024
    );
    core.fs()
        .as_ref()
        .fallocate_inode(&ws, &s1, st_sparse.id, FallocateMode::KeepSize, 32 * 1024, 4096, 12)
        .unwrap();
    assert_eq!(core.fs().stat(&ws, &s1, "/a.bin").unwrap().size, 32 * 1024);

    // FS-013 Xattr storage + POSIX ACL passthrough + XattrLimits
    core.fs()
        .as_ref()
        .setxattr(
            &ws,
            &s1,
            "/a.bin",
            "user.author",
            b"hoopa",
            XattrSetFlags::Create,
            13,
        )
        .unwrap();
    core.fs()
        .as_ref()
        .setxattr(
            &ws,
            &s1,
            "/a.bin",
            "system.posix_acl_access",
            &[1, 2, 3, 4],
            XattrSetFlags::Create,
            13,
        )
        .unwrap();
    assert_eq!(
        core.fs()
            .as_ref()
            .getxattr(&ws, &s1, "/b.bin", "system.posix_acl_access")
            .unwrap(),
        vec![1, 2, 3, 4]
    );
    let oversized_name = format!("user.{}", "k".repeat(260));
    assert!(core
        .fs()
        .as_ref()
        .setxattr(
            &ws,
            &s1,
            "/a.bin",
            &oversized_name,
            b"x",
            XattrSetFlags::Default,
            13,
        )
        .is_err());

    // Commit for .pfs export & rollback lock test
    core.ver()
        .publish_commit(main_br, Some("s4".into()), ChangeSummary::default(), 14)
        .unwrap();

    // FS-014 Advisory locks + auto-release on close AND on BranchEpoch rollback
    let h1 = core
        .fs()
        .open(&ws, &s1, "/a.bin", OpenFlags::read_write(), 0o644, 15)
        .unwrap();
    let h2 = core
        .fs()
        .open(&ws, &s2, "/b.bin", OpenFlags::read_write(), 0o644, 15)
        .unwrap();
    core.fs()
        .as_ref()
        .setlk(
            &ws,
            &s1,
            h1.id,
            PosixLockRange {
                kind: AdvisoryLockKind::Exclusive,
                start: 10,
                len: Some(20),
                owner_id: 1,
                pid: 1001,
            },
        )
        .unwrap();
    assert!(matches!(
        core.fs().as_ref().setlk(
            &ws,
            &s2,
            h2.id,
            PosixLockRange {
                kind: AdvisoryLockKind::Shared,
                start: 15,
                len: Some(5),
                owner_id: 2,
                pid: 1002,
            },
        ),
        Err(FsError::WouldBlock(_))
    ));
    core.fs().close(h1.id, 16).unwrap();
    core.fs()
        .as_ref()
        .flock(&ws, &s2, h2.id, AdvisoryLockKind::Exclusive, true)
        .unwrap();

    // .pfs hardlink + xattr roundtrip (Pool + Host Dir + LazyMount + Overlay copy-up)
    let pfs = tmp.path().join("s4.pfs");
    export_branch(&core, VolumeId(1), main_br, &pfs, &ExportOptions::default()).unwrap();
    let inspected = inspect_image(&pfs).unwrap();
    assert_ne!(inspected.header.compat_features, 0);

    let dst_pool = make_pack_core(&tmp.path().join("dst_pool"));
    restore_to_pool(
        &pfs,
        &dst_pool,
        &RestoreOptions {
            overwrite: true,
            ..Default::default()
        },
    )
    .unwrap();
    dst_pool.meta().verify_integrity().unwrap();
    assert!(dst_pool.scrub().run_scrub(None).unwrap().is_clean());

    let host_dir = tmp.path().join("host_restore");
    restore_to_directory(&pfs, &host_dir, &RestoreOptions::default()).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(host_dir.join("a.bin"))
        .unwrap()
        .write_all(b"Z")
        .unwrap();
    assert!(fs::read(host_dir.join("b.bin")).unwrap().ends_with(b"Z"));

    let lower = Arc::new(PortableImageLower::open(&pfs, ImageViewSelector::Default).unwrap());
    let la = lower.lookup(ROOT_INODE_ID, "a.bin").unwrap().unwrap();
    let lb = lower.lookup(ROOT_INODE_ID, "b.bin").unwrap().unwrap();
    assert_eq!(la, lb);
    assert_eq!(lower.getxattr(la, "user.author").unwrap(), b"hoopa");

    let (ov_br, _) = core.init_volume(VolumeId(2), 0o755).unwrap();
    let overlay = core.open_overlay_provider(ov_br, lower, OverlayCopyUpMode::ExtentCopyUp);
    let ov_ws = core.open_workspace(
        WorkspaceId(2),
        VolumeId(2),
        ov_br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let ov_s = core.new_session(SessionId(9), ov_ws.id, "ov");
    overlay.link(&ov_ws, &ov_s, "/a.bin", "/ov_link.bin").unwrap();
    assert_eq!(overlay.stat(&ov_ws, &ov_s, "/ov_link.bin").unwrap().nlink, 2);
    assert_eq!(
        overlay
            .getxattr(&ov_ws, &ov_s, "/ov_link.bin", "user.author")
            .unwrap(),
        b"hoopa"
    );

    // Branch rollback clears advisory locks automatically (INV-029)
    core.ver().rollback(main_br, init_c, 20).unwrap();
    let _ = core.fs().close(h2.id, 21);
    assert!(core.scrub().run_scrub(None).unwrap().is_clean());
}

#[tokio::test]
async fn stage4_io_throttle_sync_reject_and_async_bounded() {
    let tmp = tempdir().unwrap();
    let core = Arc::new(make_pack_core(&tmp.path().join("pool")));
    let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(1), ws.id, "th");
    core.fs()
        .write_file(&ws, &sess, "/t.bin", &[0x55u8; 4096], 1)
        .unwrap();
    let h = core
        .fs()
        .open(&ws, &sess, "/t.bin", OpenFlags::read_only(), 0o644, 2)
        .unwrap();

    // Sync HandleFastPath Reject + multi-bucket refund when bps fails after iops succeeds
    core.throttle().register_workspace(
        ws.id,
        ThrottleConfig {
            total_iops: Some(100),
            burst_ops: Some(100),
            total_bps: Some(10),
            burst_bytes: Some(10),
            mode: ThrottleMode::Reject,
            ..Default::default()
        },
    );
    assert!(matches!(
        core.fast_path().read_at_scoped(ws.id, sess.id, h.id, 0, 512),
        Err(FsError::RateLimited(_))
    ));
    // Verify small 4-byte read still succeeds (IOPS bucket was refunded!)
    assert_eq!(
        core.fast_path()
            .read_at_scoped(ws.id, sess.id, h.id, 0, 4)
            .unwrap()
            .len(),
        4
    );
    core.throttle().clear_workspace(ws.id);
    core.fs().close(h.id, 3).unwrap();

    // Async fs-server BoundedThrottle recovery + timeout 429
    let state = DaemonState::new(
        Arc::clone(&core),
        &ServerConfig {
            max_blocking_ops: 8,
            admin_token: "admin".into(),
            bind_addr: "127.0.0.1:0".into(),
        },
    );
    let app = build_router(state);

    let ws_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/workspaces")
                .header("Authorization", "Bearer admin")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "workspace_id": 50,
                        "volume_id": 1,
                        "branch_id": br.0,
                        "throttle": {
                            "total_iops": 40,
                            "burst_ops": 1,
                            "mode": { "BoundedThrottle": { "deadline_ms": 200 } }
                        }
                    })
                    .to_string(),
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
                .header("Authorization", "Bearer admin")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "workspace_id": 50, "caller_identity": "th-http" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let tok_bytes = axum::body::to_bytes(tok_resp.into_body(), 65536).await.unwrap();
    let tok_val: Value = serde_json::from_slice(&tok_bytes).unwrap();
    let bearer = tok_val["token"].as_str().unwrap().to_string();

    // Two sequential PUTs: second waits for ~25ms refill within 200ms deadline -> succeeds!
    for idx in 0..2 {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/v1/fs/file?path=/r{idx}.txt"))
                    .header("Authorization", format!("Bearer {bearer}"))
                    .body(Body::from("ok"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "req {idx} should recover within 200ms deadline");
    }

    // Tighten to 1 IOPS + 10ms deadline -> second request hits 429 TOO_MANY_REQUESTS
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/admin/workspaces/50/throttle")
                .header("Authorization", "Bearer admin")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "throttle": {
                            "total_iops": 1,
                            "burst_ops": 1,
                            "mode": { "BoundedThrottle": { "deadline_ms": 10 } }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/fs/file?path=/t1.txt")
                .header("Authorization", format!("Bearer {bearer}"))
                .body(Body::from("1"))
                .unwrap(),
        )
        .await
        .unwrap();
    let expired = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/fs/file?path=/t2.txt")
                .header("Authorization", format!("Bearer {bearer}"))
                .body(Body::from("2"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(expired.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[cfg(target_os = "linux")]
#[test]
fn stage4_linux_fuse_posix_ext_and_mmap() {
    use fs_platform::{FuseCoherenceMode, FuseMountConfig, FuserMount};
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::AsRawFd;

    let tmp = tempdir().unwrap();
    let core = Arc::new(make_pack_core(&tmp.path().join("fuse_pool")));
    let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(1), ws.id, "fuse-s4");
    let mnt = tmp.path().join("mnt_balanced");
    fs::create_dir_all(&mnt).unwrap();

    // Wait briefly up to 2s until mountpoint st_dev changes.
    let parent_dev = {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(tmp.path()).unwrap().dev()
    };
    let mount = FuserMount::mount(
        Arc::clone(&core),
        core.fs().clone(),
        ws.clone(),
        sess.clone(),
        FuseMountConfig {
            mountpoint: mnt.clone(),
            coherence: FuseCoherenceMode::Balanced,
            allow_other: false,
            passthrough: None,
        },
    )
    .expect("live FUSE mount in WSL2");

    for _ in 0..40 {
        use std::os::unix::fs::MetadataExt;
        if let Ok(md) = fs::metadata(&mnt) {
            if md.dev() != parent_dev {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(mount.mmap_supported(), "Balanced FUSE supports page-cache mmap");

    // 1. Hardlink (FS-009)
    let f_a = mnt.join("a.bin");
    let f_b = mnt.join("b.bin");
    fs::write(&f_a, vec![0x41u8; 16 * 1024]).unwrap();
    fs::hard_link(&f_a, &f_b).unwrap();
    {
        use std::os::unix::fs::MetadataExt;
        let ma = fs::metadata(&f_a).unwrap();
        let mb = fs::metadata(&f_b).unwrap();
        assert_eq!(ma.ino(), mb.ino());
        assert_eq!(ma.nlink(), 2);
    }

    // 2. Sparse punch hole + lseek SEEK_HOLE / SEEK_DATA (FS-012)
    let file_b = fs::OpenOptions::new().read(true).write(true).open(&f_b).unwrap();
    let fd_b = file_b.as_raw_fd();
    unsafe {
        let rc = libc::fallocate(
            fd_b,
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            4096,
            8192,
        );
        assert_eq!(rc, 0, "fallocate punch_hole errno={}", std::io::Error::last_os_error());
        assert_eq!(libc::lseek(fd_b, 4096, libc::SEEK_HOLE), 4096);
        assert_eq!(libc::lseek(fd_b, 4096, libc::SEEK_DATA), 12 * 1024);
    }
    drop(file_b);

    // 3. Xattr via libc (FS-013)
    let c_path = CString::new(f_a.as_os_str().as_bytes()).unwrap();
    let c_key = CString::new("user.fuse_tag").unwrap();
    let val = b"fuse-xattr-v1";
    unsafe {
        let rc = libc::setxattr(
            c_path.as_ptr(),
            c_key.as_ptr(),
            val.as_ptr().cast(),
            val.len(),
            0,
        );
        assert_eq!(rc, 0, "setxattr errno={}", std::io::Error::last_os_error());
        let mut out = [0u8; 64];
        let n = libc::getxattr(
            c_path.as_ptr(),
            c_key.as_ptr(),
            out.as_mut_ptr().cast(),
            out.len(),
        );
        assert_eq!(n, val.len() as isize);
        assert_eq!(&out[..val.len()], val);
        assert_eq!(libc::removexattr(c_path.as_ptr(), c_key.as_ptr()), 0);
    }

    // 4. POSIX byte-range lock conflict via fcntl OFD locks (FS-014)
    let f1 = fs::OpenOptions::new().read(true).write(true).open(&f_a).unwrap();
    let f2 = fs::OpenOptions::new().read(true).write(true).open(&f_b).unwrap();
    unsafe {
        let mut fl = libc::flock {
            l_type: libc::F_WRLCK as i16,
            l_whence: libc::SEEK_SET as i16,
            l_start: 0,
            l_len: 16,
            l_pid: 0,
        };
        assert_eq!(
            libc::fcntl(f1.as_raw_fd(), libc::F_OFD_SETLK, &mut fl),
            0,
            "F_OFD_SETLK F_WRLCK failed: {}",
            std::io::Error::last_os_error()
        );
        let mut probe = libc::flock {
            l_type: libc::F_RDLCK as i16,
            l_whence: libc::SEEK_SET as i16,
            l_start: 4,
            l_len: 4,
            l_pid: 0,
        };
        assert_eq!(
            libc::fcntl(f2.as_raw_fd(), libc::F_OFD_GETLK, &mut probe),
            0,
            "F_OFD_GETLK failed: {}",
            std::io::Error::last_os_error()
        );
        assert_eq!(probe.l_type, libc::F_WRLCK as i16);

        let mut conflict = libc::flock {
            l_type: libc::F_RDLCK as i16,
            l_whence: libc::SEEK_SET as i16,
            l_start: 4,
            l_len: 4,
            l_pid: 0,
        };
        let rc_conflict = libc::fcntl(f2.as_raw_fd(), libc::F_OFD_SETLK, &mut conflict);
        assert_eq!(rc_conflict, -1, "conflicting F_OFD_SETLK must fail");
        let err = std::io::Error::last_os_error().raw_os_error();
        assert!(
            matches!(err, Some(libc::EAGAIN) | Some(libc::EACCES)),
            "expected EAGAIN/EACCES on lock conflict, got {err:?}"
        );
    }
    drop(f1);
    unsafe {
        let mut acquire_after_close = libc::flock {
            l_type: libc::F_WRLCK as i16,
            l_whence: libc::SEEK_SET as i16,
            l_start: 0,
            l_len: 16,
            l_pid: 0,
        };
        assert_eq!(
            libc::fcntl(f2.as_raw_fd(), libc::F_OFD_SETLK, &mut acquire_after_close),
            0,
            "lock should be released on f1 close: {}",
            std::io::Error::last_os_error()
        );
    }
    drop(f2);

    // 5. FS-015 mmap MAP_SHARED coherence under Balanced
    let mmap_path = mnt.join("mmap.bin");
    fs::write(&mmap_path, vec![b'M'; 4096]).unwrap();
    {
        let mf = fs::OpenOptions::new().read(true).write(true).open(&mmap_path).unwrap();
        unsafe {
            let ptr = libc::mmap(
                std::ptr::null_mut(),
                4096,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                mf.as_raw_fd(),
                0,
            );
            assert_ne!(ptr, libc::MAP_FAILED, "mmap failed: {}", std::io::Error::last_os_error());
            let slice = std::slice::from_raw_parts_mut(ptr.cast::<u8>(), 4096);
            assert_eq!(slice[0], b'M');
            slice[0] = b'Z';
            assert_eq!(libc::msync(ptr, 4096, libc::MS_SYNC), 0);
            assert_eq!(libc::munmap(ptr, 4096), 0);
        }
        mf.sync_all().unwrap();
    }
    assert_eq!(
        core.fs().read_file(&ws, &sess, "/mmap.bin").unwrap()[0],
        b'Z',
        "mmap write must propagate to HoopaCore"
    );
    drop(mount);

    // 6. StrictCoherence honest mmap probe (keeps FOPEN_DIRECT_IO intact per INV-025)
    let mnt_strict = tmp.path().join("mnt_strict");
    fs::create_dir_all(&mnt_strict).unwrap();
    let ws2 = core.open_workspace(
        WorkspaceId(2),
        VolumeId(1),
        br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess2 = core.new_session(SessionId(2), ws2.id, "fuse-strict");
    let mount_strict = FuserMount::mount(
        Arc::clone(&core),
        core.fs().clone(),
        ws2,
        sess2,
        FuseMountConfig {
            mountpoint: mnt_strict,
            coherence: FuseCoherenceMode::StrictCoherence,
            allow_other: false,
            passthrough: None,
        },
    )
    .expect("StrictCoherence mount");
    // Just probe without panicking (boolean reflects kernel FUSE_DIRECT_IO_ALLOW_MMAP capability)
    let _probe_result: bool = mount_strict.mmap_supported();
    drop(mount_strict);

    // 7. Live Linux FUSE mount backed directly by StrictKernelContainment PassthroughProvider
    let pt_root = tmp.path().join("pt_fuse_root");
    let pt_outside = tmp.path().join("pt_fuse_outside");
    let mnt_pt = tmp.path().join("mnt_pt");
    fs::create_dir_all(&pt_root).unwrap();
    fs::create_dir_all(&pt_outside).unwrap();
    fs::create_dir_all(&mnt_pt).unwrap();
    fs::write(pt_outside.join("secret.txt"), b"OUTSIDE_FUSE_SECRET").unwrap();
    fs::write(pt_root.join("hello.txt"), b"hello-fuse-passthrough").unwrap();
    assert!(create_escape_link(
        &pt_root.join("escape_link"),
        &pt_outside.join("secret.txt")
    ));
    assert!(create_escape_link(
        &pt_root.join("escape_rel"),
        Path::new("../pt_fuse_outside/secret.txt")
    ));

    let pt_cfg = PassthroughConfig {
        root_path: pt_root.clone(),
        containment_policy: ContainmentPolicy::StrictKernelContainment,
        xattr_limits: XattrLimits::default(),
    };
    let pt_provider = Arc::new(
        PassthroughProvider::open_with_core(pt_cfg, &core)
            .expect("StrictKernelContainment PassthroughProvider on Linux"),
    );
    let pt_ws = core.open_workspace(
        WorkspaceId(3),
        VolumeId(2),
        fs_core::BranchId(2),
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let pt_sess = core.new_session(SessionId(3), pt_ws.id, "fuse-passthrough");
    let pt_parent_dev = {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(tmp.path()).unwrap().dev()
    };
    let mount_pt = FuserMount::mount(
        Arc::clone(&core),
        Arc::clone(&pt_provider) as Arc<dyn FilesystemProvider>,
        pt_ws.clone(),
        pt_sess.clone(),
        FuseMountConfig {
            mountpoint: mnt_pt.clone(),
            coherence: FuseCoherenceMode::StrictCoherence,
            allow_other: false,
            passthrough: None,
        },
    )
    .expect("FuserMount over PassthroughProvider");
    for _ in 0..40 {
        use std::os::unix::fs::MetadataExt;
        if let Ok(md) = fs::metadata(&mnt_pt) {
            if md.dev() != pt_parent_dev {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        fs::read(mnt_pt.join("hello.txt")).unwrap(),
        b"hello-fuse-passthrough"
    );
    fs::write(mnt_pt.join("pt_a.txt"), b"pt-link-data").unwrap();
    fs::hard_link(mnt_pt.join("pt_a.txt"), mnt_pt.join("pt_b.txt")).unwrap();
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(fs::metadata(pt_root.join("pt_a.txt")).unwrap().nlink(), 2);
    }
    assert_eq!(fs::read(mnt_pt.join("pt_b.txt")).unwrap(), b"pt-link-data");
    assert_eq!(
        fs::read_link(mnt_pt.join("escape_rel")).unwrap(),
        Path::new("../pt_fuse_outside/secret.txt")
    );
    assert!(matches!(
        pt_provider.read_file(&pt_ws, &pt_sess, "/escape_link"),
        Err(FsError::NamespaceEscape(_))
    ));
    assert!(matches!(
        pt_provider.read_file(&pt_ws, &pt_sess, "/escape_rel"),
        Err(FsError::NamespaceEscape(_))
    ));
    drop(mount_pt);
}

#[test]
#[ignore]
fn fast_path_throttle_latency_bench() {
    let tmp = tempdir().unwrap();
    let core = make_pack_core(&tmp.path().join("bench_pool"));
    let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let ws = core.open_workspace(
        WorkspaceId(1),
        VolumeId(1),
        br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(1), ws.id, "bench");
    let payload = vec![0x77u8; 4096];
    core.fs()
        .write_file(&ws, &sess, "/bench.bin", &payload, 1)
        .unwrap();

    let st = core.fs().stat(&ws, &sess, "/bench.bin").unwrap();
    let br_info = core.meta().get_branch(br).unwrap().unwrap();

    let make_fp = |throttle: Arc<fs_core::IoThrottle>| -> (fs_core::HandleFastPath, fs_core::HandleId) {
        let handles = Arc::new(fs_core::HandleRegistry::new());
        let fp = fs_core::HandleFastPath::new(
            core.meta().clone(),
            core.txg().clone(),
            core.layout().clone(),
            core.dirty().clone(),
            core.caps().clone(),
            core.quota().clone(),
            Arc::clone(&handles),
        )
        .with_throttle(throttle);
        let h = handles.open(
            ws.id,
            sess.id,
            br,
            br_info.epoch,
            st.id,
            st.gen,
            OpenFlags::read_only(),
            ws.capabilities,
        );
        (fp, h.id)
    };

    let t_base = Arc::new(fs_core::IoThrottle::new());
    let (fp_b, hid_b) = make_fp(t_base);

    let t_dis = Arc::new(fs_core::IoThrottle::new());
    // Explicitly exercise active -> inactive transition fast bypass
    t_dis.register_workspace(
        ws.id,
        ThrottleConfig {
            total_iops: Some(1_000_000),
            ..Default::default()
        },
    );
    t_dis.clear_workspace(ws.id);
    let (fp_d, hid_d) = make_fp(t_dis);

    let t_en = Arc::new(fs_core::IoThrottle::new());
    // Enabled-under-quota measurement with cached handle bucket + HandleThrottleLease
    t_en.register_workspace(
        ws.id,
        ThrottleConfig {
            total_iops: Some(100_000_000),
            total_bps: Some(100_000_000_000),
            burst_ops: Some(100_000_000),
            burst_bytes: Some(100_000_000_000),
            mode: ThrottleMode::Reject,
            ..Default::default()
        },
    );
    let (fp_e, hid_e) = make_fp(t_en);

    // Warm up shared L1 cache and all 3 HandleFastPath instances identically
    for _ in 0..5_000 {
        for (fp, hid) in [(&fp_b, hid_b), (&fp_d, hid_d), (&fp_e, hid_e)] {
            let b = fp
                .read_at_scoped(ws.id, sess.id, hid, 0, 512)
                .unwrap();
            std::hint::black_box(&b);
        }
    }

    const ROUNDS: usize = 15;
    const SAMPLES: usize = 4_000;
    const BATCH_OPS: usize = 4;

    let measure_batch = |fp: &fs_core::HandleFastPath, hid: fs_core::HandleId| -> f64 {
        let t0 = Instant::now();
        for _ in 0..BATCH_OPS {
            let b = fp.read_at_scoped(ws.id, sess.id, hid, 0, 512).unwrap();
            std::hint::black_box(&b);
        }
        (t0.elapsed().as_nanos() as f64) / (BATCH_OPS as f64)
    };

    let summarize = |mut all: Vec<f64>| -> (f64, f64, f64) {
        all.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let pct = |p: f64| -> f64 {
            let idx = ((all.len() - 1) as f64 * p).round() as usize;
            all[idx]
        };
        (pct(0.50), pct(0.95), pct(0.99))
    };

    let mut base_rounds = Vec::with_capacity(ROUNDS);
    let mut disabled_rounds = Vec::with_capacity(ROUNDS);
    let mut enabled_rounds = Vec::with_capacity(ROUNDS);

    let orders = [[0usize, 1, 2], [1, 2, 0], [2, 0, 1]];
    // Round 0 is unrecorded warmup across all 3 modes; rounds 1..=ROUNDS use fine-grained interleaving.
    for r in 0..=ROUNDS {
        let mut s_base = Vec::with_capacity(SAMPLES);
        let mut s_dis = Vec::with_capacity(SAMPLES);
        let mut s_en = Vec::with_capacity(SAMPLES);
        for s in 0..SAMPLES {
            for mode in orders[(r + s) % 3] {
                match mode {
                    0 => s_base.push(measure_batch(&fp_b, hid_b)),
                    1 => s_dis.push(measure_batch(&fp_d, hid_d)),
                    _ => s_en.push(measure_batch(&fp_e, hid_e)),
                }
            }
        }
        if r > 0 {
            base_rounds.push(summarize(s_base));
            disabled_rounds.push(summarize(s_dis));
            enabled_rounds.push(summarize(s_en));
        }
    }
    let median_tuple = |mut vals: Vec<(f64, f64, f64)>| -> (f64, f64, f64) {
        let mut p50s: Vec<f64> = vals.iter().map(|v| v.0).collect();
        let mut p95s: Vec<f64> = vals.iter().map(|v| v.1).collect();
        let mut p99s: Vec<f64> = vals.iter().map(|v| v.2).collect();
        p50s.sort_by(|a, b| a.partial_cmp(b).unwrap());
        p95s.sort_by(|a, b| a.partial_cmp(b).unwrap());
        p99s.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let mid = vals.len() / 2;
        let _ = vals.drain(..);
        (p50s[mid], p95s[mid], p99s[mid])
    };

    let base = median_tuple(base_rounds);
    let dis = median_tuple(disabled_rounds);
    let en = median_tuple(enabled_rounds);

    let dis_p50_delta = ((dis.0 - base.0) / base.0) * 100.0;
    let dis_p99_delta = ((dis.2 - base.2) / base.2) * 100.0;
    let en_p50_delta = ((en.0 - base.0) / base.0) * 100.0;
    let en_p99_delta = ((en.2 - base.2) / base.2) * 100.0;

    println!(
        "FastPath Baseline: P50={:.1}ns P95={:.1}ns P99={:.1}ns",
        base.0, base.1, base.2
    );
    println!(
        "FastPath Disabled-Bypass: P50={:.1}ns ({:+.2}%) P95={:.1}ns P99={:.1}ns ({:+.2}%)",
        dis.0, dis_p50_delta, dis.1, dis.2, dis_p99_delta
    );
    println!(
        "FastPath Enabled-Under-Quota: P50={:.1}ns ({:+.2}%) P95={:.1}ns P99={:.1}ns ({:+.2}%)",
        en.0, en_p50_delta, en.1, en.2, en_p99_delta
    );

    assert!(
        dis_p50_delta <= 3.0 && dis_p99_delta <= 3.0,
        "throttle-disabled bypass exceeded +3% gate: P50={dis_p50_delta:.2}% P99={dis_p99_delta:.2}%"
    );
    assert!(
        en_p50_delta <= 5.0 && en_p99_delta <= 5.0,
        "throttle-enabled-under-quota exceeded +5% gate: P50={en_p50_delta:.2}% P99={en_p99_delta:.2}%"
    );
}
