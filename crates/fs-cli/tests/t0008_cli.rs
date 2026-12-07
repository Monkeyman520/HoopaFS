use fs_core::{
    CapabilitySet, DurabilityMode, FilesystemProfile, FsError, LayoutConfig, OpenFlags, PoolId,
    PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId, VolumeId,
    WorkspaceId,
};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use std::process::Command;
use tempfile::tempdir;

fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_fs-cli")
}

fn run_cli(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(cli_bin())
        .args(args)
        .output()
        .expect("spawn fs-cli");
    let code = out.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    (code, stdout, stderr)
}

#[test]
fn embedded_sdk_works_across_all_stage1_backends() {
    let dir = tempdir().unwrap();

    let kinds = vec![
        (
            "mem",
            StorageBackendKind::Memory,
            FilesystemProfile::EphemeralAgent,
            DurabilityMode::Volatile,
        ),
        (
            "route_d_pack",
            StorageBackendKind::Pack {
                path: dir.path().join("rd_pack"),
                meta_kind: MetadataBackendKind::RouteD {
                    checkpoint_every: 16,
                },
                segment_size_bytes: 16 * 1024 * 1024,
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
        ),
        (
            "route_c_pack",
            StorageBackendKind::Pack {
                path: dir.path().join("rc_pack"),
                meta_kind: MetadataBackendKind::RouteC {
                    max_chain_depth: Some(4),
                },
                segment_size_bytes: 16 * 1024 * 1024,
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
        ),
        (
            "dual_region",
            StorageBackendKind::DualRegionImage {
                path: dir.path().join("work.img"),
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
        ),
        (
            "redb_single",
            StorageBackendKind::RedbSingleFile {
                path: dir.path().join("work_redb.img"),
                inline_threshold: Some(1024),
            },
            FilesystemProfile::DurableStorage,
            DurabilityMode::Durable,
        ),
    ];

    for (label, kind, profile, durability) in kinds {
        let core = open_pool(
            kind,
            PoolOpenOptions {
                pool_id: PoolId(1),
                profile,
                durability,
                reserves: PoolReservesConfig::default(),
                layout: LayoutConfig::default(),
                l1_cache_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap_or_else(|e| panic!("open_pool {label} failed: {e}"));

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
        let sess = core.new_session(SessionId(1), ws.id, label);
        core.fs()
            .write_file(&ws, &sess, "/readme.md", b"hoopafs stage 1", 10)
            .unwrap();
        let h = core
            .fs()
            .open(&ws, &sess, "/readme.md", OpenFlags::read_only(), 0o644, 11)
            .unwrap();
        let got = core.fast_path().read_at(h.id, 0, 100).unwrap();
        assert_eq!(got.as_ref(), b"hoopafs stage 1");
        core.fs().close(h.id, 12).unwrap();
        assert!(core.scrub().run_scrub(None).unwrap().is_clean());
    }
}

#[test]
fn fs_cli_end_to_end_and_pool_lock_contention() {
    let dir = tempdir().unwrap();
    let pool_dir = dir.path().join("cli_pool");
    let pool_str = pool_dir.to_str().unwrap();

    let (c, out, err) = run_cli(&["--pool", pool_str, "--json", "pool", "init"]);
    assert_eq!(c, 0, "pool init failed: {err}");
    assert!(out.contains("\"initialized\""));

    let (c, _, err) = run_cli(&["--pool", pool_str, "--json", "vol", "init", "1"]);
    assert_eq!(c, 0, "vol init failed: {err}");

    let (c, _, err) = run_cli(&["--pool", pool_str, "fs", "mkdir", "/code"]);
    assert_eq!(c, 0, "mkdir failed: {err}");

    let (c, _, err) = run_cli(&["--pool", pool_str, "fs", "write", "/code/hello.txt", "world"]);
    assert_eq!(c, 0, "write failed: {err}");

    let (c, out, err) = run_cli(&["--pool", pool_str, "fs", "read", "/code/hello.txt"]);
    assert_eq!(c, 0, "read failed: {err}");
    assert_eq!(out.trim(), "world");

    // link() creates a real hardlink (FS-009) and increments nlink to 2
    let (c, out, err) = run_cli(&[
        "--pool",
        pool_str,
        "--json",
        "fs",
        "link",
        "/code/hello.txt",
        "/code/hard.txt",
    ]);
    assert_eq!(c, 0, "fs link failed: {err}");
    assert!(out.contains("/code/hard.txt"));
    let (c, st_out, err) = run_cli(&["--pool", pool_str, "--json", "fs", "stat", "/code/hello.txt"]);
    assert_eq!(c, 0, "stat failed: {err}");
    assert!(st_out.contains("\"nlink\": 2"));

    // apply_batch via JSON
    let batch_json = r#"[{"WriteFile":{"path":"/code/a.txt","data":[65,66]}},{"WriteFile":{"path":"/code/b.txt","data":[67,68]}}]"#;
    let (c, out, err) = run_cli(&["--pool", pool_str, "--json", "batch", batch_json]);
    assert_eq!(c, 0, "batch failed: {err}");
    assert!(out.contains("\"applied_ops\": 2"));

    let (c, out, err) = run_cli(&["--pool", pool_str, "--json", "snap", "create", "s1"]);
    assert_eq!(c, 0, "snap failed: {err}");
    assert!(out.contains("\"s1\""));

    let (c, out, err) = run_cli(&["--pool", pool_str, "--json", "watch", "0"]);
    assert_eq!(c, 0, "watch failed: {err}");
    assert!(out.contains("\"commits\""));

    let (c, out, err) = run_cli(&["--pool", pool_str, "--json", "gc"]);
    assert_eq!(c, 0, "gc failed: {err}");
    assert!(out.contains("\"gc\""));

    let (c, out, err) = run_cli(&["--pool", pool_str, "--json", "scrub"]);
    assert_eq!(c, 0, "scrub failed: {err}");
    assert!(out.contains("\"issues\": []"));

    // Hold PoolLock in-process and verify subprocess fs-cli is rejected with PoolLocked (exit 10)
    let held_core = open_pool(
        StorageBackendKind::Pack {
            path: pool_dir.clone(),
            meta_kind: MetadataBackendKind::RouteD {
                checkpoint_every: 128,
            },
            segment_size_bytes: 64 * 1024 * 1024,
        },
        PoolOpenOptions::default(),
    )
    .unwrap();
    let (c, _, err) = run_cli(&["--pool", pool_str, "pool", "info"]);
    assert_eq!(c, 10, "expected PoolLocked exit code 10, got {c} stderr={err}");
    drop(held_core);

    // DualRegion LiveImage via fs-cli
    let img_path = dir.path().join("cli_work.img");
    let img_str = img_path.to_str().unwrap();
    let (c, _, err) = run_cli(&[
        "--pool",
        img_str,
        "--backend",
        "dual-region",
        "vol",
        "init",
        "1",
    ]);
    assert_eq!(c, 0, "dual-region vol init failed: {err}");
    let (c, _, err) = run_cli(&[
        "--pool",
        img_str,
        "--backend",
        "dual-region",
        "fs",
        "write",
        "/live.txt",
        "dual-ok",
    ]);
    assert_eq!(c, 0, "dual-region write failed: {err}");
    let (c, out, _) = run_cli(&[
        "--pool",
        img_str,
        "--backend",
        "dual-region",
        "fs",
        "read",
        "/live.txt",
    ]);
    assert_eq!(c, 0);
    assert_eq!(out.trim(), "dual-ok");

    // Verify redb-single > 16 KiB inline threshold fails cleanly
    let redb_img = dir.path().join("bad_redb.img");
    let (c, _, err) = run_cli(&[
        "--pool",
        redb_img.to_str().unwrap(),
        "--backend",
        "redb-single",
        "--inline-threshold",
        "32768",
        "pool",
        "init",
    ]);
    assert_ne!(c, 0);
    assert!(err.contains("16384") || err.contains("hard ceiling"));
    let _ = FsError::NotFound;
}


#[test]
fn fs_cli_stage4_posix_ext_passthrough_and_throttle() {
    let dir = tempdir().unwrap();
    let pool_dir = dir.path().join("s4_pool");
    let pool_str = pool_dir.to_str().unwrap();

    assert_eq!(run_cli(&["--pool", pool_str, "pool", "init"]).0, 0);
    assert_eq!(run_cli(&["--pool", pool_str, "vol", "init", "1"]).0, 0);

    let payload = "A".repeat(16 * 1024);
    assert_eq!(
        run_cli(&["--pool", pool_str, "fs", "write", "/sparse.bin", &payload]).0,
        0
    );
    let (c, out, err) = run_cli(&[
        "--pool",
        pool_str,
        "--json",
        "fs",
        "punch-hole",
        "/sparse.bin",
        "4096",
        "8192",
    ]);
    assert_eq!(c, 0, "punch-hole failed: {err}");
    assert!(out.contains("\"offset\": 4096"));

    // Xattr lifecycle via CLI
    assert_eq!(
        run_cli(&[
            "--pool",
            pool_str,
            "fs",
            "xattr",
            "set",
            "/sparse.bin",
            "user.tag",
            "v1"
        ])
        .0,
        0
    );
    let (c, out, _) = run_cli(&[
        "--pool",
        pool_str,
        "--json",
        "fs",
        "xattr",
        "get",
        "/sparse.bin",
        "user.tag",
    ]);
    assert_eq!(c, 0);
    assert!(out.contains("\"value_utf8\": \"v1\""));
    let (c, list_out, _) = run_cli(&["--pool", pool_str, "--json", "fs", "xattr", "list", "/sparse.bin"]);
    assert_eq!(c, 0);
    assert!(list_out.contains("user.tag"));
    assert_eq!(
        run_cli(&[
            "--pool",
            pool_str,
            "fs",
            "xattr",
            "rm",
            "/sparse.bin",
            "user.tag"
        ])
        .0,
        0
    );

    // Passthrough CLI subcommands
    let host_root = dir.path().join("host_root");
    std::fs::create_dir_all(&host_root).unwrap();
    let root_str = host_root.to_str().unwrap();

    let (c, cap_out, err) = run_cli(&["--json", "passthrough", root_str, "capabilities"]);
    assert_eq!(c, 0, "passthrough capabilities failed: {err}");
    assert!(cap_out.contains("\"supports_versioning\": false"));
    assert_eq!(
        run_cli(&["passthrough", root_str, "write", "/pt.txt", "pt-hello"]).0,
        0
    );
    let (c, pt_read, _) = run_cli(&["passthrough", root_str, "read", "/pt.txt"]);
    assert_eq!(c, 0);
    assert_eq!(pt_read.trim(), "pt-hello");
    assert_eq!(
        run_cli(&["passthrough", root_str, "link", "/pt.txt", "/pt2.txt"]).0,
        0
    );
    let (c, pt_stat, _) = run_cli(&["--json", "passthrough", root_str, "stat", "/pt2.txt"]);
    assert_eq!(c, 0);
    assert!(pt_stat.contains("\"nlink\": 2"));
    // Hardlink visibility in host filesystem
    assert_eq!(std::fs::read_to_string(host_root.join("pt2.txt")).unwrap(), "pt-hello");
}
