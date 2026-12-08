use fs_cli::run_cli_args;
use serde_json::Value;
use tempfile::tempdir;

fn cli(args: &[&str]) -> Value {
    let owned: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    let out = run_cli_args(&owned).unwrap_or_else(|e| panic!("cli {:?} failed: {:?}", args, e));
    serde_json::from_str(&out).unwrap_or_else(|_| serde_json::json!({ "raw": out }))
}

#[test]
fn cli_stage5_encrypted_pfs_audit_diff_merge_sync_and_mount_probe() {
    let tmp = tempdir().unwrap();
    let src_pool = tmp.path().join("src_pool");
    let dst_pool = tmp.path().join("dst_pool");
    let pfs_path = tmp.path().join("enc.pfs");
    let restore_dir = tmp.path().join("restored");
    let audit_log = tmp.path().join("audit.jsonl");

    // 1. Initialize encrypted Live Image pool + write file + commit + audit log
    let src_s = src_pool.to_string_lossy().to_string();
    let dst_s = dst_pool.to_string_lossy().to_string();
    let pfs_s = pfs_path.to_string_lossy().to_string();
    let res_s = restore_dir.to_string_lossy().to_string();
    let aud_s = audit_log.to_string_lossy().to_string();

    cli(&[
        "--pool", &src_s,
        "--backend", "dual-region",
        "--profile", "secure",
        "--passphrase", "cli-secret",
        "--kdf-fast",
        "--audit-log", &aud_s,
        "--json",
        "pool", "init",
    ]);
    cli(&[
        "--pool", &src_s,
        "--backend", "dual-region",
        "--profile", "secure",
        "--passphrase", "cli-secret",
        "--kdf-fast",
        "--audit-log", &aud_s,
        "--json",
        "vol", "init", "1",
    ]);
    cli(&[
        "--pool", &src_s,
        "--backend", "dual-region",
        "--profile", "secure",
        "--passphrase", "cli-secret",
        "--kdf-fast",
        "--json",
        "fs", "write", "/note.txt", "hello-stage5-cli\n",
    ]);
    let c1 = cli(&[
        "--pool", &src_s,
        "--backend", "dual-region",
        "--profile", "secure",
        "--passphrase", "cli-secret",
        "--kdf-fast",
        "--json",
        "branch", "commit", "c1",
    ]);
    let _c1_id = c1["commit"]["id"].as_u64().unwrap();

    // 2. Encrypted .pfs export -> verify -> key-rotate -> restore -> mount cat
    cli(&[
        "--pool", &src_s,
        "--backend", "dual-region",
        "--profile", "secure",
        "--passphrase", "cli-secret",
        "--kdf-fast",
        "--audit-log", &aud_s,
        "--json",
        "image", "export", "--scope", "pool", "--encrypt", "--passphrase", "pfs-pass-1", "--kdf-fast", &pfs_s,
    ]);
    cli(&[
        "--passphrase", "pfs-pass-1",
        "--kdf-fast",
        "--json",
        "image", "verify", &pfs_s,
    ]);
    cli(&[
        "--kdf-fast",
        "--audit-log", &aud_s,
        "--json",
        "image", "key-rotate", &pfs_s, "pfs-pass-1", "pfs-pass-2",
    ]);
    cli(&[
        "--passphrase", "pfs-pass-2",
        "--kdf-fast",
        "--json",
        "image", "restore", "--target-dir", &res_s, &pfs_s,
    ]);
    assert_eq!(
        std::fs::read_to_string(restore_dir.join("note.txt")).unwrap(),
        "hello-stage5-cli\n"
    );

    // 3. Audit verify
    let aud = cli(&["--json", "audit", "verify", &aud_s]);
    assert_eq!(aud["verified"].as_bool(), Some(true));

    // 4. Local sync push from encrypted src_pool -> dst_pool (pack)
    cli(&["--pool", &dst_s, "--backend", "pack", "--json", "pool", "init"]);
    cli(&["--pool", &dst_s, "--backend", "pack", "--json", "vol", "init", "1"]);
    let sync_out = cli(&[
        "--pool", &src_s,
        "--backend", "dual-region",
        "--profile", "secure",
        "--passphrase", "cli-secret",
        "--kdf-fast",
        "--audit-log", &aud_s,
        "--json",
        "sync", "push", "--target-pool", &dst_s, "--target-backend", "pack", "--anchor", "cli-a1",
    ]);
    let synced_c_id = sync_out["receipt"]["published_target_head"].as_u64().unwrap();

    // 5. Diff & merge via CLI on dst_pool
    let br_out = cli(&[
        "--pool", &dst_s, "--backend", "pack", "--json",
        "branch", "create", "feature", &synced_c_id.to_string(),
    ]);
    let _feat_id = br_out["branch"]["id"].as_u64().unwrap();
    cli(&[
        "--pool", &dst_s, "--backend", "pack", "--branch", "feature", "--json",
        "fs", "write", "/feat.txt", "from-feature\n",
    ]);
    let c_feat = cli(&[
        "--pool", &dst_s, "--backend", "pack", "--branch", "feature", "--json",
        "branch", "commit", "feat",
    ]);
    let c_feat_id = c_feat["commit"]["id"].as_u64().unwrap();

    let diff = cli(&[
        "--pool", &dst_s, "--backend", "pack", "--json",
        "diff", &synced_c_id.to_string(), &c_feat_id.to_string(),
    ]);
    assert!(!diff["diff"]["entries"].as_array().unwrap().is_empty());

    let merge = cli(&[
        "--pool", &dst_s, "--backend", "pack", "--json",
        "merge", "begin", &c_feat_id.to_string(),
    ]);
    let sess_id = merge["session"]["session_id"].as_u64().unwrap();
    cli(&[
        "--pool", &dst_s, "--backend", "pack", "--json",
        "merge", "commit", &sess_id.to_string(), "merged",
    ]);
    let read_merged = cli(&[
        "--pool", &dst_s, "--backend", "pack", "--json",
        "fs", "read", "/feat.txt",
    ]);
    assert_eq!(read_merged["content"].as_str(), Some("from-feature\n"));

    // 6. Desktop mount & sandbox probes
    let mcaps = cli(&["--pool", &dst_s, "--backend", "pack", "--json", "mount", "capabilities"]);
    assert_eq!(mcaps["capabilities"].as_array().unwrap().len(), 4);
    let scaps = cli(&["--json", "sandbox", "probe"]);
    assert!(scaps["capabilities"]["platform"].is_string());
}
