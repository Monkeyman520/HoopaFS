use serde_json::Value;
use std::fs;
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
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

#[test]
fn cli_image_and_backup_workflows_end_to_end() {
    let dir = tempdir().unwrap();
    let pool_dir = dir.path().join("pack_pool");
    let pool_str = pool_dir.to_str().unwrap();

    // 1. Initialize pool + volume, write file, create snapshot
    let (c, _, e) = run_cli(&[
        "--pool", pool_str, "--backend", "pack", "--meta", "route-d", "--json", "pool", "init",
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let (c, _, e) = run_cli(&[
        "--pool", pool_str, "--backend", "pack", "--meta", "route-d", "--json", "vol", "init", "1",
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let (c, _, e) = run_cli(&[
        "--pool", pool_str, "--backend", "pack", "--meta", "route-d", "--json",
        "fs", "write", "/hello.txt", "stage3-cli-payload",
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let (c, snap_out, e) = run_cli(&[
        "--pool", pool_str, "--backend", "pack", "--meta", "route-d", "--json",
        "snap", "create", "s1",
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let snap_val: Value = serde_json::from_str(&snap_out).unwrap();
    let snap_id = snap_val["snapshot"]["id"].as_u64().unwrap().to_string();

    // 2. Export snapshot, volume, and pool to .pfs
    let p_snap = dir.path().join("snap.pfs");
    let p_vol = dir.path().join("vol.pfs");
    let (c, _, e) = run_cli(&[
        "--pool", pool_str, "--backend", "pack", "--meta", "route-d", "--json",
        "image", "export", "--scope", "snapshot", "--id", &snap_id, p_snap.to_str().unwrap(),
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let (c, _, e) = run_cli(&[
        "--pool", pool_str, "--backend", "pack", "--meta", "route-d", "--json",
        "image", "export", "--scope", "volume", "--id", "1", p_vol.to_str().unwrap(),
    ]);
    assert_eq!(c, 0, "stderr: {e}");

    // 3. Inspect, verify, and lazy mount (ls / stat / cat)
    let (c, ins_out, e) = run_cli(&["--json", "image", "inspect", p_vol.to_str().unwrap()]);
    assert_eq!(c, 0, "stderr: {e}");
    let ins_val: Value = serde_json::from_str(&ins_out).unwrap();
    assert_eq!(ins_val["inspect"]["volume_count"], 1);

    let (c, ver_out, e) = run_cli(&["--json", "image", "verify", p_vol.to_str().unwrap()]);
    assert_eq!(c, 0, "stderr: {e}");
    let ver_val: Value = serde_json::from_str(&ver_out).unwrap();
    assert_eq!(ver_val["verify"]["blocks_verified"], 1);

    let (c, cat_out, e) = run_cli(&[
        "--json", "image", "mount", "--selector", "branch:1:main", p_vol.to_str().unwrap(), "cat", "/hello.txt",
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let cat_val: Value = serde_json::from_str(&cat_out).unwrap();
    assert_eq!(cat_val["content"], "stage3-cli-payload");

    // 4. Restore .pfs to host directory & to a fresh RedbSingleFile pool
    let out_dir = dir.path().join("restored_dir");
    let (c, _, e) = run_cli(&[
        "--json", "image", "restore", "--target-dir", out_dir.to_str().unwrap(), p_snap.to_str().unwrap(),
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    assert_eq!(fs::read_to_string(out_dir.join("hello.txt")).unwrap(), "stage3-cli-payload");

    let redb_pool = dir.path().join("restored_redb.img");
    let (c, _, e) = run_cli(&[
        "--pool", redb_pool.to_str().unwrap(), "--backend", "redb-single", "--json",
        "image", "restore", "--to-pool", p_vol.to_str().unwrap(),
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let (c, rd_out, e) = run_cli(&[
        "--pool", redb_pool.to_str().unwrap(), "--backend", "redb-single", "--json",
        "fs", "read", "/hello.txt",
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let rd_val: Value = serde_json::from_str(&rd_out).unwrap();
    assert_eq!(rd_val["content"], "stage3-cli-payload");

    // 5. NativeBackup create, verify, tamper-detect (exit code 16), and restore
    let bkp_dir = dir.path().join("backup_redb");
    let (c, _, e) = run_cli(&[
        "--pool", redb_pool.to_str().unwrap(), "--json",
        "backup", "create", "--layout", "redb-single", bkp_dir.to_str().unwrap(),
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let (c, _, e) = run_cli(&["--json", "backup", "verify", bkp_dir.to_str().unwrap()]);
    assert_eq!(c, 0, "stderr: {e}");

    let restored_bkp_pool = dir.path().join("restored_from_bkp.img");
    let (c, _, e) = run_cli(&[
        "--json", "backup", "restore", bkp_dir.to_str().unwrap(), restored_bkp_pool.to_str().unwrap(),
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    let (c, bkp_rd, e) = run_cli(&[
        "--pool", restored_bkp_pool.to_str().unwrap(), "--backend", "redb-single", "--json",
        "fs", "read", "/hello.txt",
    ]);
    assert_eq!(c, 0, "stderr: {e}");
    assert_eq!(serde_json::from_str::<Value>(&bkp_rd).unwrap()["content"], "stage3-cli-payload");

    // Corrupt backup payload -> verify fails with exit code 16 (CorruptionDetected)
    let manifest_raw: Value =
        serde_json::from_str(&fs::read_to_string(bkp_dir.join("backup-manifest.json")).unwrap())
            .unwrap();
    let rel = manifest_raw["artifacts"][0]["relative_path"]
        .as_str()
        .unwrap();
    let payload_file = bkp_dir.join("payload").join(rel);
    let mut bytes = fs::read(&payload_file).unwrap();
    bytes[0] ^= 0x01;
    fs::write(&payload_file, &bytes).unwrap();
    let (c, _, _) = run_cli(&["--json", "backup", "verify", bkp_dir.to_str().unwrap()]);
    assert_eq!(c, 16);
}
