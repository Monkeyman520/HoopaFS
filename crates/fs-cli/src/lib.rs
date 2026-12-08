mod stage5;
mod stage6;
mod stage7;

use fs_core::{
    BatchOp, BranchId, CapabilitySet, CommitId, DurabilityMode, EncryptionPolicy, EncryptionScope,
    FilesystemProfile, FilesystemProvider, FrozenLower, FsError, FsResult, HoopaCore,
    INLINE_THRESHOLD_DEFAULT, KdfParams, LayoutConfig, NodeKind, PACK_SEGMENT_SIZE_DEFAULT,
    PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, Session,
    SessionId, SnapshotId, ThrottleConfig, ThrottleMode, VolumeId, Workspace, WorkspaceId,
    XattrSetFlags, now_unix_ns,
};
use fs_platform::{ContainmentPolicy, PassthroughConfig, PassthroughProvider};
use fs_image::{
    BackupLayoutKind, ExportOptions, ImageViewSelector, PortableImageLower, RestoreOptions,
    create_native_backup_overwrite, export_branch, export_directory, export_pool,
    export_snapshot, export_volume, export_workspace, inspect_image, inspect_image_with_keys,
    restore_native_backup, restore_to_directory, restore_to_pool, rotate_pfs_key_slots,
    verify_image, verify_image_with_keys, verify_native_backup,
};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct CliGlobalOpts {
    pub pool_path: PathBuf,
    pub backend: String,
    pub meta: String,
    pub profile: String,
    pub inline_threshold: usize,
    pub vol_id: u64,
    pub branch: String,
    pub json: bool,
    pub throttle_iops: Option<u64>,
    pub throttle_bps: Option<u64>,
    pub throttle_mode: String,
    pub throttle_deadline_ms: u64,
    pub passphrase: Option<String>,
    pub cipher: String,
    pub audit_log: Option<PathBuf>,
    pub kdf_fast: bool,
}

impl Default for CliGlobalOpts {
    fn default() -> Self {
        Self {
            pool_path: PathBuf::from("./hoopafs-pool"),
            backend: "pack".into(),
            meta: "route-d".into(),
            profile: "durable".into(),
            inline_threshold: INLINE_THRESHOLD_DEFAULT,
            vol_id: 1,
            branch: "main".into(),
            json: false,
            throttle_iops: None,
            throttle_bps: None,
            throttle_mode: "reject".into(),
            throttle_deadline_ms: 100,
            passphrase: None,
            cipher: "xchacha20".into(),
            audit_log: None,
            kdf_fast: false,
        }
    }
}

fn parse_profile(s: &str) -> FsResult<(FilesystemProfile, DurabilityMode)> {
    match s {
        "ephemeral" => Ok((FilesystemProfile::EphemeralAgent, DurabilityMode::Volatile)),
        "portable" => Ok((FilesystemProfile::PortableWorkspace, DurabilityMode::Durable)),
        "durable" => Ok((FilesystemProfile::DurableStorage, DurabilityMode::Durable)),
        "high-throughput" => Ok((FilesystemProfile::HighThroughputData, DurabilityMode::Writeback)),
        "remote" => Ok((FilesystemProfile::RemoteWorkspace, DurabilityMode::Durable)),
        "secure" => Ok((FilesystemProfile::SecureWorkspace, DurabilityMode::Durable)),
        _ => Err(FsError::InvalidArgument(format!("unknown profile {:?}", s))),
    }
}

fn build_storage_kind(opts: &CliGlobalOpts) -> FsResult<StorageBackendKind> {
    let meta_kind = match opts.meta.as_str() {
        "memory" => MetadataBackendKind::Memory,
        "route-d" => MetadataBackendKind::RouteD {
            checkpoint_every: 128,
        },
        "route-c" => MetadataBackendKind::RouteC {
            max_chain_depth: Some(8),
        },
        other => {
            return Err(FsError::InvalidArgument(format!(
                "unknown metadata backend {:?}",
                other
            )));
        }
    };

    match opts.backend.as_str() {
        "memory" => Ok(StorageBackendKind::Memory),
        "pack" => Ok(StorageBackendKind::Pack {
            path: opts.pool_path.clone(),
            meta_kind,
            segment_size_bytes: PACK_SEGMENT_SIZE_DEFAULT,
        }),
        "local-dir" => Ok(StorageBackendKind::LocalDir {
            path: opts.pool_path.clone(),
            meta_kind,
        }),
        "dual-region" => Ok(StorageBackendKind::DualRegionImage {
            path: opts.pool_path.clone(),
        }),
        "redb-single" => Ok(StorageBackendKind::RedbSingleFile {
            path: opts.pool_path.clone(),
            inline_threshold: Some(opts.inline_threshold),
        }),
        other => Err(FsError::InvalidArgument(format!(
            "unknown storage backend {:?}",
            other
        ))),
    }
}

fn open_cli_core(opts: &CliGlobalOpts) -> FsResult<HoopaCore> {
    let (profile, durability) = parse_profile(&opts.profile)?;
    let kind = build_storage_kind(opts)?;
    let core = open_pool(
        kind,
        PoolOpenOptions {
            pool_id: PoolId(1),
            profile,
            durability,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig {
                inline_threshold: opts.inline_threshold,
                ..Default::default()
            },
            l1_cache_bytes: 16 * 1024 * 1024,
        },
    )?;
    if opts.throttle_iops.is_some() || opts.throttle_bps.is_some() {
        let mode = match opts.throttle_mode.as_str() {
            "reject" => ThrottleMode::Reject,
            "throttle" | "bounded" => ThrottleMode::BoundedThrottle {
                deadline_ms: opts.throttle_deadline_ms,
            },
            other => {
                return Err(FsError::InvalidArgument(format!(
                    "unknown --throttle-mode {other:?}"
                )));
            }
        };
        core.throttle().set_pool_limit(Some(ThrottleConfig {
            total_iops: opts.throttle_iops,
            total_bps: opts.throttle_bps,
            mode,
            ..Default::default()
        }));
    }
    Ok(core)
}

fn resolve_branch_and_ctx(
    core: &HoopaCore,
    opts: &CliGlobalOpts,
) -> FsResult<(Workspace, Session)> {
    let vol = VolumeId(opts.vol_id);
    let branches = core.meta().list_branches(vol)?;
    let branch_meta = if let Ok(bid) = opts.branch.parse::<u64>() {
        branches
            .into_iter()
            .find(|b| b.id == BranchId(bid))
            .ok_or(FsError::NotFound)?
    } else {
        branches
            .into_iter()
            .find(|b| b.name == opts.branch)
            .ok_or(FsError::NotFound)?
    };
    let portability = if opts.profile == "portable" {
        PortabilityProfile::Portable
    } else {
        PortabilityProfile::Native
    };
    let ws_id = WorkspaceId(1);
    let ws = core.open_workspace(
        ws_id,
        vol,
        branch_meta.id,
        ROOT_INODE_ID,
        portability,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        opts.profile == "ephemeral",
    );
    let sess = core.new_session(SessionId(1), ws_id, "fs-cli");
    Ok((ws, sess))
}

fn format_output(json_mode: bool, val: Value, text: String) -> String {
    if json_mode {
        serde_json::to_string_pretty(&val).unwrap_or_else(|_| "{}".into())
    } else {
        text
    }
}

pub fn run_cli_args(args: &[String]) -> Result<String, (i32, String)> {
    let mut opts = CliGlobalOpts::default();
    let mut pos: Vec<String> = Vec::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--pool" => {
                i += 1;
                opts.pool_path = PathBuf::from(args.get(i).ok_or((2, "missing --pool value".into()))?);
            }
            "--backend" => {
                i += 1;
                opts.backend = args.get(i).ok_or((2, "missing --backend value".into()))?.clone();
            }
            "--meta" => {
                i += 1;
                opts.meta = args.get(i).ok_or((2, "missing --meta value".into()))?.clone();
            }
            "--profile" => {
                i += 1;
                opts.profile = args.get(i).ok_or((2, "missing --profile value".into()))?.clone();
            }
            "--inline-threshold" => {
                i += 1;
                let v = args.get(i).ok_or((2, "missing --inline-threshold value".into()))?;
                opts.inline_threshold = v
                    .parse::<usize>()
                    .map_err(|_| (2, format!("invalid --inline-threshold {:?}", v)))?;
            }
            "--vol" => {
                i += 1;
                let v = args.get(i).ok_or((2, "missing --vol value".into()))?;
                opts.vol_id = v
                    .parse::<u64>()
                    .map_err(|_| (2, format!("invalid --vol {:?}", v)))?;
            }
            "--branch" => {
                i += 1;
                opts.branch = args.get(i).ok_or((2, "missing --branch value".into()))?.clone();
            }
            "--json" => {
                opts.json = true;
            }
            "--throttle-iops" => {
                i += 1;
                let v = args.get(i).ok_or((2, "missing --throttle-iops value".into()))?;
                opts.throttle_iops = Some(
                    v.parse::<u64>()
                        .map_err(|_| (2, format!("invalid --throttle-iops {:?}", v)))?,
                );
            }
            "--throttle-bps" => {
                i += 1;
                let v = args.get(i).ok_or((2, "missing --throttle-bps value".into()))?;
                opts.throttle_bps = Some(
                    v.parse::<u64>()
                        .map_err(|_| (2, format!("invalid --throttle-bps {:?}", v)))?,
                );
            }
            "--throttle-mode" => {
                i += 1;
                opts.throttle_mode = args
                    .get(i)
                    .ok_or((2, "missing --throttle-mode value".into()))?
                    .clone();
            }
            "--throttle-deadline-ms" => {
                i += 1;
                let v = args.get(i).ok_or((2, "missing --throttle-deadline-ms value".into()))?;
                opts.throttle_deadline_ms = v
                    .parse::<u64>()
                    .map_err(|_| (2, format!("invalid --throttle-deadline-ms {:?}", v)))?;
            }
            "--passphrase" if pos.is_empty() => {
                i += 1;
                opts.passphrase = Some(
                    args.get(i)
                        .ok_or((2, "missing --passphrase value".into()))?
                        .clone(),
                );
            }
            "--cipher" if pos.is_empty() => {
                i += 1;
                opts.cipher = args
                    .get(i)
                    .ok_or((2, "missing --cipher value".into()))?
                    .clone();
            }
            "--audit-log" => {
                i += 1;
                opts.audit_log = Some(PathBuf::from(
                    args.get(i)
                        .ok_or((2, "missing --audit-log value".into()))?,
                ));
            }
            "--kdf-fast" if pos.is_empty() => {
                opts.kdf_fast = true;
            }
            "--help" | "-h" => {
                return Ok(HELP_TEXT.to_string());
            }
            _ => pos.push(args[i].clone()),
        }
        i += 1;
    }

    if pos.is_empty() {
        return Ok(HELP_TEXT.to_string());
    }

    match execute_command(&opts, &pos) {
        Ok(out) => Ok(out),
        Err(err) => {
            let code = match err {
                FsError::PoolLocked(_) => 10,
                FsError::StaleEpoch => 11,
                FsError::NotSupported => 12,
                FsError::NoSpace => 13,
                FsError::IncompatibleFormat(_) => 14,
                FsError::CapabilityUnsupported(_) => 15,
                FsError::CorruptionDetected(_) => 16,
                FsError::PortabilityViolation(_) => 17,
                FsError::RateLimited(_) => 18,
                FsError::WouldBlock(_) => 19,
                FsError::TooManyLinks => 20,
                _ => 1,
            };
            let msg = if opts.json {
                serde_json::to_string_pretty(&json!({
                    "error": err.to_string(),
                    "exit_code": code,
                }))
                .unwrap_or_else(|_| err.to_string())
            } else {
                format!("error: {err}")
            };
            Err((code, msg))
        }
    }
}

fn execute_command(opts: &CliGlobalOpts, pos: &[String]) -> FsResult<String> {
    match pos.first().map(|s| s.as_str()) {
        Some("image") => return execute_image_command(opts, &pos[1..]),
        Some("backup") => return execute_backup_command(opts, &pos[1..]),
        Some("passthrough") => return execute_passthrough_command(opts, &pos[1..]),
        Some("audit") => return stage5::execute_audit_command(opts, &pos[1..]),
        Some("sandbox") => return stage5::execute_sandbox_command(opts, &pos[1..]),
        Some("stage6") => return stage6::execute_stage6_command(opts, &pos[1..]),
        Some("cluster") => return stage7::execute_cluster_command(opts, &pos[1..]),
        Some("lease") => return stage7::execute_lease_command(opts, &pos[1..]),
        Some("shard") => return stage7::execute_shard_command(opts, &pos[1..]),
        Some("auto-sync") => return stage7::execute_auto_sync_command(opts, &pos[1..]),
        Some("sync") if pos.get(1).map(|s| s.as_str()) == Some("bidirectional")
            && pos.iter().any(|a| a == "--endpoint") =>
        {
            return stage7::execute_sync_bidirectional_http(opts, &pos[2..]);
        }
        _ => {}
    }
    let shared_audit = stage5::open_audit_sink(opts)?;
    let core = stage5::open_cli_core_with_crypto_and_audit(opts, shared_audit.clone())?;
    let now = now_unix_ns();

    match pos.first().map(|s| s.as_str()) {
        Some("diff") => return stage5::execute_diff_command(&core, opts, &pos[1..]),
        Some("merge") => return stage5::execute_merge_command(&core, opts, &pos[1..], shared_audit),
        Some("sync") => {
            if pos.get(1).map(|s| s.as_str()) == Some("bidirectional") {
                return stage7::execute_sync_bidirectional_local(
                    &core,
                    opts,
                    &pos[2..],
                    shared_audit,
                );
            }
            return stage5::execute_sync_command(&core, opts, &pos[1..], shared_audit);
        }
        Some("mount") => return stage5::execute_mount_command(&core, opts, &pos[1..], shared_audit),
        _ => {}
    }

    match pos.iter().map(|s| s.as_str()).collect::<Vec<_>>().as_slice() {
        ["pool", "init"] => {
            let cap = core.blob().capacity_stats();
            Ok(format_output(
                opts.json,
                json!({
                    "status": "initialized",
                    "pool": opts.pool_path.display().to_string(),
                    "backend": opts.backend,
                    "capacity": cap,
                }),
                format!("initialized pool at {}", opts.pool_path.display()),
            ))
        }
        ["pool", "info"] => {
            let mem = core.meta().memory_stats();
            let cap = core.blob().capacity_stats();
            let segs = core.blob().list_segments()?;
            Ok(format_output(
                opts.json,
                json!({
                    "pool": opts.pool_path.display().to_string(),
                    "meta_stats": mem,
                    "capacity": cap,
                    "segments": segs,
                    "durable_rev": core.meta().durable_revision(),
                }),
                format!(
                    "pool={} inodes={} branches={} used_bytes={}",
                    opts.pool_path.display(),
                    mem.inode_count,
                    mem.branch_count,
                    cap.used_bytes
                ),
            ))
        }
        ["vol", "init", vol_str] => {
            let vid = vol_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid vol id".into()))?;
            let (br, cid) = core.init_volume(VolumeId(vid), 0o755)?;
            Ok(format_output(
                opts.json,
                json!({
                    "volume_id": vid,
                    "branch_id": br.0,
                    "commit_id": cid.0,
                }),
                format!("initialized volume {} (main branch={}, commit={})", vid, br.0, cid.0),
            ))
        }
        ["branch", "list"] => {
            let branches = core.meta().list_branches(VolumeId(opts.vol_id))?;
            Ok(format_output(
                opts.json,
                json!({ "branches": branches }),
                branches
                    .iter()
                    .map(|b| format!("{} (id={}, head={}, epoch={})", b.name, b.id.0, b.head_commit.0, b.epoch.0))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ))
        }
        ["branch", "create", name, commit_str] => {
            let cid = commit_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid commit id".into()))?;
            let b = core
                .ver()
                .create_branch(VolumeId(opts.vol_id), name.to_string(), CommitId(cid), now)?;
            Ok(format_output(
                opts.json,
                json!({ "branch": b }),
                format!("created branch {} (id={})", b.name, b.id.0),
            ))
        }
        ["branch", "clone", name, snap_str] => {
            let sid = snap_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid snapshot id".into()))?;
            let b = core.ver().clone_from_snapshot(
                VolumeId(opts.vol_id),
                SnapshotId(sid),
                name.to_string(),
                now,
            )?;
            Ok(format_output(
                opts.json,
                json!({ "branch": b }),
                format!("cloned branch {} (id={}) from snapshot {}", b.name, b.id.0, sid),
            ))
        }
        ["branch", "rollback", commit_str] => {
            let cid = commit_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid commit id".into()))?;
            let (ws, _) = resolve_branch_and_ctx(&core, opts)?;
            let b = core.ver().rollback(ws.branch_id, CommitId(cid), now)?;
            Ok(format_output(
                opts.json,
                json!({ "branch": b }),
                format!("rolled back branch {} to commit {} (new epoch={})", b.name, cid, b.epoch.0),
            ))
        }
        ["branch", "commit", msg] => {
            let (ws, _) = resolve_branch_and_ctx(&core, opts)?;
            let node = core.ver().publish_commit(
                ws.branch_id,
                Some(msg.to_string()),
                fs_core::ChangeSummary::default(),
                now,
            )?;
            Ok(format_output(
                opts.json,
                json!({ "commit": node }),
                format!("committed {} on branch {}", node.id.0, ws.branch_id.0),
            ))
        }
        ["snap", "create", name] => {
            let (ws, _) = resolve_branch_and_ctx(&core, opts)?;
            let s = core
                .ver()
                .create_snapshot(ws.volume_id, ws.branch_id, name.to_string(), true, now)?;
            Ok(format_output(
                opts.json,
                json!({ "snapshot": s }),
                format!("created snapshot {} (id={}, commit={})", s.name, s.id.0, s.commit_id.0),
            ))
        }
        ["snap", "list"] => {
            let snaps = core.meta().list_snapshots(VolumeId(opts.vol_id))?;
            Ok(format_output(
                opts.json,
                json!({ "snapshots": snaps }),
                snaps
                    .iter()
                    .map(|s| format!("{} (id={}, commit={})", s.name, s.id.0, s.commit_id.0))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ))
        }
        ["snap", "delete", snap_str] => {
            let sid = snap_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid snapshot id".into()))?;
            core.ver().delete_snapshot(SnapshotId(sid))?;
            Ok(format_output(
                opts.json,
                json!({ "deleted_snapshot": sid }),
                format!("deleted snapshot {}", sid),
            ))
        }
        ["checkpoint", "info"] => Ok(format_output(
            opts.json,
            json!({
                "note": "EphemeralTurnCheckpoint (VER-013) is non-durable in-memory/active-view state scoped to a live Core session; use Rust Native API or `snap create` for durable CLI persistence."
            }),
            "EphemeralTurnCheckpoint (VER-013) is non-durable and scoped to a live Core session.".into(),
        )),
        ["fs", "mkdir", path] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let ino = core.fs().mkdir(&ws, &sess, path, 0o755, now)?;
            Ok(format_output(
                opts.json,
                json!({ "inode_id": ino.0, "path": path }),
                format!("created dir {} (inode={})", path, ino.0),
            ))
        }
        ["fs", "write", path, text] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs().write_file(&ws, &sess, path, text.as_bytes(), now)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "bytes": text.len() }),
                format!("wrote {} bytes to {}", text.len(), path),
            ))
        }
        ["fs", "read", path] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let data = core.fs().read_file(&ws, &sess, path)?;
            let text = String::from_utf8_lossy(&data).to_string();
            Ok(format_output(
                opts.json,
                json!({ "path": path, "size": data.len(), "content": text }),
                text,
            ))
        }
        ["fs", "stat", path] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let st = core.fs().stat(&ws, &sess, path)?;
            Ok(format_output(
                opts.json,
                json!({ "stat": st }),
                format!("inode={} kind={:?} size={} nlink={}", st.id.0, st.kind, st.size, st.nlink),
            ))
        }
        ["fs", "ls", path] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let page = core.fs().readdir(&ws, &sess, path, None, 1000)?;
            Ok(format_output(
                opts.json,
                json!({ "entries": page.entries }),
                page.entries
                    .iter()
                    .map(|e| format!("{}\t{}", e.inode_id.0, e.name))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ))
        }
        ["fs", "rm", path] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs().unlink(&ws, &sess, path)?;
            Ok(format_output(
                opts.json,
                json!({ "unlinked": path }),
                format!("unlinked {}", path),
            ))
        }
        ["fs", "rmdir", path] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs().rmdir(&ws, &sess, path)?;
            Ok(format_output(
                opts.json,
                json!({ "removed_dir": path }),
                format!("removed dir {}", path),
            ))
        }
        ["fs", "mv", src, dst] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs().rename(&ws, &sess, src, dst)?;
            Ok(format_output(
                opts.json,
                json!({ "src": src, "dst": dst }),
                format!("renamed {} -> {}", src, dst),
            ))
        }
        ["fs", "symlink", link_path, target] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let ino = core.fs().symlink(&ws, &sess, link_path, target, now)?;
            Ok(format_output(
                opts.json,
                json!({ "inode_id": ino.0, "link": link_path, "target": target }),
                format!("created symlink {} -> {}", link_path, target),
            ))
        }
        ["fs", "readlink", path] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let target = core.fs().readlink(&ws, &sess, path)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "target": target }),
                target,
            ))
        }
        ["fs", "truncate", path, size_str] => {
            let sz = size_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid truncate size".into()))?;
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs().truncate(&ws, &sess, path, sz, now)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "size": sz }),
                format!("truncated {} to {} bytes", path, sz),
            ))
        }
        ["fs", "link", src, dst] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs().as_ref().link(&ws, &sess, src, dst)?;
            Ok(format_output(
                opts.json,
                json!({ "existing": src, "new_path": dst }),
                format!("linked {} -> {}", dst, src),
            ))
        }
        ["fs", "punch-hole", path, offset_str, len_str] => {
            let offset = offset_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid punch-hole offset".into()))?;
            let len = len_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid punch-hole len".into()))?;
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs()
                .as_ref()
                .punch_hole(&ws, &sess, path, offset, len, now)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "offset": offset, "len": len }),
                format!("punched hole in {} at offset={} len={}", path, offset, len),
            ))
        }
        ["fs", "xattr", "get", path, name] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let val = core.fs().as_ref().getxattr(&ws, &sess, path, name)?;
            let text_val = String::from_utf8_lossy(&val).to_string();
            Ok(format_output(
                opts.json,
                json!({ "path": path, "name": name, "value_bytes": val, "value_utf8": text_val }),
                text_val,
            ))
        }
        ["fs", "xattr", "set", path, name, value] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs().as_ref().setxattr(
                &ws,
                &sess,
                path,
                name,
                value.as_bytes(),
                XattrSetFlags::Default,
                now,
            )?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "name": name, "len": value.len() }),
                format!("set xattr {} on {} ({} bytes)", name, path, value.len()),
            ))
        }
        ["fs", "xattr", "list", path] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let names = core.fs().as_ref().listxattr(&ws, &sess, path)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "names": names }),
                names.join("\n"),
            ))
        }
        ["fs", "xattr", "rm", path, name] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            core.fs().as_ref().removexattr(&ws, &sess, path, name, now)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "removed": name }),
                format!("removed xattr {} on {}", name, path),
            ))
        }
        ["batch", json_or_file] => {
            let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
            let raw = if std::path::Path::new(json_or_file).exists() {
                std::fs::read_to_string(json_or_file).map_err(|e| FsError::Io(e.to_string()))?
            } else {
                json_or_file.to_string()
            };
            let batch_ops: Vec<BatchOp> =
                serde_json::from_str(&raw).map_err(|e| FsError::InvalidArgument(e.to_string()))?;
            let count = batch_ops.len();
            core.fs().apply_batch(&ws, &sess, batch_ops, now)?;
            Ok(format_output(
                opts.json,
                json!({ "applied_ops": count }),
                format!("applied atomic batch of {} ops", count),
            ))
        }
        ["watch", from_str] => {
            let from_seq = from_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid from_seq".into()))?;
            let (ws, _) = resolve_branch_and_ctx(&core, opts)?;
            let entries = core.ver().watch_commits(ws.branch_id, from_seq, 100)?;
            Ok(format_output(
                opts.json,
                json!({ "commits": entries }),
                entries
                    .iter()
                    .map(|e| format!("seq={} commit={} epoch={}", e.seq, e.commit_id.0, e.epoch.0))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ))
        }
        ["gc"] => {
            let rep = core.gc().run_gc(None, &[])?;
            Ok(format_output(
                opts.json,
                json!({ "gc": rep }),
                format!("gc scanned={} deleted={} bytes_reclaimed={}", rep.scanned, rep.deleted, rep.bytes_reclaimed),
            ))
        }
        ["compact", seg_str] => {
            let sid = seg_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid segment id".into()))?;
            let rep = core.compactor().compact_segment(sid, None, &[])?;
            Ok(format_output(
                opts.json,
                json!({ "compaction": rep }),
                format!("compacted seg={} migrated={} reclaimed={}", sid, rep.blobs_migrated, rep.old_segment_reclaimed),
            ))
        }
        ["scrub"] => {
            let rep = core.scrub().run_scrub(None)?;
            Ok(format_output(
                opts.json,
                json!({ "scrub": rep }),
                format!("scrub verified={} clean={}", rep.objects_verified, rep.is_clean()),
            ))
        }
        _ => Err(FsError::InvalidArgument(format!(
            "unrecognized command: {:?}",
            pos
        ))),
    }
}

fn parse_portability_flag(s: &str) -> FsResult<PortabilityProfile> {
    match s {
        "native" => Ok(PortabilityProfile::Native),
        "portable" => Ok(PortabilityProfile::Portable),
        other => Err(FsError::InvalidArgument(format!(
            "unknown portability profile {other:?}"
        ))),
    }
}

fn parse_selector_flag(s: &str) -> FsResult<ImageViewSelector> {
    if s == "default" {
        return Ok(ImageViewSelector::Default);
    }
    if let Some(idx) = s.strip_prefix("tree:") {
        let index = idx
            .parse::<usize>()
            .map_err(|_| FsError::InvalidArgument(format!("invalid tree selector {s:?}")))?;
        return Ok(ImageViewSelector::TreeIndex { index });
    }
    if let Some(rest) = s.strip_prefix("branch:") {
        let (vol, branch) = rest
            .split_once(':')
            .ok_or_else(|| FsError::InvalidArgument(format!("invalid branch selector {s:?}")))?;
        let vid = vol
            .parse::<u64>()
            .map_err(|_| FsError::InvalidArgument(format!("invalid volume id in {s:?}")))?;
        return Ok(ImageViewSelector::VolumeBranch {
            volume_id: VolumeId(vid),
            branch: branch.to_string(),
        });
    }
    if let Some(rest) = s.strip_prefix("snap:") {
        let (vol, snap) = rest
            .split_once(':')
            .ok_or_else(|| FsError::InvalidArgument(format!("invalid snap selector {s:?}")))?;
        let vid = vol
            .parse::<u64>()
            .map_err(|_| FsError::InvalidArgument(format!("invalid volume id in {s:?}")))?;
        return Ok(ImageViewSelector::VolumeSnapshot {
            volume_id: VolumeId(vid),
            snapshot: snap.to_string(),
        });
    }
    if let Some(rest) = s.strip_prefix("commit:") {
        let (vol, cid) = rest
            .split_once(':')
            .ok_or_else(|| FsError::InvalidArgument(format!("invalid commit selector {s:?}")))?;
        let vid = vol
            .parse::<u64>()
            .map_err(|_| FsError::InvalidArgument(format!("invalid volume id in {s:?}")))?;
        let commit = cid
            .parse::<u64>()
            .map_err(|_| FsError::InvalidArgument(format!("invalid commit id in {s:?}")))?;
        return Ok(ImageViewSelector::VolumeCommit {
            volume_id: VolumeId(vid),
            commit_id: CommitId(commit),
        });
    }
    Err(FsError::InvalidArgument(format!(
        "unknown selector {s:?} (expected default|tree:N|branch:VOL:NAME|snap:VOL:NAME|commit:VOL:ID)"
    )))
}

fn parse_backup_layout(s: &str) -> FsResult<BackupLayoutKind> {
    match s {
        "route-d-pack" => Ok(BackupLayoutKind::RouteDPack),
        "route-d-dir" => Ok(BackupLayoutKind::RouteDLocalDir),
        "route-c-pack" => Ok(BackupLayoutKind::RouteCPack),
        "route-c-dir" => Ok(BackupLayoutKind::RouteCLocalDir),
        "dual-region" => Ok(BackupLayoutKind::DualRegionImage),
        "redb-single" => Ok(BackupLayoutKind::RedbSingleFile),
        other => Err(FsError::InvalidArgument(format!(
            "unknown backup layout {other:?}"
        ))),
    }
}

fn execute_image_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let sub = args
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| FsError::InvalidArgument("missing image subcommand".into()))?;
    let rest = &args[1..];
    match sub {
        "export" => {
            let mut scope = "pool".to_string();
            let mut id_arg: Option<u64> = None;
            let mut src_dir: Option<PathBuf> = None;
            let mut portability = PortabilityProfile::Portable;
            let mut strict_git = false;
            let mut encrypt = false;
            let mut pass = opts.passphrase.clone();
            let mut cipher_str = opts.cipher.clone();
            let mut kdf_fast = opts.kdf_fast;
            let mut free = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--scope" => {
                        i += 1;
                        scope = rest
                            .get(i)
                            .ok_or_else(|| FsError::InvalidArgument("missing --scope value".into()))?
                            .clone();
                    }
                    "--id" => {
                        i += 1;
                        let v = rest
                            .get(i)
                            .ok_or_else(|| FsError::InvalidArgument("missing --id value".into()))?;
                        id_arg = Some(
                            v.parse::<u64>()
                                .map_err(|_| FsError::InvalidArgument(format!("invalid --id {v:?}")))?,
                        );
                    }
                    "--src" => {
                        i += 1;
                        src_dir = Some(PathBuf::from(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --src value".into()))?,
                        ));
                    }
                    "--portability" => {
                        i += 1;
                        portability = parse_portability_flag(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --portability value".into()))?,
                        )?;
                    }
                    "--strict-git" => strict_git = true,
                    "--encrypt" => encrypt = true,
                    "--passphrase" => {
                        i += 1;
                        pass = Some(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --passphrase value".into()))?
                                .clone(),
                        );
                        encrypt = true;
                    }
                    "--cipher" => {
                        i += 1;
                        cipher_str = rest
                            .get(i)
                            .ok_or_else(|| FsError::InvalidArgument("missing --cipher value".into()))?
                            .clone();
                    }
                    "--kdf-fast" => kdf_fast = true,
                    other => free.push(other.to_string()),
                }
                i += 1;
            }
            let out_pfs = PathBuf::from(
                free.first()
                    .ok_or_else(|| FsError::InvalidArgument("missing output .pfs path".into()))?,
            );
            let mut exp_opts = ExportOptions {
                portability,
                strict_git,
                now_ns: now_unix_ns(),
                ..ExportOptions::default()
            };
            let shared_audit = stage5::open_audit_sink(opts)?;
            if encrypt {
                let cipher = stage5::parse_cipher_flag(&cipher_str)?;
                let kdf = if kdf_fast {
                    KdfParams::fast_for_tests()
                } else {
                    KdfParams::default()
                };
                exp_opts.encryption = Some(EncryptionPolicy {
                    scope: EncryptionScope::FullEncryption,
                    cipher,
                    kdf,
                    ..EncryptionPolicy::default()
                });
                if let Some(p) = &pass {
                    exp_opts
                        .key_providers
                        .push(stage5::make_passphrase_provider(p, cipher, kdf_fast));
                    exp_opts.passphrase = Some(p.clone());
                }
                exp_opts.audit = shared_audit.clone();
            }
            let result = match scope.as_str() {
                "dir" | "directory" => {
                    let src = src_dir.ok_or_else(|| {
                        FsError::InvalidArgument("--src <DIR> required for --scope dir".into())
                    })?;
                    export_directory(&src, &out_pfs, &exp_opts)?
                }
                "snapshot" => {
                    let sid = SnapshotId(id_arg.ok_or_else(|| {
                        FsError::InvalidArgument("--id <SNAP_ID> required for --scope snapshot".into())
                    })?);
                    let core = stage5::open_cli_core_with_crypto_and_audit(opts, shared_audit.clone())?;
                    export_snapshot(&core, VolumeId(opts.vol_id), sid, &out_pfs, &exp_opts)?
                }
                "branch" => {
                    let core = stage5::open_cli_core_with_crypto_and_audit(opts, shared_audit.clone())?;
                    let bid = if let Some(id) = id_arg {
                        BranchId(id)
                    } else {
                        let (ws, _) = resolve_branch_and_ctx(&core, opts)?;
                        ws.branch_id
                    };
                    export_branch(&core, VolumeId(opts.vol_id), bid, &out_pfs, &exp_opts)?
                }
                "workspace" => {
                    let core = stage5::open_cli_core_with_crypto_and_audit(opts, shared_audit.clone())?;
                    let (ws, sess) = resolve_branch_and_ctx(&core, opts)?;
                    export_workspace(core.fs().as_ref(), &ws, &sess, &out_pfs, &exp_opts)?
                }
                "volume" => {
                    let core = stage5::open_cli_core_with_crypto_and_audit(opts, shared_audit.clone())?;
                    let vid = VolumeId(id_arg.unwrap_or(opts.vol_id));
                    export_volume(&core, vid, &out_pfs, &exp_opts)?
                }
                "pool" => {
                    let core = stage5::open_cli_core_with_crypto_and_audit(opts, shared_audit.clone())?;
                    export_pool(&core, &out_pfs, &exp_opts)?
                }
                other => {
                    return Err(FsError::InvalidArgument(format!("unknown --scope {other:?}")));
                }
            };
            Ok(format_output(
                opts.json,
                json!({
                    "exported": out_pfs.display().to_string(),
                    "result": result,
                }),
                format!(
                    "exported {} ({} logical bytes, {} unique bytes)",
                    out_pfs.display(),
                    result.manifest.total_logical_bytes,
                    result.manifest.total_unique_data_bytes
                ),
            ))
        }
        "inspect" => {
            let pfs = PathBuf::from(
                rest.first()
                    .ok_or_else(|| FsError::InvalidArgument("missing .pfs path".into()))?,
            );
            let rep = if let Some(p) = &opts.passphrase {
                let cipher = stage5::parse_cipher_flag(&opts.cipher)?;
                inspect_image_with_keys(
                    &pfs,
                    &[stage5::make_passphrase_provider(p, cipher, opts.kdf_fast)],
                    stage5::open_audit_sink(opts)?,
                )?
            } else {
                inspect_image(&pfs)?
            };
            Ok(format_output(
                opts.json,
                json!({ "inspect": rep }),
                format!(
                    "pfs={} trees={} volumes={} logical_bytes={}",
                    pfs.display(),
                    rep.tree_count,
                    rep.volume_count,
                    rep.manifest.total_logical_bytes
                ),
            ))
        }
        "verify" => {
            let pfs = PathBuf::from(
                rest.first()
                    .ok_or_else(|| FsError::InvalidArgument("missing .pfs path".into()))?,
            );
            let rep = if let Some(p) = &opts.passphrase {
                let cipher = stage5::parse_cipher_flag(&opts.cipher)?;
                verify_image_with_keys(
                    &pfs,
                    &[stage5::make_passphrase_provider(p, cipher, opts.kdf_fast)],
                    stage5::open_audit_sink(opts)?,
                )?
            } else {
                verify_image(&pfs)?
            };
            Ok(format_output(
                opts.json,
                json!({ "verify": rep }),
                format!(
                    "verified {} blocks={} bytes={}",
                    pfs.display(),
                    rep.blocks_verified,
                    rep.verified_data_bytes
                ),
            ))
        }
        "key-rotate" => {
            if rest.len() < 3 {
                return Err(FsError::InvalidArgument(
                    "usage: image key-rotate <PFS> <OLD_PASSPHRASE> <NEW_PASSPHRASE>".into(),
                ));
            }
            let pfs = PathBuf::from(&rest[0]);
            let cipher = stage5::parse_cipher_flag(&opts.cipher)?;
            let old_p = stage5::make_passphrase_provider(&rest[1], cipher, opts.kdf_fast);
            let new_p = stage5::make_passphrase_provider(&rest[2], cipher, opts.kdf_fast);
            let audit = stage5::open_audit_sink(opts)?;
            let slots = rotate_pfs_key_slots(
                &pfs,
                old_p.as_ref(),
                new_p.as_ref(),
                "rotated-passphrase",
                audit,
            )?;
            Ok(format_output(
                opts.json,
                json!({ "slots": slots }),
                format!("rotated key slot on {} (active_slots={})", pfs.display(), slots.len()),
            ))
        }
        "restore" => {
            let mut target_dir: Option<PathBuf> = None;
            let mut to_pool = false;
            let mut selector = ImageViewSelector::Default;
            let mut portability = PortabilityProfile::Native;
            let mut strict_git = false;
            let mut overwrite = false;
            let mut free = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--target-dir" => {
                        i += 1;
                        target_dir = Some(PathBuf::from(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --target-dir value".into()))?,
                        ));
                    }
                    "--to-pool" => to_pool = true,
                    "--selector" => {
                        i += 1;
                        selector = parse_selector_flag(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --selector value".into()))?,
                        )?;
                    }
                    "--portability" => {
                        i += 1;
                        portability = parse_portability_flag(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --portability value".into()))?,
                        )?;
                    }
                    "--strict-git" => strict_git = true,
                    "--overwrite" => overwrite = true,
                    other => free.push(other.to_string()),
                }
                i += 1;
            }
            let pfs = PathBuf::from(
                free.first()
                    .ok_or_else(|| FsError::InvalidArgument("missing .pfs path".into()))?,
            );
            let mut r_opts = RestoreOptions {
                portability,
                strict_git,
                selector,
                target_platform: None,
                overwrite,
                target_volume_id: None,
                target_branch: None,
                ..RestoreOptions::default()
            };
            if let Some(p) = &opts.passphrase {
                let cipher = stage5::parse_cipher_flag(&opts.cipher)?;
                r_opts
                    .key_providers
                    .push(stage5::make_passphrase_provider(p, cipher, opts.kdf_fast));
            }
            let shared_restore_audit = stage5::open_audit_sink(opts)?;
            r_opts.audit = shared_restore_audit.clone();
            if let Some(dir) = target_dir {
                let rep = restore_to_directory(&pfs, &dir, &r_opts)?;
                Ok(format_output(
                    opts.json,
                    json!({ "restored_dir": dir.display().to_string(), "report": rep }),
                    format!(
                        "restored {} entries ({} bytes) to {}",
                        rep.entries_restored,
                        rep.bytes_restored,
                        dir.display()
                    ),
                ))
            } else if to_pool {
                let core = stage5::open_cli_core_with_crypto_and_audit(opts, shared_restore_audit)?;
                let rep = restore_to_pool(&pfs, &core, &r_opts)?;
                Ok(format_output(
                    opts.json,
                    json!({ "restored_pool": opts.pool_path.display().to_string(), "report": rep }),
                    format!(
                        "restored {} volume(s), {} branch(es), {} commit(s), {} entry(ies)",
                        rep.restored_volumes.len(),
                        rep.restored_branches,
                        rep.restored_commits,
                        rep.entries_materialized
                    ),
                ))
            } else {
                Err(FsError::InvalidArgument(
                    "specify either --target-dir <DIR> or --to-pool".into(),
                ))
            }
        }
        "mount" => {
            let mut selector = ImageViewSelector::Default;
            let mut free = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--selector" => {
                        i += 1;
                        selector = parse_selector_flag(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --selector value".into()))?,
                        )?;
                    }
                    other => free.push(other.to_string()),
                }
                i += 1;
            }
            if free.len() < 3 {
                return Err(FsError::InvalidArgument(
                    "usage: image mount [--selector <SEL>] <PFS> <ls|cat|stat> <PATH>".into(),
                ));
            }
            let pfs = PathBuf::from(&free[0]);
            let op = free[1].as_str();
            let req_path = free[2].as_str();
            let lower = if let Some(p) = &opts.passphrase {
                let cipher = stage5::parse_cipher_flag(&opts.cipher)?;
                PortableImageLower::open_encrypted(
                    &pfs,
                    selector,
                    vec![stage5::make_passphrase_provider(p, cipher, opts.kdf_fast)],
                    stage5::open_audit_sink(opts)?,
                )?
            } else {
                PortableImageLower::open(&pfs, selector)?
            };
            let ino = resolve_lower_path(&lower, req_path)?;
            match op {
                "ls" => {
                    let entries = lower.readdir(ino)?;
                    Ok(format_output(
                        opts.json,
                        json!({ "entries": entries, "telemetry": {
                            "data_bytes_read": lower.telemetry().data_bytes_read,
                            "block_verifications": lower.telemetry().block_verifications,
                        }}),
                        entries
                            .iter()
                            .map(|d| d.name.as_str())
                            .collect::<Vec<_>>()
                            .join("\n"),
                    ))
                }
                "stat" => {
                    let meta = lower.stat(ino)?;
                    Ok(format_output(
                        opts.json,
                        json!({ "stat": meta }),
                        format!(
                            "ino={} kind={:?} mode={:o} size={}",
                            meta.lower_ino.0, meta.kind, meta.mode, meta.size
                        ),
                    ))
                }
                "cat" => {
                    let meta = lower.stat(ino)?;
                    if meta.kind != NodeKind::File {
                        return Err(FsError::IsADirectory);
                    }
                    let data = lower.read_range(ino, 0, meta.size as usize)?;
                    let tel = lower.telemetry();
                    let text_out = String::from_utf8_lossy(&data).into_owned();
                    Ok(format_output(
                        opts.json,
                        json!({
                            "path": req_path,
                            "size": data.len(),
                            "content": text_out,
                            "block_verifications": tel.block_verifications,
                            "data_bytes_read": tel.data_bytes_read,
                        }),
                        text_out,
                    ))
                }
                other => Err(FsError::InvalidArgument(format!(
                    "unknown image mount op {other:?}"
                ))),
            }
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown image subcommand {other:?}"
        ))),
    }
}

fn resolve_lower_path(lower: &dyn FrozenLower, path: &str) -> FsResult<fs_core::InodeId> {
    let mut cur = lower.root_inode();
    for seg in path.split('/').filter(|s| !s.is_empty() && *s != ".") {
        if seg == ".." {
            return Err(FsError::NamespaceEscape(".. not permitted".into()));
        }
        cur = lower.lookup(cur, seg)?.ok_or(FsError::NotFound)?;
    }
    Ok(cur)
}

fn execute_backup_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let sub = args
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| FsError::InvalidArgument("missing backup subcommand".into()))?;
    let rest = &args[1..];
    match sub {
        "create" => {
            let mut layout_str: Option<String> = None;
            let mut overwrite = false;
            let mut free = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--layout" => {
                        i += 1;
                        layout_str = Some(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --layout value".into()))?
                                .clone(),
                        );
                    }
                    "--overwrite" => overwrite = true,
                    other => free.push(other.to_string()),
                }
                i += 1;
            }
            let layout = match layout_str.as_deref() {
                Some(s) => parse_backup_layout(s)?,
                None => match (opts.backend.as_str(), opts.meta.as_str()) {
                    ("pack", "route-c") => BackupLayoutKind::RouteCPack,
                    ("pack", _) => BackupLayoutKind::RouteDPack,
                    ("local-dir", "route-c") => BackupLayoutKind::RouteCLocalDir,
                    ("local-dir", _) => BackupLayoutKind::RouteDLocalDir,
                    ("dual-region", _) => BackupLayoutKind::DualRegionImage,
                    ("redb-single", _) => BackupLayoutKind::RedbSingleFile,
                    other => {
                        return Err(FsError::InvalidArgument(format!(
                            "cannot infer backup layout from {other:?}; pass --layout"
                        )));
                    }
                },
            };
            let out_dir = PathBuf::from(
                free.first()
                    .ok_or_else(|| FsError::InvalidArgument("missing backup output dir".into()))?,
            );
            let manifest = create_native_backup_overwrite(
                &opts.pool_path,
                layout,
                &out_dir,
                None,
                overwrite,
            )?;
            Ok(format_output(
                opts.json,
                json!({ "manifest": manifest }),
                format!(
                    "created native backup at {} ({} artifacts, durable_rev={})",
                    out_dir.display(),
                    manifest.artifacts.len(),
                    manifest.durable_revision
                ),
            ))
        }
        "verify" => {
            let dir = PathBuf::from(
                rest.first()
                    .ok_or_else(|| FsError::InvalidArgument("missing backup dir".into()))?,
            );
            let rep = verify_native_backup(&dir)?;
            Ok(format_output(
                opts.json,
                json!({ "verify": rep }),
                format!(
                    "verified backup {} ({} artifacts, {} bytes)",
                    dir.display(),
                    rep.verified_artifacts,
                    rep.total_bytes
                ),
            ))
        }
        "restore" => {
            let mut overwrite = false;
            let mut free = Vec::new();
            for arg in rest {
                if arg == "--overwrite" {
                    overwrite = true;
                } else {
                    free.push(arg.clone());
                }
            }
            if free.len() < 2 {
                return Err(FsError::InvalidArgument(
                    "usage: backup restore [--overwrite] <BACKUP_DIR> <TARGET_POOL_PATH>".into(),
                ));
            }
            let backup_dir = PathBuf::from(&free[0]);
            let target = PathBuf::from(&free[1]);
            let manifest = restore_native_backup(&backup_dir, &target, overwrite)?;
            Ok(format_output(
                opts.json,
                json!({ "restored": target.display().to_string(), "manifest": manifest }),
                format!(
                    "restored backup {} to {} ({} artifacts)",
                    backup_dir.display(),
                    target.display(),
                    manifest.artifacts.len()
                ),
            ))
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown backup subcommand {other:?}"
        ))),
    }
}

fn execute_passthrough_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let mut policy = ContainmentPolicy::BestEffort;
    let mut free = Vec::new();
    for arg in args {
        match arg.as_str() {
            "--strict" => policy = ContainmentPolicy::StrictKernelContainment,
            "--best-effort" => policy = ContainmentPolicy::BestEffort,
            _ => free.push(arg.clone()),
        }
    }
    if free.len() < 2 {
        return Err(FsError::InvalidArgument(
            "usage: passthrough <HOST_ROOT> [--strict|--best-effort] <capabilities|stat|ls|read|write|link|punch-hole|xattr ...>".into(),
        ));
    }
    let root_path = PathBuf::from(&free[0]);
    let core = open_pool(
        StorageBackendKind::Memory,
        PoolOpenOptions {
            pool_id: PoolId(1),
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Volatile,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig::default(),
            l1_cache_bytes: 4 * 1024 * 1024,
        },
    )?;
    if opts.throttle_iops.is_some() || opts.throttle_bps.is_some() {
        core.throttle().set_pool_limit(Some(ThrottleConfig {
            total_iops: opts.throttle_iops,
            total_bps: opts.throttle_bps,
            mode: ThrottleMode::Reject,
            ..Default::default()
        }));
    }
    let pt = PassthroughProvider::open_with_core(
        PassthroughConfig {
            root_path,
            containment_policy: policy,
            xattr_limits: Default::default(),
        },
        &core,
    )?;
    let ws_id = WorkspaceId(1);
    let ws = core.open_workspace(
        ws_id,
        VolumeId(0),
        BranchId(0),
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        true,
    );
    let sess = core.new_session(SessionId(1), ws_id, "fs-cli-passthrough");
    let now = now_unix_ns();
    let sub: Vec<&str> = free[1..].iter().map(|s| s.as_str()).collect();
    match sub.as_slice() {
        ["capabilities"] => {
            let caps = pt.capabilities();
            let level = caps.containment_level;
            Ok(format_output(
                opts.json,
                json!({ "containment_level": level, "capabilities": caps }),
                format!("containment_level={:?} versioning={}", level, caps.supports_versioning),
            ))
        }
        ["stat", path] => {
            let st = pt.stat(&ws, &sess, path)?;
            Ok(format_output(
                opts.json,
                json!({ "stat": st }),
                format!("inode={} kind={:?} size={} nlink={}", st.id.0, st.kind, st.size, st.nlink),
            ))
        }
        ["ls", path] => {
            let page = pt.readdir(&ws, &sess, path, None, 1000)?;
            Ok(format_output(
                opts.json,
                json!({ "entries": page.entries }),
                page.entries
                    .iter()
                    .map(|e| format!("{}\t{}", e.inode_id.0, e.name))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ))
        }
        ["read", path] => {
            let data = pt.read_file(&ws, &sess, path)?;
            let text = String::from_utf8_lossy(&data).to_string();
            Ok(format_output(
                opts.json,
                json!({ "path": path, "size": data.len(), "content": text }),
                text,
            ))
        }
        ["write", path, text] => {
            pt.write_file(&ws, &sess, path, text.as_bytes(), now)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "bytes": text.len() }),
                format!("wrote {} bytes to {}", text.len(), path),
            ))
        }
        ["link", src, dst] => {
            pt.link(&ws, &sess, src, dst)?;
            Ok(format_output(
                opts.json,
                json!({ "existing": src, "new_path": dst }),
                format!("linked {} -> {}", dst, src),
            ))
        }
        ["punch-hole", path, offset_str, len_str] => {
            let offset = offset_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid punch-hole offset".into()))?;
            let len = len_str
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid punch-hole len".into()))?;
            pt.punch_hole(&ws, &sess, path, offset, len, now)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "offset": offset, "len": len }),
                format!("punched hole in {} at offset={} len={}", path, offset, len),
            ))
        }
        ["xattr", "get", path, name] => {
            let val = pt.getxattr(&ws, &sess, path, name)?;
            let text_val = String::from_utf8_lossy(&val).to_string();
            Ok(format_output(
                opts.json,
                json!({ "path": path, "name": name, "value_bytes": val, "value_utf8": text_val }),
                text_val,
            ))
        }
        ["xattr", "set", path, name, value] => {
            pt.setxattr(&ws, &sess, path, name, value.as_bytes(), XattrSetFlags::Default, now)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "name": name, "len": value.len() }),
                format!("set xattr {} on {} ({} bytes)", name, path, value.len()),
            ))
        }
        ["xattr", "list", path] => {
            let names = pt.listxattr(&ws, &sess, path)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "names": names }),
                names.join("\n"),
            ))
        }
        ["xattr", "rm", path, name] => {
            pt.removexattr(&ws, &sess, path, name, now)?;
            Ok(format_output(
                opts.json,
                json!({ "path": path, "removed": name }),
                format!("removed xattr {} on {}", name, path),
            ))
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown passthrough subcommand {other:?}"
        ))),
    }
}

const HELP_TEXT: &str = "\
fs-cli — HoopaFS Embedded Kernel CLI (daemon-free)
Global flags:
  --pool <PATH>              Pool directory or LiveImage file path
  --backend <KIND>           memory | pack | dual-region | redb-single | local-dir
  --meta <KIND>              memory | route-d | route-c
  --profile <NAME>           ephemeral | portable | durable | high-throughput
  --inline-threshold <BYTES> Inline threshold (redb-single max 16384)
  --vol <ID>                 Target volume ID (default: 1)
  --branch <NAME|ID>         Target branch name or ID (default: main)
  --json                     Emit JSON output
  --throttle-iops <N>        Total IOPS quota
  --throttle-bps <N>         Total bandwidth quota in bytes/sec
  --throttle-mode <MODE>     reject | throttle
  --throttle-deadline-ms <MS> Wait deadline for bounded throttle mode (default: 100)
Commands:
  pool init | pool info
  vol init <VOL_ID>
  branch list | branch create <NAME> <COMMIT_ID> | branch clone <NAME> <SNAP_ID> | branch rollback <COMMIT_ID>
  snap create <NAME> | snap list | snap delete <SNAP_ID>
  checkpoint info
  fs mkdir|write|read|stat|ls|rm|rmdir|mv|symlink|readlink|truncate|link|punch-hole|xattr ...
  passthrough <HOST_ROOT> [--strict|--best-effort] <capabilities|stat|ls|read|write|link|punch-hole|xattr ...>
  batch <JSON_FILE_OR_ARRAY>
  watch <FROM_SEQ>
  gc | compact <SEGMENT_ID> | scrub
  image export --scope <snapshot|branch|volume|pool|workspace|dir> [--id <ID>] [--src <DIR>] [--portability native|portable] [--strict-git] <OUT_PFS>
  image inspect <PFS> | image verify <PFS>
  image restore <--target-dir <DIR>|--to-pool> [--selector <SEL>] [--portability native|portable] [--strict-git] [--overwrite] <PFS>
  image mount [--selector <SEL>] <PFS> <ls|cat|stat> <PATH>
  backup create [--layout <route-d-pack|route-d-dir|route-c-pack|route-c-dir|dual-region|redb-single>] [--overwrite] <BACKUP_DIR>
  backup verify <BACKUP_DIR> | backup restore [--overwrite] <BACKUP_DIR> <TARGET_POOL_PATH>
  stage6 capabilities|fuse-passthrough-probe|external-mount|pool-open|export-pfs|mount-archive|mount-remote-pfs ...
  cluster status|health|gc ... | lease acquire|renew|revoke ... | shard map|assign ...
  sync bidirectional ... | auto-sync status|configure|trigger ...";
