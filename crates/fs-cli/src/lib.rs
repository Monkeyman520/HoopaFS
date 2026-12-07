use fs_core::{
    BatchOp, BranchId, CapabilitySet, CommitId, DurabilityMode, FilesystemProfile, FsError,
    FsResult, HoopaCore, INLINE_THRESHOLD_DEFAULT, LayoutConfig,
    PACK_SEGMENT_SIZE_DEFAULT, PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig,
    ROOT_INODE_ID, Session, SessionId, SnapshotId, VolumeId, Workspace, WorkspaceId, now_unix_ns,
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
        }
    }
}

fn parse_profile(s: &str) -> FsResult<(FilesystemProfile, DurabilityMode)> {
    match s {
        "ephemeral" => Ok((FilesystemProfile::EphemeralAgent, DurabilityMode::Volatile)),
        "portable" => Ok((FilesystemProfile::PortableWorkspace, DurabilityMode::Durable)),
        "durable" => Ok((FilesystemProfile::DurableStorage, DurabilityMode::Durable)),
        "high-throughput" => Ok((FilesystemProfile::HighThroughputData, DurabilityMode::Writeback)),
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
    open_pool(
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
    )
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
    let core = open_cli_core(opts)?;
    let now = now_unix_ns();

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
            core.fs().link(&ws, &sess, src, dst)?;
            unreachable!()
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
Commands:
  pool init | pool info
  vol init <VOL_ID>
  branch list | branch create <NAME> <COMMIT_ID> | branch clone <NAME> <SNAP_ID> | branch rollback <COMMIT_ID>
  snap create <NAME> | snap list | snap delete <SNAP_ID>
  checkpoint info
  fs mkdir|write|read|stat|ls|rm|rmdir|mv|symlink|readlink|truncate|link ...
  batch <JSON_FILE_OR_ARRAY>
  watch <FROM_SEQ>
  gc | compact <SEGMENT_ID> | scrub";
