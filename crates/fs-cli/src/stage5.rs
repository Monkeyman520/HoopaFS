use fs_core::{
    AuditSink, BranchId, CipherSuite, CommitId, EncryptionPolicy, EncryptionScope, FsError,
    FsResult, HoopaCore, KdfParams, MountKind, NoopAuditSink, SharedAuditSink, SharedKeyProvider,
    now_unix_ns,
};
use fs_crypto::{JsonlAuditSink, PassphraseKeyProvider};
use fs_platform::{DesktopMountManager, MountRequest, SandboxLauncher, SandboxPolicy, probe_sandbox_capabilities};
use fs_server::HttpSyncTransport;
use fs_storage::builder::open_pool_with_crypto;
use fs_storage::live_image::LiveImageCryptoConfig;
use fs_sync::{
    ConflictResolution, DeltaMode, FileSyncCheckpointStore, InMemorySyncCheckpointStore,
    LocalPoolSyncTransport, MergeEngine, SyncCheckpointStore, SyncEngine,
    SyncMode, SyncOptions, SyncTransport, compute_branch_diff, compute_commit_diff,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;

use crate::{CliGlobalOpts, build_storage_kind, open_cli_core, parse_profile, resolve_branch_and_ctx};

pub fn parse_cipher_flag(s: &str) -> FsResult<CipherSuite> {
    match s {
        "xchacha20" | "xchacha20-poly1305" => Ok(CipherSuite::XChaCha20Poly1305),
        "aes256gcm" | "aes-256-gcm" => Ok(CipherSuite::Aes256Gcm),
        other => Err(FsError::InvalidArgument(format!("unknown cipher {other:?}"))),
    }
}

pub fn make_passphrase_provider(
    pass: &str,
    _cipher: CipherSuite,
    fast_kdf: bool,
) -> SharedKeyProvider {
    let kdf = if fast_kdf {
        KdfParams::fast_for_tests()
    } else {
        KdfParams::default()
    };
    Arc::new(PassphraseKeyProvider::with_kdf(pass, kdf))
}

pub fn open_audit_sink(opts: &CliGlobalOpts) -> FsResult<Option<SharedAuditSink>> {
    match &opts.audit_log {
        Some(path) => Ok(Some(Arc::new(JsonlAuditSink::open(path, 1024)?))),
        None => Ok(None),
    }
}

pub fn open_cli_core_with_crypto(opts: &CliGlobalOpts) -> FsResult<HoopaCore> {
    let audit = open_audit_sink(opts)?;
    open_cli_core_with_crypto_and_audit(opts, audit)
}

pub fn open_cli_core_with_crypto_and_audit(
    opts: &CliGlobalOpts,
    audit: Option<SharedAuditSink>,
) -> FsResult<HoopaCore> {
    let (profile, durability) = parse_profile(&opts.profile)?;
    if opts.passphrase.is_none() && !profile.requires_full_encryption() {
        return open_cli_core(opts);
    }
    let kind = build_storage_kind(opts)?;
    let cipher = parse_cipher_flag(&opts.cipher)?;
    let kdf = if opts.kdf_fast {
        KdfParams::fast_for_tests()
    } else {
        KdfParams::default()
    };
    let policy = EncryptionPolicy {
        scope: EncryptionScope::FullEncryption,
        cipher,
        kdf,
        ..EncryptionPolicy::default()
    };
    let mut key_providers = Vec::new();
    if let Some(pass) = &opts.passphrase {
        key_providers.push(make_passphrase_provider(pass, cipher, opts.kdf_fast));
    }
    open_pool_with_crypto(
        kind,
        fs_storage::PoolOpenOptions {
            pool_id: fs_core::PoolId(1),
            profile,
            durability,
            reserves: fs_core::PoolReservesConfig::default(),
            layout: fs_core::LayoutConfig {
                inline_threshold: opts.inline_threshold,
                ..Default::default()
            },
            l1_cache_bytes: 16 * 1024 * 1024,
        },
        Some(LiveImageCryptoConfig {
            policy,
            key_providers,
            audit,
            nonce_recorder: None,
        }),
    )
}

fn format_out(json_mode: bool, val: Value, text: String) -> String {
    if json_mode {
        serde_json::to_string_pretty(&val).unwrap_or_else(|_| "{}".into())
    } else {
        text
    }
}

pub fn execute_audit_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let sub = args
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| FsError::InvalidArgument("usage: audit <verify|tail> <LOG_PATH>".into()))?;
    let log_path = args
        .get(1)
        .map(PathBuf::from)
        .or_else(|| opts.audit_log.clone())
        .ok_or_else(|| FsError::InvalidArgument("missing audit log path".into()))?;
    let sink = JsonlAuditSink::open(&log_path, 1024)?;
    match sub {
        "verify" => {
            sink.verify_chain()?;
            let count = sink.recent(1024)?.len();
            Ok(format_out(
                opts.json,
                json!({ "verified": true, "path": log_path, "recent_count": count }),
                format!("audit chain verified ({}, {} events)", log_path.display(), count),
            ))
        }
        "tail" => {
            let limit = args
                .get(2)
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(20);
            let events = sink.recent(limit)?;
            Ok(format_out(
                opts.json,
                json!({ "events": events }),
                events
                    .iter()
                    .map(|e| format!("[{}] {:?} {:?}: {}", e.seq, e.action, e.outcome, e.detail))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ))
        }
        other => Err(FsError::InvalidArgument(format!("unknown audit subcommand {other:?}"))),
    }
}

pub fn execute_diff_command(core: &HoopaCore, opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let rep = if args.first().map(|s| s.as_str()) == Some("--branch") {
        let b1 = args
            .get(1)
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| FsError::InvalidArgument("usage: diff --branch <B1> <B2>".into()))?;
        let b2 = args
            .get(2)
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| FsError::InvalidArgument("usage: diff --branch <B1> <B2>".into()))?;
        compute_branch_diff(
            core.meta().as_ref(),
            core.blob().as_ref(),
            BranchId(b1),
            BranchId(b2),
        )?
    } else if args.len() >= 2 {
        let c1 = args[0]
            .parse::<u64>()
            .map_err(|_| FsError::InvalidArgument("invalid base commit id".into()))?;
        let c2 = args[1]
            .parse::<u64>()
            .map_err(|_| FsError::InvalidArgument("invalid target commit id".into()))?;
        compute_commit_diff(
            core.meta().as_ref(),
            core.blob().as_ref(),
            CommitId(c1),
            CommitId(c2),
        )?
    } else {
        return Err(FsError::InvalidArgument(
            "usage: diff <BASE_COMMIT> <TARGET_COMMIT> | diff --branch <B1> <B2>".into(),
        ));
    };

    Ok(format_out(
        opts.json,
        json!({ "diff": rep }),
        format!("diff entries: {}", rep.entries.len()),
    ))
}

pub fn execute_merge_command(
    core: &HoopaCore,
    opts: &CliGlobalOpts,
    args: &[String],
    shared_audit: Option<SharedAuditSink>,
) -> FsResult<String> {
    let sub = args
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| FsError::InvalidArgument("missing merge subcommand".into()))?;
    let mut engine = MergeEngine::new(core.meta().clone(), core.blob().clone());
    if let Some(audit) = shared_audit {
        engine = engine.with_audit_sink(audit);
    }
    let now = now_unix_ns();
    let rest = &args[1..];
    match sub {
        "begin" => {
            let src = rest
                .first()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| FsError::InvalidArgument("usage: merge begin <SOURCE_COMMIT>".into()))?;
            let (ws, _) = resolve_branch_and_ctx(core, opts)?;
            let sess = engine.begin_merge(ws.branch_id, CommitId(src), now)?;
            Ok(format_out(
                opts.json,
                json!({ "session": sess }),
                format!(
                    "merge session={} status={:?} conflicts={}",
                    sess.session_id.0,
                    sess.status,
                    sess.conflicts.len()
                ),
            ))
        }
        "status" => {
            let sid = rest
                .first()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| FsError::InvalidArgument("usage: merge status <SESSION_ID>".into()))?;
            let sess = engine
                .get_session(fs_core::MergeSessionId(sid))?
                .ok_or(FsError::NotFound)?;
            Ok(format_out(
                opts.json,
                json!({ "session": sess }),
                format!(
                    "merge session={} status={:?} unresolved={}",
                    sid,
                    sess.status,
                    sess.conflicts.iter().filter(|c| !c.resolved).count()
                ),
            ))
        }
        "resolve" => {
            if rest.len() < 2 {
                return Err(FsError::InvalidArgument(
                    "usage: merge resolve <SESSION_ID> <PATH> [--driver <NAME>|--manual <TEXT>|--keep-deleted]".into(),
                ));
            }
            let sid = rest[0]
                .parse::<u64>()
                .map_err(|_| FsError::InvalidArgument("invalid session id".into()))?;
            let path = &rest[1];
            let mut resolution = ConflictResolution::Driver("three-way-text".into());
            let mut i = 2;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--ours" => resolution = ConflictResolution::Driver("ours".into()),
                    "--theirs" => resolution = ConflictResolution::Driver("theirs".into()),
                    "--keep-deleted" => resolution = ConflictResolution::KeepDeleted,
                    "--driver" => {
                        i += 1;
                        let drv = rest
                            .get(i)
                            .ok_or_else(|| FsError::InvalidArgument("missing --driver value".into()))?;
                        resolution = ConflictResolution::Driver(drv.clone());
                    }
                    "--manual" => {
                        i += 1;
                        let txt = rest
                            .get(i)
                            .ok_or_else(|| FsError::InvalidArgument("missing --manual value".into()))?;
                        resolution = ConflictResolution::ManualBytes(txt.as_bytes().to_vec());
                    }
                    other => {
                        return Err(FsError::InvalidArgument(format!("unknown merge resolve flag {other:?}")));
                    }
                }
                i += 1;
            }
            let sess = engine.resolve_conflict(fs_core::MergeSessionId(sid), path, resolution)?;
            Ok(format_out(
                opts.json,
                json!({ "session": sess }),
                format!("resolved {} in merge session={}", path, sid),
            ))
        }
        "commit" => {
            let sid = rest
                .first()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| FsError::InvalidArgument("usage: merge commit <SESSION_ID>".into()))?;
            let msg = rest.get(1).cloned();
            let node = engine.commit_merge(fs_core::MergeSessionId(sid), msg, now)?;
            Ok(format_out(
                opts.json,
                json!({ "commit": node }),
                format!("committed merge session={} as commit={}", sid, node.id.0),
            ))
        }
        "abort" => {
            let sid = rest
                .first()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| FsError::InvalidArgument("usage: merge abort <SESSION_ID>".into()))?;
            let sess = engine.abort_merge(fs_core::MergeSessionId(sid), now)?;
            Ok(format_out(
                opts.json,
                json!({ "session": sess }),
                format!("aborted merge session={}", sid),
            ))
        }
        other => Err(FsError::InvalidArgument(format!("unknown merge subcommand {other:?}"))),
    }
}

pub fn execute_sync_command(
    core: &HoopaCore,
    opts: &CliGlobalOpts,
    args: &[String],
    shared_audit: Option<SharedAuditSink>,
) -> FsResult<String> {
    let sub = args
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| FsError::InvalidArgument("usage: sync push ...".into()))?;
    if sub != "push" {
        return Err(FsError::InvalidArgument(format!("unknown sync subcommand {sub:?}")));
    }
    let rest = &args[1..];
    let mut target_pool: Option<PathBuf> = None;
    let mut target_backend = "pack".to_string();
    let mut target_meta = "route-d".to_string();
    let mut target_url: Option<String> = None;
    let mut token: Option<String> = None;
    let mut target_branch_id: Option<u64> = None;
    let mut mode = SyncMode::Auto;
    let mut delta_mode = DeltaMode::None;
    let mut rate_limit: Option<u64> = None;
    let mut concurrency = 4usize;
    let mut checkpoint_dir: Option<PathBuf> = None;
    let mut resume = false;
    let mut anchor_label: Option<String> = None;
    let mut sync_id = format!("cli-sync-{}", now_unix_ns());

    let mut i = 0;
    while i < rest.len() {
        match rest[i].as_str() {
            "--target-pool" => {
                i += 1;
                target_pool = Some(PathBuf::from(
                    rest.get(i).ok_or_else(|| FsError::InvalidArgument("missing --target-pool".into()))?,
                ));
            }
            "--target-backend" => {
                i += 1;
                target_backend = rest
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --target-backend".into()))?
                    .clone();
            }
            "--target-meta" => {
                i += 1;
                target_meta = rest
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --target-meta".into()))?
                    .clone();
            }
            "--target-url" => {
                i += 1;
                target_url = Some(
                    rest.get(i)
                        .ok_or_else(|| FsError::InvalidArgument("missing --target-url".into()))?
                        .clone(),
                );
            }
            "--token" => {
                i += 1;
                token = Some(
                    rest.get(i)
                        .ok_or_else(|| FsError::InvalidArgument("missing --token".into()))?
                        .clone(),
                );
            }
            "--target-branch" => {
                i += 1;
                let v = rest
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --target-branch".into()))?;
                target_branch_id = Some(
                    v.parse::<u64>()
                        .map_err(|_| FsError::InvalidArgument("invalid --target-branch".into()))?,
                );
            }
            "--full" => mode = SyncMode::Full,
            "--incremental" => mode = SyncMode::Incremental,
            "--delta" => {
                i += 1;
                delta_mode = match rest
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --delta".into()))?
                    .as_str()
                {
                    "none" => DeltaMode::None,
                    "fastcdc" => DeltaMode::FastCdc,
                    "rsync" => DeltaMode::Rsync,
                    other => return Err(FsError::InvalidArgument(format!("unknown --delta {other:?}"))),
                };
            }
            "--rate-limit" => {
                i += 1;
                let v = rest
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --rate-limit".into()))?;
                rate_limit = Some(
                    v.parse::<u64>()
                        .map_err(|_| FsError::InvalidArgument("invalid --rate-limit".into()))?,
                );
            }
            "--concurrency" => {
                i += 1;
                let v = rest
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --concurrency".into()))?;
                concurrency = v
                    .parse::<usize>()
                    .map_err(|_| FsError::InvalidArgument("invalid --concurrency".into()))?;
            }
            "--checkpoint-dir" => {
                i += 1;
                checkpoint_dir = Some(PathBuf::from(
                    rest.get(i)
                        .ok_or_else(|| FsError::InvalidArgument("missing --checkpoint-dir".into()))?,
                ));
            }
            "--sync-id" => {
                i += 1;
                sync_id = rest
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --sync-id".into()))?
                    .clone();
            }
            "--resume" => resume = true,
            "--anchor" => {
                i += 1;
                anchor_label = Some(
                    rest.get(i)
                        .ok_or_else(|| FsError::InvalidArgument("missing --anchor".into()))?
                        .clone(),
                );
            }
            other => return Err(FsError::InvalidArgument(format!("unknown sync flag {other:?}"))),
        }
        i += 1;
    }

    let (ws, _) = resolve_branch_and_ctx(core, opts)?;
    let cp_store: Arc<dyn SyncCheckpointStore> = match checkpoint_dir {
        Some(dir) => Arc::new(FileSyncCheckpointStore::open_dir(dir)?),
        None => Arc::new(InMemorySyncCheckpointStore::new()),
    };
    let mut resolved_tbranch = target_branch_id.map(BranchId);
    let transport: Arc<dyn SyncTransport> = if let Some(url) = target_url {
        let tok = token.ok_or_else(|| {
            FsError::InvalidArgument("--token required with --target-url".into())
        })?;
        Arc::new(HttpSyncTransport::new(url, tok)?)
    } else if let Some(tpool) = target_pool {
        let mut topts = opts.clone();
        topts.pool_path = tpool;
        topts.backend = target_backend;
        topts.meta = target_meta;
        topts.profile = "durable".to_string();
        topts.passphrase = None;
        let tcore = open_cli_core_with_crypto(&topts)?;
        if resolved_tbranch.is_none() {
            let (tws, _) = resolve_branch_and_ctx(&tcore, &topts)?;
            resolved_tbranch = Some(tws.branch_id);
        }
        Arc::new(LocalPoolSyncTransport::new(
            tcore.meta().clone(),
            tcore.blob().clone(),
        ))
    } else {
        return Err(FsError::InvalidArgument(
            "specify --target-pool <PATH> or --target-url <HTTP_URL>".into(),
        ));
    };

    let tbranch = resolved_tbranch.unwrap_or(ws.branch_id);
    let mut engine = SyncEngine::new(core.meta().clone(), core.blob().clone())
        .with_checkpoint_store(cp_store);
    if let Some(ref audit) = shared_audit {
        engine = engine.with_audit_sink(audit.clone());
    }
    let sync_opts = SyncOptions {
        sync_id,
        mode,
        delta_mode,
        max_bytes_per_sec: rate_limit,
        max_concurrency: concurrency,
        anchor_label,
        resume,
        audit: shared_audit,
        ..SyncOptions::default()
    };
    let receipt = engine.sync_branch(ws.branch_id, transport.as_ref(), tbranch, sync_opts, now_unix_ns())?;
    Ok(format_out(
        opts.json,
        json!({ "receipt": receipt }),
        format!(
            "synced commit={} blobs={} delta_bytes_saved={} mode={:?}",
            receipt.published_target_head.0,
            receipt.blobs_transferred,
            receipt.bytes_saved,
            receipt.mode_used
        ),
    ))
}

pub fn execute_mount_command(
    core: &HoopaCore,
    opts: &CliGlobalOpts,
    args: &[String],
    shared_audit: Option<SharedAuditSink>,
) -> FsResult<String> {
    let sub = args
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| FsError::InvalidArgument("usage: mount <capabilities|winfsp|nfs|macfuse> ...".into()))?;
    let mgr = match shared_audit {
        Some(a) => DesktopMountManager::with_audit_sink(a),
        None => DesktopMountManager::new(),
    };
    if sub == "capabilities" {
        let caps = mgr.probe_all();
        return Ok(format_out(
            opts.json,
            json!({ "capabilities": caps }),
            caps.iter()
                .map(|c| format!("{:?}: supported={} ({:?})", c.kind, c.supported, c.reason))
                .collect::<Vec<_>>()
                .join("\n"),
        ));
    }
    let kind = match sub {
        "winfsp" => MountKind::WinFsp,
        "nfs" => MountKind::NfsV3Loopback,
        "macfuse" => MountKind::MacFuse,
        "fuse" => MountKind::LinuxFuse,
        other => return Err(FsError::InvalidArgument(format!("unknown mount kind {other:?}"))),
    };
    let target = args
        .get(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/hoopafs"));
    let (ws, sess) = resolve_branch_and_ctx(core, opts)?;
    let mut mreq = MountRequest::new(target);
    mreq.nfs_port = args.get(2).and_then(|s| s.parse::<u16>().ok()).unwrap_or(0);
    let arc_core = Arc::new(open_cli_core_with_crypto(opts)?);
    let desc = mgr.mount(kind, arc_core.clone(), arc_core.fs().clone(), ws, sess, mreq)?;
    Ok(format_out(
        opts.json,
        json!({ "mount": desc }),
        format!("mounted {} ({:?}) at {}", desc.mount_id, desc.kind, desc.target.display()),
    ))
}

pub fn execute_sandbox_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let sub = args
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| FsError::InvalidArgument("usage: sandbox <probe|run> ...".into()))?;
    match sub {
        "probe" => {
            let caps = probe_sandbox_capabilities();
            Ok(format_out(
                opts.json,
                json!({ "capabilities": caps }),
                format!("platform={} diagnostics={:?}", caps.platform, caps.diagnostics),
            ))
        }
        "run" => {
            let mut policy = SandboxPolicy::default();
            let mut cmd: Vec<String> = Vec::new();
            let mut i = 1;
            let mut after_dash = false;
            while i < args.len() {
                if after_dash {
                    cmd.push(args[i].clone());
                } else {
                    match args[i].as_str() {
                        "--" => after_dash = true,
                        "--ro" => {
                            i += 1;
                            if let Some(p) = args.get(i) {
                                policy.allowed_ro_paths.push(PathBuf::from(p));
                            }
                        }
                        "--rw" => {
                            i += 1;
                            if let Some(p) = args.get(i) {
                                policy.allowed_rw_paths.push(PathBuf::from(p));
                            }
                        }
                        other => cmd.push(other.to_string()),
                    }
                }
                i += 1;
            }
            if cmd.is_empty() {
                return Err(FsError::InvalidArgument("missing command for sandbox run".into()));
            }
            let arg_refs: Vec<&str> = cmd[1..].iter().map(|s| s.as_str()).collect();
            let audit = open_audit_sink(opts)?;
            let noop = NoopAuditSink;
            let sink_ref: &dyn AuditSink = audit.as_deref().unwrap_or(&noop);
            let out = SandboxLauncher::run_command_with_audit(
                &policy,
                &cmd[0],
                &arg_refs,
                sink_ref,
            )?;
            let stdout_str = String::from_utf8_lossy(&out.stdout).into_owned();
            Ok(format_out(
                opts.json,
                json!({
                    "exit_code": out.exit_code,
                    "stdout": stdout_str,
                    "stderr": String::from_utf8_lossy(&out.stderr),
                }),
                stdout_str,
            ))
        }
        other => Err(FsError::InvalidArgument(format!("unknown sandbox subcommand {other:?}"))),
    }
}
