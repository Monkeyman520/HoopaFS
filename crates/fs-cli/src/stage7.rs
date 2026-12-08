use fs_core::{
    AutoSyncPolicy, AutoSyncTrigger, BranchId, ConflictPolicy, FsError, FsResult, HoopaCore,
    ROOT_INODE_ID, SharedAuditSink, VolumeId, now_unix_ns,
};
use fs_server::HttpSyncTransport;
use fs_sync::{
    BidirectionalSyncEngine, BidirectionalSyncOptions,
    LocalPoolSyncTransport, SyncOptions,
};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use crate::CliGlobalOpts;

#[derive(Debug, Default)]
struct Stage7HttpOpts {
    endpoint: String,
    token: String,
    remaining: Vec<String>,
}

fn parse_http_opts(args: &[String]) -> FsResult<Stage7HttpOpts> {
    let mut out = Stage7HttpOpts {
        endpoint: "http://127.0.0.1:8080".to_string(),
        token: "hoopa_admin_dev_token".to_string(),
        remaining: Vec::new(),
    };
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--endpoint" => {
                i += 1;
                out.endpoint = args
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --endpoint value".into()))?
                    .clone();
            }
            "--token" => {
                i += 1;
                out.token = args
                    .get(i)
                    .ok_or_else(|| FsError::InvalidArgument("missing --token value".into()))?
                    .clone();
            }
            other => out.remaining.push(other.to_string()),
        }
        i += 1;
    }
    Ok(out)
}

fn format_out(json_mode: bool, val: &Value, text: String) -> String {
    if json_mode {
        serde_json::to_string_pretty(val).unwrap_or_else(|_| "{}".into())
    } else {
        text
    }
}

fn parse_conflict_policy(s: &str) -> FsResult<ConflictPolicy> {
    match s {
        "fail-and-stage" | "fail_and_stage" => Ok(ConflictPolicy::FailAndStage),
        "auto-merge-or-stage" | "auto_merge_or_stage" => Ok(ConflictPolicy::AutoMergeOrStage),
        "ours" | "ours-wins" | "ours_wins" => Ok(ConflictPolicy::OursWins),
        "theirs" | "theirs-wins" | "theirs_wins" => Ok(ConflictPolicy::TheirsWins),
        "duplicate" | "duplicate-conflict-copy" | "duplicate_conflict_copy" => {
            Ok(ConflictPolicy::DuplicateConflictCopy)
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown --conflict-policy {other:?}"
        ))),
    }
}

fn http_json(
    method: &str,
    base_url: &str,
    path: &str,
    token: &str,
    body: Option<&Value>,
) -> FsResult<Value> {
    let trimmed = base_url.trim_end_matches('/');
    let hp = trimmed
        .strip_prefix("http://")
        .ok_or_else(|| FsError::InvalidArgument(format!("expected http:// URL, got {base_url}")))?;
    let mut stream =
        TcpStream::connect(hp).map_err(|e| FsError::Io(format!("connect {hp}: {e}")))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

    let payload = match body {
        Some(v) => serde_json::to_vec(v).map_err(|e| FsError::Io(e.to_string()))?,
        None => Vec::new(),
    };
    let head = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {hp}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            payload.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {hp}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
        )
    };
    stream
        .write_all(head.as_bytes())
        .and_then(|_| stream.write_all(&payload))
        .map_err(|e| FsError::Io(format!("write {hp}: {e}")))?;

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| FsError::Io(format!("read {hp}: {e}")))?;
    let marker = b"\r\n\r\n";
    let pos = raw
        .windows(4)
        .position(|w| w == marker)
        .ok_or_else(|| FsError::Io("malformed HTTP response".into()))?;
    let header_str = std::str::from_utf8(&raw[..pos]).unwrap_or("");
    let status: u16 = header_str
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse().ok())
        .unwrap_or(500);
    let body_bytes = decode_chunked_if_needed(header_str, &raw[pos + 4..])?;
    let val: Value = serde_json::from_slice(&body_bytes)
        .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&body_bytes).to_string() }));
    if status >= 400 {
        let code = val.get("code").and_then(|v| v.as_str()).unwrap_or("EIO");
        let msg = val
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("http error");
        return Err(match code {
            "EFENCED" | "ESTALE" => FsError::StaleEpoch,
            "EACCES" => FsError::PermissionDenied(msg.to_string()),
            "EXDEV" => FsError::CrossShardNotSupported(msg.to_string()),
            "ENOTSUP" => FsError::NotSupported,
            "EINVAL" => FsError::InvalidArgument(msg.to_string()),
            _ => FsError::Io(format!("HTTP {status} ({code}): {msg}")),
        });
    }
    Ok(val)
}

fn decode_chunked_if_needed(headers: &str, body: &[u8]) -> FsResult<Vec<u8>> {
    let is_chunked = headers
        .lines()
        .any(|l| l.to_ascii_lowercase().contains("transfer-encoding: chunked"));
    if !is_chunked {
        return Ok(body.to_vec());
    }
    let mut out = Vec::new();
    let mut rest = body;
    loop {
        let Some(crlf) = rest.windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let len_str = std::str::from_utf8(&rest[..crlf])
            .unwrap_or("0")
            .split(';')
            .next()
            .unwrap_or("0")
            .trim();
        let sz = usize::from_str_radix(len_str, 16).unwrap_or(0);
        rest = &rest[crlf + 2..];
        if sz == 0 || rest.len() < sz {
            break;
        }
        out.extend_from_slice(&rest[..sz]);
        rest = if rest.len() >= sz + 2 {
            &rest[sz + 2..]
        } else {
            &[]
        };
    }
    Ok(out)
}

pub fn execute_cluster_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let parsed = parse_http_opts(args)?;
    let sub = parsed.remaining.first().map(|s| s.as_str()).unwrap_or("status");
    match sub {
        "status" => {
            let v = http_json("GET", &parsed.endpoint, "/v1/cluster/status", &parsed.token, None)?;
            Ok(format_out(
                opts.json,
                &v,
                format!(
                    "cluster_enabled={} node_id={}",
                    v.get("cluster_enabled").and_then(|x| x.as_bool()).unwrap_or(false),
                    v.get("node_id").and_then(|x| x.as_u64()).unwrap_or(0),
                ),
            ))
        }
        "health" => {
            let v = http_json("GET", &parsed.endpoint, "/v1/admin/health", &parsed.token, None)?;
            Ok(format_out(opts.json, &v, format!("health={v}")))
        }
        "gc" => {
            let rest = &parsed.remaining[1..];
            let mut lease_id: Option<u64> = None;
            let mut fencing_token: Option<u64> = None;
            let mut min_token: Option<u64> = None;
            let mut pins: Vec<u64> = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--lease-id" => {
                        i += 1;
                        lease_id = rest.get(i).and_then(|s| s.parse().ok());
                    }
                    "--fencing-token" => {
                        i += 1;
                        fencing_token = rest.get(i).and_then(|s| s.parse().ok());
                    }
                    "--min-token" => {
                        i += 1;
                        min_token = rest.get(i).and_then(|s| s.parse().ok());
                    }
                    "--pin-blob" => {
                        i += 1;
                        if let Some(p) = rest.get(i).and_then(|s| s.parse().ok()) {
                            pins.push(p);
                        }
                    }
                    _ => {}
                }
                i += 1;
            }
            let lid = lease_id.ok_or_else(|| FsError::InvalidArgument("missing --lease-id".into()))?;
            let tok = fencing_token
                .ok_or_else(|| FsError::InvalidArgument("missing --fencing-token".into()))?;
            let v = http_json(
                "POST",
                &parsed.endpoint,
                "/v1/cluster/gc/collect",
                &parsed.token,
                Some(&json!({
                    "lease_id": lid,
                    "fencing_token": tok,
                    "pinned_blobs": pins,
                    "min_fencing_token": min_token,
                })),
            )?;
            Ok(format_out(opts.json, &v, format!("gc={v}")))
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown cluster subcommand {other:?}"
        ))),
    }
}

pub fn execute_lease_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let parsed = parse_http_opts(args)?;
    let sub = parsed.remaining.first().map(|s| s.as_str()).unwrap_or("acquire");
    let rest = if parsed.remaining.is_empty() {
        &[]
    } else {
        &parsed.remaining[1..]
    };
    let mut branch_id: u64 = opts.branch.parse().unwrap_or(1);
    let mut lease_id: Option<u64> = None;
    let mut fencing_token: Option<u64> = None;
    let mut holder_node_id: Option<u64> = None;
    let mut ttl_ms: Option<u64> = None;
    let mut shard_id: Option<u64> = None;
    let mut i = 0;
    while i < rest.len() {
        match rest[i].as_str() {
            "--branch" => {
                i += 1;
                if let Some(v) = rest.get(i).and_then(|s| s.parse().ok()) {
                    branch_id = v;
                }
            }
            "--lease-id" => {
                i += 1;
                lease_id = rest.get(i).and_then(|s| s.parse().ok());
            }
            "--fencing-token" => {
                i += 1;
                fencing_token = rest.get(i).and_then(|s| s.parse().ok());
            }
            "--holder" => {
                i += 1;
                holder_node_id = rest.get(i).and_then(|s| s.parse().ok());
            }
            "--ttl-ms" => {
                i += 1;
                ttl_ms = rest.get(i).and_then(|s| s.parse().ok());
            }
            "--shard" => {
                i += 1;
                shard_id = rest.get(i).and_then(|s| s.parse().ok());
            }
            _ => {}
        }
        i += 1;
    }

    match sub {
        "acquire" => {
            let v = http_json(
                "POST",
                &parsed.endpoint,
                "/v1/cluster/leases/acquire",
                &parsed.token,
                Some(&json!({
                    "branch_id": branch_id,
                    "holder_node_id": holder_node_id,
                    "ttl_ms": ttl_ms,
                    "shard_id": shard_id,
                })),
            )?;
            Ok(format_out(opts.json, &v, format!("lease acquired: {v}")))
        }
        "renew" => {
            let lid = lease_id.ok_or_else(|| FsError::InvalidArgument("missing --lease-id".into()))?;
            let tok = fencing_token
                .ok_or_else(|| FsError::InvalidArgument("missing --fencing-token".into()))?;
            let v = http_json(
                "POST",
                &parsed.endpoint,
                "/v1/cluster/leases/renew",
                &parsed.token,
                Some(&json!({
                    "branch_id": branch_id,
                    "lease_id": lid,
                    "fencing_token": tok,
                    "holder_node_id": holder_node_id,
                    "ttl_ms": ttl_ms,
                    "shard_id": shard_id,
                })),
            )?;
            Ok(format_out(opts.json, &v, format!("lease renewed: {v}")))
        }
        "revoke" => {
            let lid = lease_id.ok_or_else(|| FsError::InvalidArgument("missing --lease-id".into()))?;
            let tok = fencing_token
                .ok_or_else(|| FsError::InvalidArgument("missing --fencing-token".into()))?;
            let v = http_json(
                "POST",
                &parsed.endpoint,
                "/v1/cluster/leases/revoke",
                &parsed.token,
                Some(&json!({
                    "branch_id": branch_id,
                    "lease_id": lid,
                    "fencing_token": tok,
                    "shard_id": shard_id,
                })),
            )?;
            Ok(format_out(opts.json, &v, format!("lease revoked: {v}")))
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown lease subcommand {other:?}"
        ))),
    }
}

pub fn execute_shard_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let parsed = parse_http_opts(args)?;
    let sub = parsed.remaining.first().map(|s| s.as_str()).unwrap_or("map");
    let rest = if parsed.remaining.is_empty() {
        &[]
    } else {
        &parsed.remaining[1..]
    };
    match sub {
        "map" => {
            let v = http_json("GET", &parsed.endpoint, "/v1/cluster/shards", &parsed.token, None)?;
            Ok(format_out(opts.json, &v, format!("shard_map={v}")))
        }
        "assign" => {
            let mut volume_id: Option<u64> = None;
            let mut shard_id: Option<u64> = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--volume" => {
                        i += 1;
                        volume_id = rest.get(i).and_then(|s| s.parse().ok());
                    }
                    "--shard" => {
                        i += 1;
                        shard_id = rest.get(i).and_then(|s| s.parse().ok());
                    }
                    _ => {}
                }
                i += 1;
            }
            let vid = volume_id.ok_or_else(|| FsError::InvalidArgument("missing --volume".into()))?;
            let sid = shard_id.ok_or_else(|| FsError::InvalidArgument("missing --shard".into()))?;
            let v = http_json(
                "POST",
                &parsed.endpoint,
                "/v1/cluster/shards/assign",
                &parsed.token,
                Some(&json!({ "volume_id": vid, "shard_id": sid })),
            )?;
            Ok(format_out(opts.json, &v, format!("assigned shard: {v}")))
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown shard subcommand {other:?}"
        ))),
    }
}

pub fn execute_auto_sync_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let parsed = parse_http_opts(args)?;
    let sub = parsed.remaining.first().map(|s| s.as_str()).unwrap_or("status");
    let rest = if parsed.remaining.is_empty() {
        &[]
    } else {
        &parsed.remaining[1..]
    };
    match sub {
        "status" => {
            let v = http_json("GET", &parsed.endpoint, "/v1/sync/auto/status", &parsed.token, None)?;
            Ok(format_out(opts.json, &v, format!("auto_sync={v}")))
        }
        "trigger" => {
            let v = http_json(
                "POST",
                &parsed.endpoint,
                "/v1/sync/auto/trigger",
                &parsed.token,
                Some(&json!({})),
            )?;
            Ok(format_out(opts.json, &v, format!("triggered={v}")))
        }
        "configure" => {
            let mut local_branch: u64 = opts.branch.parse().unwrap_or(1);
            let mut remote_branch: Option<u64> = None;
            let mut remote_url: Option<String> = None;
            let mut remote_bearer: Option<String> = None;
            let mut conflict_policy = ConflictPolicy::FailAndStage;
            let mut interval_ms: u64 = 1000;
            let mut device_id: Option<String> = None;
            let mut start_bg = false;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--local-branch" => {
                        i += 1;
                        if let Some(b) = rest.get(i).and_then(|s| s.parse().ok()) {
                            local_branch = b;
                        }
                    }
                    "--remote-branch" => {
                        i += 1;
                        remote_branch = rest.get(i).and_then(|s| s.parse().ok());
                    }
                    "--remote-url" => {
                        i += 1;
                        remote_url = rest.get(i).cloned();
                    }
                    "--remote-bearer" => {
                        i += 1;
                        remote_bearer = rest.get(i).cloned();
                    }
                    "--conflict-policy" => {
                        i += 1;
                        if let Some(s) = rest.get(i) {
                            conflict_policy = parse_conflict_policy(s)?;
                        }
                    }
                    "--interval-ms" => {
                        i += 1;
                        if let Some(ms) = rest.get(i).and_then(|s| s.parse().ok()) {
                            interval_ms = ms;
                        }
                    }
                    "--device-id" => {
                        i += 1;
                        device_id = rest.get(i).cloned();
                    }
                    "--start-background" => start_bg = true,
                    _ => {}
                }
                i += 1;
            }
            let rb = remote_branch
                .ok_or_else(|| FsError::InvalidArgument("missing --remote-branch".into()))?;
            let policy = AutoSyncPolicy {
                trigger: AutoSyncTrigger::Interval { interval_ms },
                conflict_policy,
                ..Default::default()
            };
            let v = http_json(
                "POST",
                &parsed.endpoint,
                "/v1/sync/auto/configure",
                &parsed.token,
                Some(&json!({
                    "local_branch": local_branch,
                    "remote_branch": rb,
                    "remote_url": remote_url,
                    "remote_bearer": remote_bearer,
                    "policy": policy,
                    "device_id": device_id,
                    "start_background": start_bg,
                })),
            )?;
            Ok(format_out(opts.json, &v, format!("configured={v}")))
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown auto-sync subcommand {other:?}"
        ))),
    }
}

pub fn execute_sync_bidirectional_http(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let parsed = parse_http_opts(args)?;
    let mut local_branch: u64 = opts.branch.parse().unwrap_or(1);
    let mut remote_branch: Option<u64> = None;
    let mut remote_url: Option<String> = None;
    let mut remote_bearer: Option<String> = None;
    let mut conflict_policy = ConflictPolicy::FailAndStage;
    let mut device_id: Option<String> = None;
    let mut sync_id: Option<String> = None;
    let mut i = 0;
    while i < parsed.remaining.len() {
        match parsed.remaining[i].as_str() {
            "--local-branch" => {
                i += 1;
                if let Some(v) = parsed.remaining.get(i).and_then(|s| s.parse().ok()) {
                    local_branch = v;
                }
            }
            "--remote-branch" => {
                i += 1;
                remote_branch = parsed.remaining.get(i).and_then(|s| s.parse().ok());
            }
            "--remote-url" => {
                i += 1;
                remote_url = parsed.remaining.get(i).cloned();
            }
            "--remote-bearer" => {
                i += 1;
                remote_bearer = parsed.remaining.get(i).cloned();
            }
            "--conflict-policy" => {
                i += 1;
                if let Some(s) = parsed.remaining.get(i) {
                    conflict_policy = parse_conflict_policy(s)?;
                }
            }
            "--device-id" => {
                i += 1;
                device_id = parsed.remaining.get(i).cloned();
            }
            "--sync-id" => {
                i += 1;
                sync_id = parsed.remaining.get(i).cloned();
            }
            _ => {}
        }
        i += 1;
    }
    let rb = remote_branch
        .ok_or_else(|| FsError::InvalidArgument("missing --remote-branch".into()))?;
    let v = http_json(
        "POST",
        &parsed.endpoint,
        "/v1/sync/bidirectional",
        &parsed.token,
        Some(&json!({
            "local_branch": local_branch,
            "remote_branch": rb,
            "remote_url": remote_url,
            "remote_bearer": remote_bearer,
            "conflict_policy": conflict_policy,
            "device_id": device_id,
            "sync_id": sync_id,
        })),
    )?;
    Ok(format_out(opts.json, &v, format!("bidirectional_sync={v}")))
}

pub fn execute_sync_bidirectional_local(
    core: &HoopaCore,
    opts: &CliGlobalOpts,
    args: &[String],
    shared_audit: Option<SharedAuditSink>,
) -> FsResult<String> {
    let mut local_branch = None;
    let mut remote_branch = None;
    let mut remote_url: Option<String> = None;
    let mut remote_bearer: Option<String> = None;
    let mut conflict_policy = ConflictPolicy::FailAndStage;
    let mut device_id = "cli-local".to_string();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--local-branch" => {
                i += 1;
                local_branch = args.get(i).and_then(|s| s.parse::<u64>().ok()).map(BranchId);
            }
            "--remote-branch" => {
                i += 1;
                remote_branch = args.get(i).and_then(|s| s.parse::<u64>().ok()).map(BranchId);
            }
            "--remote-url" => {
                i += 1;
                remote_url = args.get(i).cloned();
            }
            "--remote-bearer" => {
                i += 1;
                remote_bearer = args.get(i).cloned();
            }
            "--conflict-policy" => {
                i += 1;
                if let Some(s) = args.get(i) {
                    conflict_policy = parse_conflict_policy(s)?;
                }
            }
            "--device-id" => {
                i += 1;
                if let Some(d) = args.get(i) {
                    device_id = d.clone();
                }
            }
            _ => {}
        }
        i += 1;
    }

    let vol = VolumeId(opts.vol_id);
    let lb = match local_branch {
        Some(b) => b,
        None => core
            .meta()
            .list_branches(vol)?
            .into_iter()
            .find(|b| b.name == opts.branch || b.id.0.to_string() == opts.branch)
            .ok_or(FsError::NotFound)?
            .id,
    };
    let rb = remote_branch
        .ok_or_else(|| FsError::InvalidArgument("missing --remote-branch".into()))?;
    let mut bopts = BidirectionalSyncOptions::default();
    bopts.conflict_policy = conflict_policy;
    bopts.device_id = device_id;
    bopts.inline_threshold = opts.inline_threshold;
    bopts.sync_options = SyncOptions {
        sync_id: format!("cli-bidir-{}", now_unix_ns()),
        ..Default::default()
    };
    let mut eng = BidirectionalSyncEngine::new(core.meta().clone(), core.blob().clone());
    if let Some(a) = shared_audit {
        eng = eng.with_audit_sink(a);
    }
    let now = now_unix_ns();
    let outcome = if let Some(url) = remote_url {
        let tr = HttpSyncTransport::new(url, remote_bearer.unwrap_or_default())?;
        eng.sync_bidirectional(lb, &tr, rb, bopts, now)?
    } else {
        let _ = ROOT_INODE_ID;
        let tr = LocalPoolSyncTransport::new(core.meta().clone(), core.blob().clone());
        eng.sync_bidirectional(lb, &tr, rb, bopts, now)?
    };
    let val = serde_json::to_value(&outcome).map_err(|e| FsError::Io(e.to_string()))?;
    Ok(format_out(opts.json, &val, format!("bidirectional_sync={val}")))
}
