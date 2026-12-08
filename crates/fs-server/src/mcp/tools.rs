use fs_core::{
    ConflictPolicy, FencingToken, LeaseId, NodeId,
    BatchOp, BranchId, CapabilitySet, ChangeFeedFilter, ChangeSummary, CheckpointId, CommitId,
    FsError, FsResult, MergeSessionId, OverlayCopyUpMode, PortabilityProfile, QuotaConfig,
    RequiredCap, VolumeId, Workspace, XattrSetFlags, now_unix_ns,
};
use fs_cluster::{ClusterHandler, ClusterRpcRequest, ClusterRpcResponse};
use fs_sync::{BidirectionalSyncEngine, BidirectionalSyncOptions, LocalPoolSyncTransport};
use fs_sync::{ConflictResolution, compute_commit_diff};
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;

use crate::auth::TokenPrincipal;
use crate::http::cluster_plane::parse_conflict_policy_str;
use crate::sync_client::HttpSyncTransport;
use crate::mcp::protocol::{McpToolDef, McpToolResult};
use crate::state::DaemonState;
use crate::workspace_registry::{CreateOverlayWorkspaceReq, OverlayLowerSpec};

pub fn effective_workspace(base: &Workspace, principal: &TokenPrincipal) -> Workspace {
    let mut ws = base.clone();
    ws.capabilities = CapabilitySet {
        read: base.capabilities.read && principal.capabilities.read,
        write: base.capabilities.write && principal.capabilities.write,
        create: base.capabilities.create && principal.capabilities.create,
        delete: base.capabilities.delete && principal.capabilities.delete,
        version_admin: base.capabilities.version_admin && principal.capabilities.version_admin,
    };
    ws
}

pub fn list_tools() -> Vec<McpToolDef> {
    vec![
        tool("read_file", "Read a file inside the bound workspace", json!({
            "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"]
        })),
        tool("write_file", "Write a file inside the bound workspace", json!({
            "type": "object", "properties": { "path": { "type": "string" }, "content": { "type": "string" } }, "required": ["path", "content"]
        })),
        tool("stat", "Stat a path inside the bound workspace", json!({
            "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"]
        })),
        tool("list_dir", "List directory entries inside the bound workspace", json!({
            "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"]
        })),
        tool("mkdir", "Create a directory", json!({
            "type": "object", "properties": { "path": { "type": "string" }, "mode": { "type": "integer" } }, "required": ["path"]
        })),
        tool("unlink", "Unlink a file or symlink", json!({
            "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"]
        })),
        tool("rmdir", "Remove an empty directory", json!({
            "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"]
        })),
        tool("rename", "Rename a file or directory", json!({
            "type": "object", "properties": { "src": { "type": "string" }, "dst": { "type": "string" } }, "required": ["src", "dst"]
        })),
        tool("symlink", "Create a symbolic link", json!({
            "type": "object", "properties": { "link_path": { "type": "string" }, "target": { "type": "string" } }, "required": ["link_path", "target"]
        })),
        tool("link", "Create a hard link (FS-009)", json!({
            "type": "object", "properties": { "existing": { "type": "string" }, "new_path": { "type": "string" } }, "required": ["existing", "new_path"]
        })),
        tool("punch_hole", "Deallocate a byte range / punch a sparse hole (FS-012)", json!({
            "type": "object", "properties": { "path": { "type": "string" }, "offset": { "type": "integer" }, "len": { "type": "integer" } }, "required": ["path", "offset", "len"]
        })),
        tool("get_xattr", "Read an extended attribute (FS-013)", json!({
            "type": "object", "properties": { "path": { "type": "string" }, "name": { "type": "string" } }, "required": ["path", "name"]
        })),
        tool("set_xattr", "Set an extended attribute (FS-013)", json!({
            "type": "object", "properties": { "path": { "type": "string" }, "name": { "type": "string" }, "value": { "type": "string" }, "flags": { "type": "string" } }, "required": ["path", "name", "value"]
        })),
        tool("list_xattr", "List extended attribute names on a path (FS-013)", json!({
            "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"]
        })),
        tool("remove_xattr", "Remove an extended attribute (FS-013)", json!({
            "type": "object", "properties": { "path": { "type": "string" }, "name": { "type": "string" } }, "required": ["path", "name"]
        })),
        tool("apply_batch", "Atomically apply multiple file/dir operations (INV-030)", json!({
            "type": "object", "properties": { "ops": { "type": "array" } }, "required": ["ops"]
        })),
        tool("watch_commits", "Query ordered branch change feed (EVT-001)", json!({
            "type": "object", "properties": { "from_seq": { "type": "integer" }, "limit": { "type": "integer" } }
        })),
        tool("create_snapshot", "Create a branch snapshot", json!({
            "type": "object", "properties": { "name": { "type": "string" }, "durable": { "type": "boolean" } }, "required": ["name"]
        })),
        tool("create_ephemeral_checkpoint", "Create an ephemeral turn checkpoint (VER-013)", json!({
            "type": "object", "properties": {}
        })),
        tool("rollback_ephemeral_checkpoint", "Rollback to an ephemeral turn checkpoint", json!({
            "type": "object", "properties": { "checkpoint_id": { "type": "integer" } }, "required": ["checkpoint_id"]
        })),
        tool("create_branch", "Create a CoW branch from a commit", json!({
            "type": "object", "properties": { "name": { "type": "string" }, "base_commit": { "type": "integer" } }, "required": ["name", "base_commit"]
        })),
        tool("rollback", "Atomically rollback branch to commit (INV-029 ESTALE)", json!({
            "type": "object", "properties": { "target_commit": { "type": "integer" } }, "required": ["target_commit"]
        })),
        tool("commit_branch", "Publish a commit on the workspace branch", json!({
            "type": "object", "properties": { "message": { "type": "string" } }
        })),
        tool("diff_commits", "Compute structured diff between two commits (VER-008)", json!({
            "type": "object", "properties": { "base_commit": { "type": "integer" }, "target_commit": { "type": "integer" } }, "required": ["base_commit", "target_commit"]
        })),
        tool("merge_begin", "Begin a persisted staged 3-way merge (VER-010, INV-016)", json!({
            "type": "object", "properties": { "source_commit": { "type": "integer" } }, "required": ["source_commit"]
        })),
        tool("merge_status", "Inspect a staged merge session", json!({
            "type": "object", "properties": { "session_id": { "type": "integer" } }, "required": ["session_id"]
        })),
        tool("merge_resolve", "Resolve a staged merge conflict path", json!({
            "type": "object", "properties": { "session_id": { "type": "integer" }, "path": { "type": "string" }, "driver": { "type": "string" }, "manual_utf8": { "type": "string" }, "keep_deleted": { "type": "boolean" } }, "required": ["session_id", "path"]
        })),
        tool("merge_commit", "Atomically publish a resolved merge session", json!({
            "type": "object", "properties": { "session_id": { "type": "integer" }, "message": { "type": "string" } }, "required": ["session_id"]
        })),
        tool("merge_abort", "Abort a staged merge session without modifying target HEAD", json!({
            "type": "object", "properties": { "session_id": { "type": "integer" } }, "required": ["session_id"]
        })),
        tool("subscribe_feed", "Subscribe to bounded P1 ChangeFeed push stream (EVT-001)", json!({
            "type": "object", "properties": { "path_prefixes": { "type": "array", "items": { "type": "string" } }, "event_kinds": { "type": "array", "items": { "type": "string" } }, "buffer": { "type": "integer" } }
        })),
        tool("poll_feed", "Poll pending push notices (including ResyncRequired) on a feed subscription", json!({
            "type": "object", "properties": { "subscription_id": { "type": "integer" }, "limit": { "type": "integer" } }, "required": ["subscription_id"]
        })),
        tool("ack_feed_resync", "Acknowledge ResyncRequired and clear lagged subscription state", json!({
            "type": "object", "properties": { "subscription_id": { "type": "integer" } }, "required": ["subscription_id"]
        })),
        tool("audit_recent", "Return recent security/lifecycle audit events (SEC-016)", json!({
            "type": "object", "properties": { "limit": { "type": "integer" } }
        })),
        tool("stage6_capabilities", "Inspect Stage 6 metadata/blob capabilities, IO-003 buffer pool, and FUSE_PASSTHROUGH probe (INV-025)", json!({
            "type": "object", "properties": {}
        })),
        tool("stage6_probe_external_mount", "Probe an OS-mounted NFS/SMB directory upfront (ST-012, INV-025)", json!({
            "type": "object", "properties": { "path": { "type": "string" }, "protocol": { "type": "string", "enum": ["nfs", "smb"] } }, "required": ["path"]
        })),
        tool("stage6_attach_lower", "Mount a read-only ZIP, TAR, ExternalMount, or remote .pfs overlay workspace (VersionAdmin)", json!({
            "type": "object", "properties": { "lower": { "type": "object" }, "read_only": { "type": "boolean" } }, "required": ["lower"]
        })),
        tool("cluster_status", "Inspect Stage 7 cluster node, shard map, fencing token, and AutoSync status", json!({
            "type": "object", "properties": {}
        })),
        tool("cluster_shards", "Fetch current replicated Stage 7 ShardMapSnapshot", json!({
            "type": "object", "properties": {}
        })),
        tool("cluster_lease_acquire", "Acquire a fenced per-Branch write lease (VersionAdmin, INV-029)", json!({
            "type": "object", "properties": { "branch_id": { "type": "integer" }, "holder_node_id": { "type": "integer" }, "ttl_ms": { "type": "integer" } }
        })),
        tool("cluster_lease_revoke", "Revoke a fenced per-Branch write lease (VersionAdmin, INV-029)", json!({
            "type": "object", "properties": { "branch_id": { "type": "integer" }, "lease_id": { "type": "integer" }, "fencing_token": { "type": "integer" } }, "required": ["lease_id", "fencing_token"]
        })),
        tool("sync_bidirectional", "Synchronize local and remote branches bidirectionally with LCA 3-way merge (VersionAdmin)", json!({
            "type": "object", "properties": { "remote_branch": { "type": "integer" }, "remote_url": { "type": "string" }, "remote_bearer": { "type": "string" }, "conflict_policy": { "type": "string" }, "device_id": { "type": "string" } }, "required": ["remote_branch"]
        })),
        tool("auto_sync_status", "Inspect Stage 7 AutoSyncScheduler policy and telemetry", json!({
            "type": "object", "properties": {}
        })),
    ]
}

fn tool(name: &str, description: &str, input_schema: Value) -> McpToolDef {
    McpToolDef {
        name: name.to_string(),
        description: description.to_string(),
        input_schema,
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum McpBatchOpInput {
    WriteFile { path: String, content: String },
    PatchRange { path: String, offset: u64, content: String },
    CreateDir { path: String, mode: Option<u32> },
    Rename { src: String, dst: String },
    Unlink { path: String },
    Truncate { path: String, new_size: u64 },
}

impl From<McpBatchOpInput> for BatchOp {
    fn from(v: McpBatchOpInput) -> Self {
        match v {
            McpBatchOpInput::WriteFile { path, content } => BatchOp::WriteFile {
                path,
                data: content.into_bytes(),
            },
            McpBatchOpInput::PatchRange {
                path,
                offset,
                content,
            } => BatchOp::PatchRange {
                path,
                offset,
                data: content.into_bytes(),
            },
            McpBatchOpInput::CreateDir { path, mode } => BatchOp::CreateDir {
                path,
                mode: mode.unwrap_or(0o755),
            },
            McpBatchOpInput::Rename { src, dst } => BatchOp::Rename { src, dst },
            McpBatchOpInput::Unlink { path } => BatchOp::Unlink { path },
            McpBatchOpInput::Truncate { path, new_size } => BatchOp::Truncate { path, new_size },
        }
    }
}

pub async fn call_tool(
    state: &Arc<DaemonState>,
    principal: &TokenPrincipal,
    name: &str,
    args: Value,
) -> McpToolResult {
    let deadline = state.effective_bounded_throttle_deadline(principal.workspace_id);
    let started = std::time::Instant::now();
    let res: FsResult<Value> = loop {
        let dispatcher = Arc::clone(&state.dispatcher);
        let state_cloned = Arc::clone(state);
        let p_cl = principal.clone();
        let name_cl = name.to_string();
        let args_cl = args.clone();
        let attempt = dispatcher
            .run(move || execute_tool_sync(&state_cloned, &p_cl, &name_cl, args_cl))
            .await;
        match attempt {
            Ok(v) => break Ok(v),
            Err(e @ FsError::RateLimited(_)) => {
                if let Some(max_wait) = deadline {
                    let elapsed = started.elapsed();
                    if elapsed < max_wait {
                        let wait = std::time::Duration::from_millis(2).min(max_wait - elapsed);
                        tokio::time::sleep(wait).await;
                        continue;
                    }
                }
                break Err(e);
            }
            Err(e) => break Err(e),
        }
    };

    match res {
        Ok(val) => McpToolResult::text(val),
        Err(e) => McpToolResult::error_text(format_fs_error(&e)),
    }
}

fn format_fs_error(e: &FsError) -> String {
    match e {
        FsError::StaleEpoch => "ESTALE: branch epoch changed after rollback".to_string(),
        FsError::StaleLease { .. } => format!("EFENCED: {}", e),
        FsError::NotLeader { .. } => format!("ENOTLEADER: {}", e),
        FsError::WrongShard { .. } => format!("EWRONGSHARD: {}", e),
        FsError::CrossShardNotSupported(m) => format!("EXDEV: {}", m),
        FsError::QuorumUnavailable(m) => format!("EQUORUM: {}", m),
        FsError::NamespaceEscape(m) => format!("EACCES_ESCAPE: {}", m),
        FsError::PermissionDenied(m) => format!("EACCES: {}", m),
        FsError::QuotaExceeded(m) => format!("EDQUOT: {}", m),
        FsError::RateLimited(m) => format!("EAGAIN_RATELIMIT: {}", m),
        FsError::WouldBlock(m) => format!("EAGAIN: {}", m),
        FsError::TooManyLinks => "EMLINK: too many hard links".to_string(),
        FsError::NotFound => "ENOENT: not found".to_string(),
        FsError::AlreadyExists => "EEXIST: already exists".to_string(),
        FsError::NotEmpty => "ENOTEMPTY: directory not empty".to_string(),
        FsError::NotADirectory => "ENOTDIR: not a directory".to_string(),
        FsError::IsADirectory => "EISDIR: is a directory".to_string(),
        FsError::NotSupported => "ENOTSUP: operation not supported".to_string(),
        FsError::CapabilityUnsupported(m) => format!("ENOTSUP: {}", m),
        _ => e.to_string(),
    }
}

fn execute_tool_sync(
    state: &Arc<DaemonState>,
    principal: &TokenPrincipal,
    name: &str,
    args: Value,
) -> FsResult<Value> {
    // Re-check live token/session revocation on every tool call (INV-011, INV-021).
    let entry = state.workspaces.get(principal.workspace_id)?;
    let ws = effective_workspace(&entry.workspace, principal);
    let sess = principal.to_session();
    state
        .core
        .caps()
        .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Read)
        .or_else(|e| {
            if matches!(e, FsError::PermissionDenied(_)) {
                Err(e)
            } else {
                Ok(())
            }
        })?;
    let now = now_unix_ns();
    let p = &entry.provider;
    if !p.capabilities().supports_versioning
        && matches!(
            name,
            "watch_commits"
                | "create_snapshot"
                | "create_ephemeral_checkpoint"
                | "rollback_ephemeral_checkpoint"
                | "create_branch"
                | "rollback"
                | "commit_branch"
        )
    {
        return Err(FsError::NotSupported);
    }

    let get_str = |k: &str| -> FsResult<String> {
        args.get(k)
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .ok_or_else(|| FsError::InvalidArgument(format!("missing string field '{}'", k)))
    };

    match name {
        "read_file" => {
            let path = get_str("path")?;
            let bytes = p.read_file(&ws, &sess, &path)?;
            let text = String::from_utf8_lossy(&bytes).into_owned();
            Ok(json!({ "path": path, "size": bytes.len(), "content": text }))
        }
        "write_file" => {
            let path = get_str("path")?;
            let content = get_str("content")?;
            p.write_file(&ws, &sess, &path, content.as_bytes(), now)?;
            Ok(json!({ "path": path, "bytes_written": content.len() }))
        }
        "stat" => {
            let path = get_str("path")?;
            let st = p.stat(&ws, &sess, &path)?;
            serde_json::to_value(st).map_err(|e| FsError::Io(e.to_string()))
        }
        "list_dir" => {
            let path = get_str("path")?;
            let page = p.readdir(&ws, &sess, &path, None, 0)?;
            serde_json::to_value(page).map_err(|e| FsError::Io(e.to_string()))
        }
        "mkdir" => {
            let path = get_str("path")?;
            let mode = args.get("mode").and_then(|v| v.as_u64()).unwrap_or(0o755) as u32;
            let ino = p.mkdir(&ws, &sess, &path, mode, now)?;
            Ok(json!({ "inode_id": ino.0 }))
        }
        "unlink" => {
            let path = get_str("path")?;
            p.unlink(&ws, &sess, &path)?;
            Ok(json!({ "unlinked": path }))
        }
        "rmdir" => {
            let path = get_str("path")?;
            p.rmdir(&ws, &sess, &path)?;
            Ok(json!({ "removed": path }))
        }
        "rename" => {
            let src = get_str("src")?;
            let dst = get_str("dst")?;
            p.rename(&ws, &sess, &src, &dst)?;
            Ok(json!({ "src": src, "dst": dst }))
        }
        "symlink" => {
            let link_path = get_str("link_path")?;
            let target = get_str("target")?;
            let ino = p.symlink(&ws, &sess, &link_path, &target, now)?;
            Ok(json!({ "inode_id": ino.0 }))
        }
        "link" => {
            let existing = get_str("existing")?;
            let new_path = get_str("new_path")?;
            p.link(&ws, &sess, &existing, &new_path)?;
            Ok(json!({ "existing": existing, "new_path": new_path }))
        }
        "punch_hole" => {
            let path = get_str("path")?;
            let offset = args
                .get("offset")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing offset".into()))?;
            let len = args
                .get("len")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing len".into()))?;
            p.punch_hole(&ws, &sess, &path, offset, len, now)?;
            Ok(json!({ "path": path, "offset": offset, "len": len }))
        }
        "get_xattr" => {
            let path = get_str("path")?;
            let xname = get_str("name")?;
            let val = p.getxattr(&ws, &sess, &path, &xname)?;
            Ok(json!({
                "path": path,
                "name": xname,
                "value_bytes": val,
                "value_utf8": String::from_utf8_lossy(&val),
            }))
        }
        "set_xattr" => {
            let path = get_str("path")?;
            let xname = get_str("name")?;
            let value = get_str("value")?;
            let flags = match args.get("flags").and_then(|v| v.as_str()) {
                None | Some("default") => XattrSetFlags::Default,
                Some("create") => XattrSetFlags::Create,
                Some("replace") => XattrSetFlags::Replace,
                Some(other) => {
                    return Err(FsError::InvalidArgument(format!("invalid xattr flags {other:?}")));
                }
            };
            p.setxattr(&ws, &sess, &path, &xname, value.as_bytes(), flags, now)?;
            Ok(json!({ "path": path, "name": xname, "len": value.len() }))
        }
        "list_xattr" => {
            let path = get_str("path")?;
            let names = p.listxattr(&ws, &sess, &path)?;
            Ok(json!({ "path": path, "names": names }))
        }
        "remove_xattr" => {
            let path = get_str("path")?;
            let xname = get_str("name")?;
            p.removexattr(&ws, &sess, &path, &xname, now)?;
            Ok(json!({ "path": path, "removed": xname }))
        }
        "apply_batch" => {
            let raw_ops = args
                .get("ops")
                .cloned()
                .ok_or_else(|| FsError::InvalidArgument("missing 'ops' array".into()))?;
            let parsed: Vec<McpBatchOpInput> = serde_json::from_value(raw_ops)
                .map_err(|e| FsError::InvalidArgument(format!("invalid batch ops: {}", e)))?;
            let batch_ops: Vec<BatchOp> = parsed.into_iter().map(Into::into).collect();
            let count = batch_ops.len();
            p.apply_batch(&ws, &sess, batch_ops, now)?;
            Ok(json!({ "applied": count }))
        }
        "watch_commits" => {
            let from_seq = args.get("from_seq").and_then(|v| v.as_u64()).unwrap_or(0);
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(64) as usize;
            let entries = state.core.ver().watch_commits(ws.branch_id, from_seq, limit)?;
            serde_json::to_value(entries).map_err(|e| FsError::Io(e.to_string()))
        }
        "create_snapshot" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let snap_name = get_str("name")?;
            let durable = args.get("durable").and_then(|v| v.as_bool()).unwrap_or(true);
            let snap = state.core.ver().create_snapshot(
                VolumeId(ws.volume_id.0),
                ws.branch_id,
                snap_name,
                durable,
                now,
            )?;
            serde_json::to_value(snap).map_err(|e| FsError::Io(e.to_string()))
        }
        "create_ephemeral_checkpoint" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let ckpt = state
                .core
                .ver()
                .create_ephemeral_checkpoint(ws.branch_id, now)?;
            Ok(json!({ "checkpoint_id": ckpt.0 }))
        }
        "rollback_ephemeral_checkpoint" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let cid = args
                .get("checkpoint_id")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing checkpoint_id".into()))?;
            state
                .core
                .ver()
                .rollback_ephemeral_checkpoint(CheckpointId(cid))?;
            Ok(json!({ "rolled_back_checkpoint": cid }))
        }
        "create_branch" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let br_name = get_str("name")?;
            let base_commit = args
                .get("base_commit")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing base_commit".into()))?;
            let br = state.core.ver().create_branch(
                ws.volume_id,
                br_name,
                CommitId(base_commit),
                now,
            )?;
            serde_json::to_value(br).map_err(|e| FsError::Io(e.to_string()))
        }
        "rollback" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let target = args
                .get("target_commit")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing target_commit".into()))?;
            let br: BranchId = ws.branch_id;
            let meta = state.core.ver().rollback(br, CommitId(target), now)?;
            serde_json::to_value(meta).map_err(|e| FsError::Io(e.to_string()))
        }
        "commit_branch" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let msg = args
                .get("message")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let node = state.core.ver().publish_commit(
                ws.branch_id,
                msg,
                ChangeSummary::default(),
                now,
            )?;
            serde_json::to_value(node).map_err(|e| FsError::Io(e.to_string()))
        }
        "diff_commits" => {
            let b = args
                .get("base_commit")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing base_commit".into()))?;
            let t = args
                .get("target_commit")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing target_commit".into()))?;
            let rep = compute_commit_diff(
                state.core.meta().as_ref(),
                state.core.blob().as_ref(),
                CommitId(b),
                CommitId(t),
            )?;
            serde_json::to_value(rep).map_err(|e| FsError::Io(e.to_string()))
        }
        "merge_begin" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let src = args
                .get("source_commit")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing source_commit".into()))?;
            let s = state
                .merge_engine()
                .begin_merge(ws.branch_id, CommitId(src), now)?;
            serde_json::to_value(s).map_err(|e| FsError::Io(e.to_string()))
        }
        "merge_status" => {
            let sid = args
                .get("session_id")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing session_id".into()))?;
            let s = state.merge_engine().get_session(MergeSessionId(sid))?;
            serde_json::to_value(s).map_err(|e| FsError::Io(e.to_string()))
        }
        "merge_resolve" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let sid = args
                .get("session_id")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing session_id".into()))?;
            let path = get_str("path")?;
            let res = if args.get("keep_deleted").and_then(|v| v.as_bool()).unwrap_or(false) {
                ConflictResolution::KeepDeleted
            } else if let Some(txt) = args.get("manual_utf8").and_then(|v| v.as_str()) {
                ConflictResolution::ManualBytes(txt.as_bytes().to_vec())
            } else {
                let drv = args
                    .get("driver")
                    .and_then(|v| v.as_str())
                    .unwrap_or("three-way-text")
                    .to_string();
                ConflictResolution::Driver(drv)
            };
            let s = state
                .merge_engine()
                .resolve_conflict(MergeSessionId(sid), &path, res)?;
            serde_json::to_value(s).map_err(|e| FsError::Io(e.to_string()))
        }
        "merge_commit" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let sid = args
                .get("session_id")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing session_id".into()))?;
            let msg = args
                .get("message")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let node = state
                .merge_engine()
                .commit_merge(MergeSessionId(sid), msg, now)?;
            serde_json::to_value(node).map_err(|e| FsError::Io(e.to_string()))
        }
        "merge_abort" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let sid = args
                .get("session_id")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing session_id".into()))?;
            let sess = state.merge_engine().abort_merge(MergeSessionId(sid), now)?;
            serde_json::to_value(sess).map_err(|e| FsError::Io(e.to_string()))
        }
        "subscribe_feed" => {
            let prefixes: Vec<String> = args
                .get("path_prefixes")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(ToString::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let kinds: Vec<String> = args
                .get("event_kinds")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(ToString::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let cap = args
                .get("buffer")
                .and_then(|v| v.as_u64())
                .map(|n| n as usize)
                .unwrap_or(fs_core::DEFAULT_FEED_BUFFER_CAPACITY);
            let sub_id = state.core.ver().subscribe_feed(
                ws.branch_id,
                ChangeFeedFilter {
                    path_prefixes: prefixes,
                    event_kinds: kinds,
                },
                cap,
            );
            Ok(json!({ "subscription_id": sub_id, "branch_id": ws.branch_id.0 }))
        }
        "poll_feed" => {
            let sub_id = args
                .get("subscription_id")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing subscription_id".into()))?;
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(64) as usize;
            let notices = state.core.ver().poll_feed(sub_id, limit)?;
            serde_json::to_value(notices).map_err(|e| FsError::Io(e.to_string()))
        }
        "ack_feed_resync" => {
            let sub_id = args
                .get("subscription_id")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing subscription_id".into()))?;
            state.core.ver().ack_feed_resync(sub_id)?;
            Ok(json!({ "acked": sub_id }))
        }
        "audit_recent" => {
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(32) as usize;
            let events = state.audit.recent(limit)?;
            serde_json::to_value(events).map_err(|e| FsError::Io(e.to_string()))
        }
        "stage6_capabilities" => Ok(state.stage6_capabilities_json()),
        "stage6_probe_external_mount" => {
            let path = PathBuf::from(get_str("path")?);
            let proto = match args
                .get("protocol")
                .and_then(|v| v.as_str())
                .unwrap_or("nfs")
            {
                "nfs" => fs_storage::ExternalMountProtocol::Nfs,
                "smb" => fs_storage::ExternalMountProtocol::Smb,
                other => {
                    return Err(FsError::InvalidArgument(format!(
                        "unknown external mount protocol {other:?}"
                    )));
                }
            };
            let probe = fs_storage::probe_external_mount(&path, proto);
            serde_json::to_value(probe).map_err(|e| FsError::Io(e.to_string()))
        }
        "stage6_attach_lower" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let lower_val = args
                .get("lower")
                .cloned()
                .ok_or_else(|| FsError::InvalidArgument("missing lower object".into()))?;
            let lower: OverlayLowerSpec = serde_json::from_value(lower_val)
                .map_err(|e| FsError::InvalidArgument(format!("invalid OverlayLowerSpec: {e}")))?;
            let read_only = args
                .get("read_only")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let created = state.workspaces.create_overlay(CreateOverlayWorkspaceReq {
                workspace_id: None,
                upper_volume_id: None,
                lower,
                copy_up_mode: OverlayCopyUpMode::ExtentCopyUp,
                portability: PortabilityProfile::Portable,
                capabilities: if read_only {
                    CapabilitySet::read_only()
                } else {
                    CapabilitySet::read_write()
                },
                quota: QuotaConfig::default(),
                ephemeral: false,
            })?;
            Ok(json!({
                "workspace_id": created.workspace.id.0,
                "volume_id": created.workspace.volume_id.0,
                "branch_id": created.workspace.branch_id.0,
                "lower_origin": created.lower_origin,
                "read_only": read_only,
            }))
        }
        "cluster_status" => {
            if let Some(ref cluster) = state.cluster {
                let map = cluster.router.cached_shard_map();
                let auto_stats = cluster.auto_sync.lock().as_ref().map(|s| s.stats());
                Ok(json!({
                    "cluster_enabled": true,
                    "node_id": cluster.node_id.0,
                    "max_fencing_token": cluster.leases.current_max_token().0,
                    "shard_map": map,
                    "auto_sync": auto_stats,
                }))
            } else {
                Ok(json!({ "cluster_enabled": false, "mode": "standalone" }))
            }
        }
        "cluster_shards" => {
            let cluster = state.cluster.as_ref().ok_or(FsError::NotSupported)?;
            let map = cluster.router.refresh_shard_map()?;
            serde_json::to_value(map).map_err(|e| FsError::Io(e.to_string()))
        }
        "cluster_lease_acquire" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let cluster = state.cluster.as_ref().ok_or(FsError::NotSupported)?;
            let bid = args
                .get("branch_id")
                .and_then(|v| v.as_u64())
                .map(BranchId)
                .unwrap_or(ws.branch_id);
            let holder = args
                .get("holder_node_id")
                .and_then(|v| v.as_u64())
                .map(NodeId)
                .unwrap_or(cluster.node_id);
            let ttl_ms = args.get("ttl_ms").and_then(|v| v.as_u64()).unwrap_or(5_000);
            match cluster.mux.handle_rpc(
                holder,
                ClusterRpcRequest::LeaseAcquire {
                    shard_id: None,
                    branch_id: bid,
                    holder,
                    ttl_ms,
                    now_ns: now,
                },
            )? {
                ClusterRpcResponse::Lease(grant) => {
                    serde_json::to_value(grant).map_err(|e| FsError::Io(e.to_string()))
                }
                _ => Err(FsError::Io("unexpected lease acquire response".into())),
            }
        }
        "cluster_lease_revoke" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let cluster = state.cluster.as_ref().ok_or(FsError::NotSupported)?;
            let bid = args
                .get("branch_id")
                .and_then(|v| v.as_u64())
                .map(BranchId)
                .unwrap_or(ws.branch_id);
            let lid = args
                .get("lease_id")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing lease_id".into()))?;
            let tok = args
                .get("fencing_token")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing fencing_token".into()))?;
            let _ = cluster.mux.handle_rpc(
                cluster.node_id,
                ClusterRpcRequest::LeaseRevoke {
                    shard_id: None,
                    branch_id: bid,
                    lease_id: LeaseId(lid),
                    fencing_token: FencingToken(tok),
                },
            )?;
            Ok(json!({ "revoked": true, "lease_id": lid }))
        }
        "sync_bidirectional" => {
            state
                .core
                .caps()
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::VersionAdmin)?;
            let remote_branch = args
                .get("remote_branch")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| FsError::InvalidArgument("missing remote_branch".into()))?;
            let policy = match args.get("conflict_policy").and_then(|v| v.as_str()) {
                Some(s) => parse_conflict_policy_str(s)?,
                None => ConflictPolicy::FailAndStage,
            };
            let mut opts = BidirectionalSyncOptions::default();
            opts.conflict_policy = policy;
            if let Some(dev) = args.get("device_id").and_then(|v| v.as_str()) {
                opts.device_id = dev.to_string();
            }
            let engine = BidirectionalSyncEngine::new(
                state.core.meta().clone(),
                state.core.blob().clone(),
            )
            .with_audit_sink(state.audit.clone());
            let outcome = if let Some(url) = args.get("remote_url").and_then(|v| v.as_str()) {
                let bearer = args
                    .get("remote_bearer")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                let tr = HttpSyncTransport::new(url, bearer)?;
                engine.sync_bidirectional(ws.branch_id, &tr, BranchId(remote_branch), opts, now)?
            } else {
                let tr = LocalPoolSyncTransport::new(
                    state.core.meta().clone(),
                    state.core.blob().clone(),
                );
                engine.sync_bidirectional(ws.branch_id, &tr, BranchId(remote_branch), opts, now)?
            };
            serde_json::to_value(outcome).map_err(|e| FsError::Io(e.to_string()))
        }
        "auto_sync_status" => {
            if let Some(ref cluster) = state.cluster {
                let g = cluster.auto_sync.lock();
                if let Some(sched) = g.as_ref() {
                    return Ok(json!({
                        "configured": true,
                        "policy": sched.policy(),
                        "stats": sched.stats(),
                    }));
                }
            }
            Ok(json!({ "configured": false }))
        }
        other => Err(FsError::InvalidArgument(format!("unknown MCP tool '{}'", other))),
    }
}
