use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use fs_core::{
    BatchOp, CheckpointId, CommitId, FsError, FsResult, RequiredCap, XattrSetFlags, now_unix_ns,
};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

use crate::http::middleware::{ApiError, auth_principal};
use crate::mcp::tools::effective_workspace;
use crate::state::DaemonState;

#[derive(Deserialize)]
pub struct PathQuery {
    pub path: String,
    #[serde(default)]
    pub dir: bool,
}

#[derive(Deserialize)]
pub struct MkdirReq {
    pub path: String,
    pub mode: Option<u32>,
}

#[derive(Deserialize)]
pub struct RenameReq {
    pub src: String,
    pub dst: String,
}

#[derive(Deserialize)]
pub struct SymlinkReq {
    pub link_path: String,
    pub target: String,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum HttpBatchOp {
    WriteFile { path: String, content: String },
    PatchRange { path: String, offset: u64, content: String },
    CreateDir { path: String, mode: Option<u32> },
    Rename { src: String, dst: String },
    Unlink { path: String },
    Truncate { path: String, new_size: u64 },
}

impl From<HttpBatchOp> for BatchOp {
    fn from(v: HttpBatchOp) -> Self {
        match v {
            HttpBatchOp::WriteFile { path, content } => BatchOp::WriteFile {
                path,
                data: content.into_bytes(),
            },
            HttpBatchOp::PatchRange {
                path,
                offset,
                content,
            } => BatchOp::PatchRange {
                path,
                offset,
                data: content.into_bytes(),
            },
            HttpBatchOp::CreateDir { path, mode } => BatchOp::CreateDir {
                path,
                mode: mode.unwrap_or(0o755),
            },
            HttpBatchOp::Rename { src, dst } => BatchOp::Rename { src, dst },
            HttpBatchOp::Unlink { path } => BatchOp::Unlink { path },
            HttpBatchOp::Truncate { path, new_size } => BatchOp::Truncate { path, new_size },
        }
    }
}

#[derive(Clone, Deserialize)]
pub struct BatchReq {
    pub ops: Vec<HttpBatchOp>,
}

#[derive(Deserialize)]
pub struct WatchQuery {
    #[serde(default)]
    pub from_seq: u64,
    pub limit: Option<usize>,
}

#[derive(Deserialize)]
pub struct SnapshotReq {
    pub name: String,
    pub durable: Option<bool>,
}

#[derive(Deserialize)]
pub struct BranchReq {
    pub name: String,
    pub base_commit: u64,
}

#[derive(Deserialize)]
pub struct RollbackReq {
    pub target_commit: u64,
}
#[derive(Deserialize)]
pub struct LinkReq {
    pub existing: String,
    pub new_path: String,
}

#[derive(Deserialize)]
pub struct PunchHoleReq {
    pub path: String,
    pub offset: u64,
    pub len: u64,
}

#[derive(Deserialize)]
pub struct XattrQuery {
    pub path: String,
    pub name: Option<String>,
    pub flags: Option<String>,
}

async fn run_for_principal<F, R>(
    state: &Arc<DaemonState>,
    headers: &HeaderMap,
    f: F,
) -> Result<R, Response>
where
    F: Fn(&Arc<DaemonState>, &crate::auth::TokenPrincipal) -> FsResult<R> + Send + Sync + 'static,
    R: Send + 'static,
{
    let principal = auth_principal(state, headers).map_err(|e| e.into_response())?;
    let f = Arc::new(f);
    let deadline = state.effective_bounded_throttle_deadline(principal.workspace_id);
    let started = std::time::Instant::now();
    loop {
        let st = Arc::clone(state);
        let p = principal.clone();
        let f_cl = Arc::clone(&f);
        let res = state
            .dispatcher
            .run(move || {
                st.core
                    .caps()
                    .check(
                        p.workspace_id,
                        p.session_id,
                        &p.capabilities,
                        RequiredCap::Read,
                    )
                    .or_else(|e| {
                        if matches!(e, FsError::PermissionDenied(_)) {
                            Err(e)
                        } else {
                            Ok(())
                        }
                    })?;
                f_cl(&st, &p)
            })
            .await;
        match res {
            Ok(val) => return Ok(val),
            Err(e @ FsError::RateLimited(_)) => {
                if let Some(max_wait) = deadline {
                    let elapsed = started.elapsed();
                    if elapsed < max_wait {
                        let wait = std::time::Duration::from_millis(2).min(max_wait - elapsed);
                        tokio::time::sleep(wait).await;
                        continue;
                    }
                }
                return Err(ApiError(e).into_response());
            }
            Err(e) => return Err(ApiError(e).into_response()),
        }
    }
}
pub async fn get_file(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<PathQuery>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        entry.provider.read_file(&ws, &p.to_session(), &q.path)
    })
    .await
    {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        Err(resp) => resp,
    }
}

pub async fn put_file(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<PathQuery>,
    body: Bytes,
) -> Response {
    let len = body.len();
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        entry
            .provider
            .write_file(&ws, &p.to_session(), &q.path, &body, now_unix_ns())?;
        Ok(json!({ "path": q.path, "bytes_written": len }))
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn delete_file(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<PathQuery>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        if q.dir {
            entry.provider.rmdir(&ws, &p.to_session(), &q.path)?;
        } else {
            entry.provider.unlink(&ws, &p.to_session(), &q.path)?;
        }
        Ok(json!({ "deleted": q.path }))
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn stat_path(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<PathQuery>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        entry.provider.stat(&ws, &p.to_session(), &q.path)
    })
    .await
    {
        Ok(stat) => (StatusCode::OK, Json(stat)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn list_dir(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<PathQuery>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        entry.provider.readdir(&ws, &p.to_session(), &q.path, None, 0)
    })
    .await
    {
        Ok(page) => (StatusCode::OK, Json(page)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn mkdir_path(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<MkdirReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        let ino = entry.provider.mkdir(
            &ws,
            &p.to_session(),
            &req.path,
            req.mode.unwrap_or(0o755),
            now_unix_ns(),
        )?;
        Ok(json!({ "inode_id": ino.0 }))
    })
    .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn rename_path(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<RenameReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        entry
            .provider
            .rename(&ws, &p.to_session(), &req.src, &req.dst)?;
        Ok(json!({ "src": req.src, "dst": req.dst }))
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn symlink_path(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<SymlinkReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        let ino = entry.provider.symlink(
            &ws,
            &p.to_session(),
            &req.link_path,
            &req.target,
            now_unix_ns(),
        )?;
        Ok(json!({ "inode_id": ino.0 }))
    })
    .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn apply_batch_http(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<BatchReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        let ops: Vec<BatchOp> = req.ops.iter().cloned().map(Into::into).collect();
        let count = ops.len();
        entry
            .provider
            .apply_batch(&ws, &p.to_session(), ops, now_unix_ns())?;
        Ok(json!({ "applied": count }))
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn link_path(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<LinkReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        entry
            .provider
            .link(&ws, &p.to_session(), &req.existing, &req.new_path)?;
        Ok(json!({ "existing": req.existing, "new_path": req.new_path }))
    })
    .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn punch_hole_path(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<PunchHoleReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        entry.provider.punch_hole(
            &ws,
            &p.to_session(),
            &req.path,
            req.offset,
            req.len,
            now_unix_ns(),
        )?;
        Ok(json!({ "path": req.path, "offset": req.offset, "len": req.len }))
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn get_xattr(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<XattrQuery>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        match &q.name {
            Some(name) => {
                let val = entry.provider.getxattr(&ws, &p.to_session(), &q.path, name)?;
                Ok(json!({
                    "path": q.path,
                    "name": name,
                    "value_bytes": val,
                    "value_utf8": String::from_utf8_lossy(&val),
                }))
            }
            None => {
                let names = entry.provider.listxattr(&ws, &p.to_session(), &q.path)?;
                Ok(json!({ "path": q.path, "names": names }))
            }
        }
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn put_xattr(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<XattrQuery>,
    body: Bytes,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        let name = q
            .name
            .as_deref()
            .ok_or_else(|| FsError::InvalidArgument("missing xattr name query parameter".into()))?;
        let flags = match q.flags.as_deref() {
            None | Some("default") => XattrSetFlags::Default,
            Some("create") => XattrSetFlags::Create,
            Some("replace") => XattrSetFlags::Replace,
            Some(other) => {
                return Err(FsError::InvalidArgument(format!(
                    "invalid xattr flags {other:?}"
                )));
            }
        };
        entry.provider.setxattr(
            &ws,
            &p.to_session(),
            &q.path,
            name,
            &body,
            flags,
            now_unix_ns(),
        )?;
        Ok(json!({ "path": q.path, "name": name, "len": body.len() }))
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn delete_xattr(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<XattrQuery>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        let name = q
            .name
            .as_deref()
            .ok_or_else(|| FsError::InvalidArgument("missing xattr name query parameter".into()))?;
        entry
            .provider
            .removexattr(&ws, &p.to_session(), &q.path, name, now_unix_ns())?;
        Ok(json!({ "path": q.path, "removed": name }))
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}
pub async fn watch_commits(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<WatchQuery>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        if !entry.provider.capabilities().supports_versioning {
            return Err(FsError::NotSupported);
        }
        st.core.ver().watch_commits(
            entry.workspace.branch_id,
            q.from_seq,
            q.limit.unwrap_or(64),
        )
    })
    .await
    {
        Ok(entries) => (StatusCode::OK, Json(entries)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn create_snapshot(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<SnapshotReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        if !entry.provider.capabilities().supports_versioning {
            return Err(FsError::NotSupported);
        }
        st.core
            .caps()
            .check(ws.id, p.session_id, &ws.capabilities, RequiredCap::VersionAdmin)?;
        st.core.ver().create_snapshot(
            ws.volume_id,
            ws.branch_id,
            req.name.clone(),
            req.durable.unwrap_or(true),
            now_unix_ns(),
        )
    })
    .await
    {
        Ok(snap) => (StatusCode::CREATED, Json(snap)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn create_checkpoint(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        if !entry.provider.capabilities().supports_versioning {
            return Err(FsError::NotSupported);
        }
        st.core
            .caps()
            .check(ws.id, p.session_id, &ws.capabilities, RequiredCap::VersionAdmin)?;
        let id = st
            .core
            .ver()
            .create_ephemeral_checkpoint(ws.branch_id, now_unix_ns())?;
        Ok(json!({ "checkpoint_id": id.0 }))
    })
    .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn rollback_checkpoint(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        if !entry.provider.capabilities().supports_versioning {
            return Err(FsError::NotSupported);
        }
        st.core
            .caps()
            .check(ws.id, p.session_id, &ws.capabilities, RequiredCap::VersionAdmin)?;
        st.core
            .ver()
            .rollback_ephemeral_checkpoint(CheckpointId(id))?;
        Ok(json!({ "rolled_back_checkpoint": id }))
    })
    .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn create_branch(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<BranchReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        if !entry.provider.capabilities().supports_versioning {
            return Err(FsError::NotSupported);
        }
        st.core
            .caps()
            .check(ws.id, p.session_id, &ws.capabilities, RequiredCap::VersionAdmin)?;
        st.core.ver().create_branch(
            ws.volume_id,
            req.name.clone(),
            CommitId(req.base_commit),
            now_unix_ns(),
        )
    })
    .await
    {
        Ok(br) => (StatusCode::CREATED, Json(br)).into_response(),
        Err(resp) => resp,
    }
}

pub async fn rollback_branch(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<RollbackReq>,
) -> Response {
    match run_for_principal(&state, &headers, move |st, p| {
        let entry = st.workspaces.get(p.workspace_id)?;
        let ws = effective_workspace(&entry.workspace, p);
        if !entry.provider.capabilities().supports_versioning {
            return Err(FsError::NotSupported);
        }
        st.core
            .caps()
            .check(ws.id, p.session_id, &ws.capabilities, RequiredCap::VersionAdmin)?;
        st.core
            .ver()
            .rollback(ws.branch_id, CommitId(req.target_commit), now_unix_ns())
    })
    .await
    {
        Ok(br) => (StatusCode::OK, Json(br)).into_response(),
        Err(resp) => resp,
    }
}
