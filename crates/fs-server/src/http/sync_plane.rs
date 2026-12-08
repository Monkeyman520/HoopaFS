use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream::Stream;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, BlobId, BranchId, ChangeFeedFilter, ChangeFeedNotice,
    CommitId, FsError, MergeSessionId, MountKind, RequiredCap, SessionId, WorkspaceId,
    now_unix_ns,
};
use fs_platform::MountRequest;
use fs_sync::{
    ApplyFastCdcDeltaRequest, ApplyRsyncDeltaRequest, ConflictResolution, FastCdcConfig,
    LocalPoolSyncTransport, PublishSyncRequest, RsyncDeltaConfig, StageBlobRequest,
    StageCommitRequest, SyncCheckpoint, SyncCheckpointStore, SyncNegotiationRequest, SyncTransport,
    compute_branch_diff, compute_commit_diff,
};

use crate::http::middleware::{ApiError, auth_admin, auth_principal};
use crate::state::DaemonState;

/// Authorizes either the daemon Admin token or a `CapabilityToken` carrying `VersionAdmin`.
fn auth_sync_or_admin(
    state: &DaemonState,
    headers: &HeaderMap,
) -> Result<Option<WorkspaceId>, (StatusCode, Json<Value>)> {
    if auth_admin(state, headers).is_ok() {
        return Ok(None);
    }
    let principal = auth_principal(state, headers)?;
    if !principal.capabilities.version_admin {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "code": "EACCES", "error": "sync requires version_admin or admin token" })),
        ));
    }
    Ok(Some(principal.workspace_id))
}

fn map_error_json(status: StatusCode, code: &str, msg: &str) -> (StatusCode, Json<Value>) {
    (status, Json(json!({ "code": code, "error": msg })))
}

fn verify_sync_branch_scope(
    state: &DaemonState,
    scoped_ws: Option<WorkspaceId>,
    target_branch: BranchId,
) -> Result<(), (StatusCode, Json<Value>)> {
    if let Some(ws_id) = scoped_ws {
        let entry = state.workspaces.get(ws_id).map_err(|e| {
            map_error_json(StatusCode::FORBIDDEN, "EACCES", &e.to_string())
        })?;
        if entry.workspace.branch_id != target_branch {
            return Err(map_error_json(
                StatusCode::FORBIDDEN,
                "EACCES",
                "token workspace does not own target_branch",
            ));
        }
    }
    Ok(())
}

// ---------- Sync Transport Server Endpoints ----------

pub async fn sync_negotiate(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<SyncNegotiationRequest>,
) -> Response {
    let scoped = match auth_sync_or_admin(&state, &headers) {
        Ok(s) => s,
        Err(resp) => return resp.into_response(),
    };
    if let Err(resp) = verify_sync_branch_scope(&state, scoped, req.target_branch) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            let res = transport.target_negotiate(req.clone())?;
            let mut ev = AuditEvent::new(
                AuditAction::SyncNegotiate,
                AuditOutcome::Success,
                "http-sync",
                format!(
                    "negotiate target_branch={} target_head={}",
                    req.target_branch.0, res.target_head.0
                ),
                now_unix_ns(),
            );
            ev.branch_id = Some(req.target_branch);
            let _ = st.audit.record(ev);
            Ok(res)
        })
        .await
    {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct CheckBlobsBody {
    pub content_hashes: Vec<[u8; 32]>,
}

pub async fn sync_check_blobs(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<CheckBlobsBody>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_check_blobs(&req.content_hashes)
        })
        .await
    {
        Ok(res) => (StatusCode::OK, Json(json!({ "blobs": res }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_stage_blob(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<StageBlobRequest>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_stage_blob(req)
        })
        .await
    {
        Ok(bid) => (StatusCode::CREATED, Json(json!({ "blob_id": bid.0 }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_fetch_commit_tree(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(commit_id): Path<u64>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_fetch_commit_tree(CommitId(commit_id))
        })
        .await
    {
        Ok(tree) => (StatusCode::OK, Json(tree)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct FastCdcChunksBody {
    pub commit_id: u64,
    pub inode_id: u64,
    pub config: FastCdcConfig,
}

pub async fn sync_fastcdc_chunks(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<FastCdcChunksBody>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_fastcdc_chunks(
                CommitId(req.commit_id),
                fs_core::InodeId(req.inode_id),
                &req.config,
            )
        })
        .await
    {
        Ok(chunks) => (StatusCode::OK, Json(chunks)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_apply_fastcdc_delta(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<ApplyFastCdcDeltaRequest>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_apply_fastcdc_delta(req)
        })
        .await
    {
        Ok(bid) => (StatusCode::CREATED, Json(json!({ "blob_id": bid.0 }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct RsyncSigBody {
    pub commit_id: u64,
    pub inode_id: u64,
    pub config: RsyncDeltaConfig,
}

pub async fn sync_rsync_signatures(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<RsyncSigBody>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_rsync_signatures(
                CommitId(req.commit_id),
                fs_core::InodeId(req.inode_id),
                &req.config,
            )
        })
        .await
    {
        Ok(sigs) => (StatusCode::OK, Json(sigs)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_apply_rsync_delta(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<ApplyRsyncDeltaRequest>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_apply_rsync_delta(req)
        })
        .await
    {
        Ok(bid) => (StatusCode::CREATED, Json(json!({ "blob_id": bid.0 }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_stage_commit(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<StageCommitRequest>,
) -> Response {
    let scoped = match auth_sync_or_admin(&state, &headers) {
        Ok(s) => s,
        Err(resp) => return resp.into_response(),
    };
    if let Err(resp) = verify_sync_branch_scope(&state, scoped, req.target_branch) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_stage_commit(req)
        })
        .await
    {
        Ok(cid) => (StatusCode::CREATED, Json(json!({ "commit_id": cid.0 }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_publish(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<PublishSyncRequest>,
) -> Response {
    let scoped = match auth_sync_or_admin(&state, &headers) {
        Ok(s) => s,
        Err(resp) => return resp.into_response(),
    };
    if let Err(resp) = verify_sync_branch_scope(&state, scoped, req.target_branch) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            let sync_id = req.sync_id.clone();
            let branch_id = req.target_branch;
            match transport.target_publish(req) {
                Ok(resp) => {
                    let mut ev = AuditEvent::new(
                        AuditAction::SyncPublish,
                        AuditOutcome::Success,
                        "http-sync",
                        format!(
                            "sync {} published commit={} on branch={}",
                            sync_id, resp.published_commit.0, branch_id.0
                        ),
                        now_unix_ns(),
                    );
                    ev.branch_id = Some(branch_id);
                    ev.commit_id = Some(resp.published_commit);
                    let _ = st.audit.record(ev);
                    Ok(resp)
                }
                Err(e) => {
                    let mut ev = AuditEvent::new(
                        AuditAction::SyncAbort,
                        AuditOutcome::Failed,
                        "http-sync",
                        format!("sync {} publish failed: {}", sync_id, e),
                        now_unix_ns(),
                    );
                    ev.branch_id = Some(branch_id);
                    let _ = st.audit.record(ev);
                    Err(e)
                }
            }
        })
        .await
    {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct RetireBlobsBody {
    pub blob_ids: Vec<BlobId>,
}

pub async fn sync_retire_blobs(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<RetireBlobsBody>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.target_retire_staged_blobs(&req.blob_ids)
        })
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({ "retired": true }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_fetch_branch(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(branch_id): Path<u64>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.fetch_branch_meta(BranchId(branch_id))
        })
        .await
    {
        Ok(meta) => (StatusCode::OK, Json(meta)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_fetch_blob(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(blob_id): Path<u64>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let transport = LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
            transport.fetch_blob(BlobId(blob_id))
        })
        .await
    {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_get_checkpoint(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(sync_id): Path<String>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    match state.sync_checkpoints.load(&sync_id) {
        Ok(Some(cp)) => (StatusCode::OK, Json(cp)).into_response(),
        Ok(None) => ApiError(FsError::NotFound).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn sync_put_checkpoint(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(sync_id): Path<String>,
    Json(mut cp): Json<SyncCheckpoint>,
) -> Response {
    if let Err(resp) = auth_sync_or_admin(&state, &headers) {
        return resp.into_response();
    }
    cp.sync_id = sync_id;
    match state.sync_checkpoints.save(&cp) {
        Ok(()) => (StatusCode::OK, Json(json!({ "saved": true }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

// ---------- P1 Change Feed SSE Stream (EVT-001, INV-027, INV-029) ----------

#[derive(Deserialize)]
pub struct FeedStreamQuery {
    #[serde(default)]
    pub from_seq: Option<u64>,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub buffer: Option<usize>,
    #[serde(default)]
    pub max_events: Option<usize>,
}

pub async fn stream_commits_sse(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<FeedStreamQuery>,
) -> Response {
    let principal = match auth_principal(&state, &headers) {
        Ok(p) => p,
        Err(resp) => return resp.into_response(),
    };
    let entry = match state.workspaces.get(principal.workspace_id) {
        Ok(e) => e,
        Err(e) => return ApiError(e).into_response(),
    };
    if !entry.provider.capabilities().supports_versioning {
        return ApiError(FsError::NotSupported).into_response();
    }
    let branch_id = entry.workspace.branch_id;
    let mut filter = ChangeFeedFilter::default();
    if let Some(p) = q.prefix.filter(|s| !s.is_empty()) {
        filter.path_prefixes.push(p);
    }
    if let Some(k) = q.kind.filter(|s| !s.is_empty()) {
        filter.event_kinds.push(k);
    }
    let cap = q.buffer.unwrap_or(fs_core::DEFAULT_FEED_BUFFER_CAPACITY).max(1);
    let sub_id = state.core.ver().subscribe_feed(branch_id, filter.clone(), cap);

    let mut initial_notices: Vec<ChangeFeedNotice> = Vec::new();
    if let Some(from_seq) = q.from_seq {
        match state.core.ver().watch_commits(branch_id, from_seq, 256) {
            Ok(entries) => {
                for ce in entries {
                    if !filter.path_prefixes.is_empty()
                        && !ce.summary.touched_paths.iter().any(|tp| {
                            filter
                                .path_prefixes
                                .iter()
                                .any(|pref| tp == pref || tp.starts_with(pref))
                        })
                    {
                        continue;
                    }
                    initial_notices.push(ChangeFeedNotice::Entry(ce));
                }
            }
            Err(FsError::ResyncRequired) => {
                initial_notices.push(ChangeFeedNotice::ResyncRequired {
                    branch_id,
                    reason: "requested from_seq expired or crossed rollback".into(),
                    last_seq: from_seq,
                    new_epoch: state
                        .core
                        .meta()
                        .get_branch(branch_id)
                        .ok()
                        .flatten()
                        .map(|b| b.epoch),
                });
            }
            Err(_) => {}
        }
    }

    let max_events = q.max_events;
    let st = Arc::clone(&state);

    struct SubGuard {
        state: Arc<DaemonState>,
        sub_id: u64,
    }
    impl Drop for SubGuard {
        fn drop(&mut self) {
            self.state.core.ver().unsubscribe_feed(self.sub_id);
        }
    }

    let stream = async_stream(st, sub_id, initial_notices, max_events, SubGuard { state: Arc::clone(&state), sub_id });
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

fn async_stream<G>(
    state: Arc<DaemonState>,
    sub_id: u64,
    initial: Vec<ChangeFeedNotice>,
    max_events: Option<usize>,
    guard: G,
) -> impl Stream<Item = Result<Event, Infallible>> {
    futures_util::stream::unfold(
        (state, sub_id, initial, 0usize, max_events, guard),
        |(state, sub_id, mut pending, mut sent, max_events, guard)| async move {
            if let Some(max) = max_events {
                if sent >= max {
                    return None;
                }
            }
            loop {
                if pending.is_empty() {
                    if let Ok(polled) = state.core.ver().poll_feed(sub_id, 64) {
                        pending.extend(polled);
                    }
                }
                if !pending.is_empty() {
                    let notice = pending.remove(0);
                    let ev_name = match &notice {
                        ChangeFeedNotice::Entry(_) => "change",
                        ChangeFeedNotice::ResyncRequired { .. } => "resync_required",
                    };
                    let data = serde_json::to_string(&notice).unwrap_or_else(|_| "{}".into());
                    sent += 1;
                    return Some((
                        Ok(Event::default().event(ev_name).data(data)),
                        (state, sub_id, pending, sent, max_events, guard),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        },
    )
}

// ---------- Diff & Staged Merge Endpoints (VER-008, VER-010, VER-011, INV-016) ----------

#[derive(Deserialize)]
pub struct DiffQuery {
    pub base_commit: Option<u64>,
    pub target_commit: Option<u64>,
    pub base_branch: Option<u64>,
    pub target_branch: Option<u64>,
}

pub async fn diff_versions_http(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<DiffQuery>,
) -> Response {
    let principal = match auth_principal(&state, &headers) {
        Ok(p) => p,
        Err(resp) => return resp.into_response(),
    };
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.get(principal.workspace_id)?;
            st.core.caps().check(
                entry.workspace.id,
                principal.session_id,
                &entry.workspace.capabilities,
                RequiredCap::Read,
            )?;
            if let (Some(b), Some(t)) = (q.base_commit, q.target_commit) {
                compute_commit_diff(
                    st.core.meta().as_ref(),
                    st.core.blob().as_ref(),
                    CommitId(b),
                    CommitId(t),
                )
            } else if let (Some(bb), Some(tb)) = (q.base_branch, q.target_branch) {
                compute_branch_diff(
                    st.core.meta().as_ref(),
                    st.core.blob().as_ref(),
                    BranchId(bb),
                    BranchId(tb),
                )
            } else {
                Err(FsError::InvalidArgument(
                    "specify base_commit+target_commit or base_branch+target_branch".into(),
                ))
            }
        })
        .await
    {
        Ok(rep) => (StatusCode::OK, Json(rep)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct MergeBeginBody {
    pub target_branch: Option<u64>,
    pub source_commit: u64,
}

pub async fn merge_begin_http(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<MergeBeginBody>,
) -> Response {
    let principal = match auth_principal(&state, &headers) {
        Ok(p) => p,
        Err(resp) => return resp.into_response(),
    };
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.get(principal.workspace_id)?;
            st.core.caps().check(
                entry.workspace.id,
                principal.session_id,
                &entry.workspace.capabilities,
                RequiredCap::VersionAdmin,
            )?;
            let target_branch = req.target_branch.map(BranchId).unwrap_or(entry.workspace.branch_id);
            st.merge_engine()
                .begin_merge(target_branch, CommitId(req.source_commit), now_unix_ns())
        })
        .await
    {
        Ok(sess) => (StatusCode::CREATED, Json(sess)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn merge_list_http(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    let principal = match auth_principal(&state, &headers) {
        Ok(p) => p,
        Err(resp) => return resp.into_response(),
    };
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.get(principal.workspace_id)?;
            st.merge_engine().list_sessions(Some(entry.workspace.branch_id))
        })
        .await
    {
        Ok(list) => (StatusCode::OK, Json(list)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn merge_get_http(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    if let Err(resp) = auth_principal(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || st.merge_engine().get_session(MergeSessionId(id)))
        .await
    {
        Ok(sess) => (StatusCode::OK, Json(sess)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct MergeResolveBody {
    pub path: String,
    #[serde(default)]
    pub driver: Option<String>,
    #[serde(default)]
    pub manual_utf8: Option<String>,
    #[serde(default)]
    pub manual_bytes: Option<Vec<u8>>,
    #[serde(default)]
    pub keep_deleted: bool,
}

pub async fn merge_resolve_http(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
    Json(req): Json<MergeResolveBody>,
) -> Response {
    let principal = match auth_principal(&state, &headers) {
        Ok(p) => p,
        Err(resp) => return resp.into_response(),
    };
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.get(principal.workspace_id)?;
            st.core.caps().check(
                entry.workspace.id,
                principal.session_id,
                &entry.workspace.capabilities,
                RequiredCap::VersionAdmin,
            )?;
            let res = if req.keep_deleted {
                ConflictResolution::KeepDeleted
            } else if let Some(b) = req.manual_bytes {
                ConflictResolution::ManualBytes(b)
            } else if let Some(s) = req.manual_utf8 {
                ConflictResolution::ManualBytes(s.into_bytes())
            } else {
                ConflictResolution::Driver(req.driver.unwrap_or_else(|| "three-way-text".into()))
            };
            st.merge_engine()
                .resolve_conflict(MergeSessionId(id), &req.path, res)
        })
        .await
    {
        Ok(sess) => (StatusCode::OK, Json(sess)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize, Default)]
pub struct MergeCommitBody {
    pub message: Option<String>,
}

pub async fn merge_commit_http(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
    body: Option<Json<MergeCommitBody>>,
) -> Response {
    let principal = match auth_principal(&state, &headers) {
        Ok(p) => p,
        Err(resp) => return resp.into_response(),
    };
    let message = body.and_then(|b| b.0.message);
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.get(principal.workspace_id)?;
            st.core.caps().check(
                entry.workspace.id,
                principal.session_id,
                &entry.workspace.capabilities,
                RequiredCap::VersionAdmin,
            )?;
            st.merge_engine()
                .commit_merge(MergeSessionId(id), message, now_unix_ns())
        })
        .await
    {
        Ok(node) => (StatusCode::OK, Json(node)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn merge_abort_http(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    let principal = match auth_principal(&state, &headers) {
        Ok(p) => p,
        Err(resp) => return resp.into_response(),
    };
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.get(principal.workspace_id)?;
            st.core.caps().check(
                entry.workspace.id,
                principal.session_id,
                &entry.workspace.capabilities,
                RequiredCap::VersionAdmin,
            )?;
            st.merge_engine().abort_merge(MergeSessionId(id), now_unix_ns())
        })
        .await
    {
        Ok(sess) => (StatusCode::OK, Json(sess)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

// ---------- Admin Audit & Desktop Mount Endpoints (SEC-015, SEC-016) ----------

#[derive(Deserialize)]
pub struct AuditQuery {
    pub limit: Option<usize>,
}

pub async fn admin_audit_events(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<AuditQuery>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    match state.audit.recent(q.limit.unwrap_or(64)) {
        Ok(events) => (StatusCode::OK, Json(events)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn admin_audit_verify(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    match state.audit.verify_chain() {
        Ok(()) => (StatusCode::OK, Json(json!({ "verified": true }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn admin_mount_capabilities(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let caps = state.desktop_mounts.probe_all();
    (StatusCode::OK, Json(caps)).into_response()
}

pub async fn admin_list_mounts(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let mounts = state.desktop_mounts.active_mounts();
    (StatusCode::OK, Json(mounts)).into_response()
}

#[derive(Deserialize, Serialize)]
pub struct DesktopMountBody {
    pub workspace_id: u64,
    pub kind: MountKind,
    pub target: PathBuf,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub nfs_port: Option<u16>,
}

pub async fn admin_start_mount(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<DesktopMountBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.get(WorkspaceId(req.workspace_id))?;
            let sess = st.core.new_session(SessionId(950_000 + req.workspace_id), entry.workspace.id, "desktop-mount");
            let mut mreq = MountRequest::new(req.target.clone());
            mreq.read_only = req.read_only;
            mreq.nfs_port = req.nfs_port.unwrap_or(0);
            st.desktop_mounts.mount(
                req.kind,
                st.core.clone(),
                entry.provider,
                entry.workspace.clone(),
                sess,
                mreq,
            )
        })
        .await
    {
        Ok(desc) => (StatusCode::CREATED, Json(desc)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn admin_stop_mount(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    match state.desktop_mounts.unmount(&id) {
        Ok(()) => (StatusCode::OK, Json(json!({ "unmounted": id }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}
