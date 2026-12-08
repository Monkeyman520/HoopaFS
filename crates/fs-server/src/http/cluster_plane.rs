use axum::Json;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use fs_cluster::{
    ClusterHandler, ClusterRpcRequest, ClusterRpcResponse, decode_binary_frame,
    encode_binary_frame,
};
use fs_core::{
    AutoSyncPolicy, BlobId, BranchId, ConflictPolicy, FencingToken, FsError, FsResult, LeaseGuard,
    LeaseId, NodeId, ShardId, VolumeId, now_unix_ns,
};
use fs_sync::{
    AutoSyncScheduler, BidirectionalSyncEngine, BidirectionalSyncOptions,
    LocalPoolSyncTransport, SyncOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

use crate::http::middleware::{ApiError, auth_admin, auth_principal};
use crate::state::DaemonState;
use crate::sync_client::HttpSyncTransport;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireRpcEnvelope {
    from: NodeId,
    req: ClusterRpcRequest,
}

fn auth_cluster_or_admin(
    state: &DaemonState,
    headers: &HeaderMap,
) -> Result<(), (StatusCode, Json<Value>)> {
    if auth_admin(state, headers).is_ok() {
        return Ok(());
    }
    let principal = auth_principal(state, headers)?;
    if !principal.capabilities.version_admin {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "code": "EACCES", "error": "cluster operation requires version_admin or admin token" })),
        ));
    }
    Ok(())
}

// ---------- Internal Cluster Node RPCs (/internal/cluster/*) ----------

pub async fn internal_rpc(
    State(state): State<Arc<DaemonState>>,
    Json(env): Json<WireRpcEnvelope>,
) -> Response {
    let Some(cluster) = state.cluster.clone() else {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Json(ClusterRpcResponse::Error(FsError::NotSupported)),
        )
            .into_response();
    };
    let mux = Arc::clone(&cluster.mux);
    let res = tokio::task::spawn_blocking(move || mux.handle_rpc(env.from, env.req)).await;
    match res {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(err)) => (StatusCode::OK, Json(ClusterRpcResponse::Error(err))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ClusterRpcResponse::Error(FsError::Io(e.to_string()))),
        )
            .into_response(),
    }
}

pub async fn internal_frame(State(state): State<Arc<DaemonState>>, body: Bytes) -> Response {
    let payload = match decode_binary_frame(&body) {
        Ok(p) => p.to_vec(),
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let env: WireRpcEnvelope = match serde_json::from_slice(&payload) {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let Some(cluster) = state.cluster.clone() else {
        let bytes = serde_json::to_vec(&ClusterRpcResponse::Error(FsError::NotSupported))
            .unwrap_or_default();
        return match encode_binary_frame(&bytes) {
            Ok(f) => (StatusCode::NOT_IMPLEMENTED, f).into_response(),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        };
    };
    let mux = Arc::clone(&cluster.mux);
    let res = tokio::task::spawn_blocking(move || mux.handle_rpc(env.from, env.req)).await;
    let resp = match res {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => ClusterRpcResponse::Error(e),
        Err(e) => ClusterRpcResponse::Error(FsError::Io(e.to_string())),
    };
    let resp_bytes = serde_json::to_vec(&resp).unwrap_or_default();
    match encode_binary_frame(&resp_bytes) {
        Ok(framed) => (StatusCode::OK, framed).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

// ---------- Cluster Control, Sharding, Leases, GC (/v1/cluster/*) ----------

pub async fn cluster_status(State(state): State<Arc<DaemonState>>, headers: HeaderMap) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return (
            StatusCode::OK,
            Json(json!({
                "cluster_enabled": false,
                "mode": "standalone",
                "meta_capabilities": state.core.meta().capabilities(),
                "blob_capabilities": state.core.blob().capabilities(),
            })),
        )
            .into_response();
    };
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let map = cluster.router.cached_shard_map();
            let auto_stats = cluster.auto_sync.lock().as_ref().map(|s| s.stats());
            Ok(json!({
                "cluster_enabled": true,
                "mode": "cluster",
                "node_id": cluster.node_id.0,
                "max_fencing_token": cluster.leases.current_max_token().0,
                "shard_map": map,
                "auto_sync": auto_stats,
                "meta_capabilities": st.core.meta().capabilities(),
                "blob_capabilities": st.core.blob().capabilities(),
            }))
        })
        .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn get_shards(State(state): State<Arc<DaemonState>>, headers: HeaderMap) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    match state
        .dispatcher
        .run(move || cluster.router.refresh_shard_map())
        .await
    {
        Ok(map) => (StatusCode::OK, Json(map)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct AssignShardReq {
    pub volume_id: u64,
    pub shard_id: u64,
}

pub async fn assign_shard(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<AssignShardReq>,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    match state
        .dispatcher
        .run(move || {
            cluster
                .router
                .assign_volume_shard(VolumeId(req.volume_id), ShardId(req.shard_id))
        })
        .await
    {
        Ok(map) => (StatusCode::OK, Json(map)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct LeaseAcquireReq {
    pub branch_id: u64,
    pub holder_node_id: Option<u64>,
    pub ttl_ms: Option<u64>,
    pub shard_id: Option<u64>,
}

pub async fn acquire_lease(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<LeaseAcquireReq>,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    match state
        .dispatcher
        .run(move || {
            let holder = req.holder_node_id.map(NodeId).unwrap_or(cluster.node_id);
            let ttl_ms = req.ttl_ms.unwrap_or(5_000);
            let rpc = ClusterRpcRequest::LeaseAcquire {
                shard_id: req.shard_id.map(ShardId),
                branch_id: BranchId(req.branch_id),
                holder,
                ttl_ms,
                now_ns: now_unix_ns(),
            };
            match cluster.mux.handle_rpc(holder, rpc)? {
                ClusterRpcResponse::Lease(grant) => Ok(grant),
                _ => Err(FsError::Io("unexpected lease acquire response".into())),
            }
        })
        .await
    {
        Ok(grant) => (StatusCode::OK, Json(grant)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct LeaseRenewReq {
    pub branch_id: u64,
    pub lease_id: u64,
    pub fencing_token: u64,
    pub holder_node_id: Option<u64>,
    pub ttl_ms: Option<u64>,
    pub shard_id: Option<u64>,
}

pub async fn renew_lease(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<LeaseRenewReq>,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    match state
        .dispatcher
        .run(move || {
            let holder = req.holder_node_id.map(NodeId).unwrap_or(cluster.node_id);
            let rpc = ClusterRpcRequest::LeaseRenew {
                shard_id: req.shard_id.map(ShardId),
                branch_id: BranchId(req.branch_id),
                lease_id: LeaseId(req.lease_id),
                fencing_token: FencingToken(req.fencing_token),
                holder,
                ttl_ms: req.ttl_ms.unwrap_or(5_000),
                now_ns: now_unix_ns(),
            };
            match cluster.mux.handle_rpc(holder, rpc)? {
                ClusterRpcResponse::Lease(grant) => Ok(grant),
                _ => Err(FsError::Io("unexpected lease renew response".into())),
            }
        })
        .await
    {
        Ok(grant) => (StatusCode::OK, Json(grant)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct LeaseRevokeReq {
    pub branch_id: u64,
    pub lease_id: u64,
    pub fencing_token: u64,
    pub shard_id: Option<u64>,
}

pub async fn revoke_lease(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<LeaseRevokeReq>,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    match state
        .dispatcher
        .run(move || {
            let rpc = ClusterRpcRequest::LeaseRevoke {
                shard_id: req.shard_id.map(ShardId),
                branch_id: BranchId(req.branch_id),
                lease_id: LeaseId(req.lease_id),
                fencing_token: FencingToken(req.fencing_token),
            };
            let _ = cluster.mux.handle_rpc(cluster.node_id, rpc)?;
            Ok(json!({ "revoked": true, "lease_id": req.lease_id }))
        })
        .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

#[derive(Deserialize)]
pub struct FencedGcReq {
    pub lease_id: u64,
    pub fencing_token: u64,
    #[serde(default)]
    pub pinned_blobs: Vec<u64>,
    pub min_fencing_token: Option<u64>,
}

pub async fn gc_collect(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<FencedGcReq>,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    let Some(gc) = cluster.fenced_gc.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    match state
        .dispatcher
        .run(move || {
            let guard = LeaseGuard {
                lease_id: LeaseId(req.lease_id),
                fencing_token: FencingToken(req.fencing_token),
            };
            let pins: Vec<BlobId> = req.pinned_blobs.into_iter().map(BlobId).collect();
            let rep = gc.collect_fenced(&guard, &pins, req.min_fencing_token.map(FencingToken))?;
            Ok(rep)
        })
        .await
    {
        Ok(rep) => (StatusCode::OK, Json(rep)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

// ---------- Stage 7 Bidirectional Sync & AutoSyncScheduler (/v1/sync/*) ----------

#[derive(Deserialize)]
pub struct BidirectionalSyncReq {
    pub local_branch: u64,
    pub remote_branch: u64,
    pub remote_url: Option<String>,
    pub remote_bearer: Option<String>,
    pub conflict_policy: Option<ConflictPolicy>,
    pub device_id: Option<String>,
    pub sync_id: Option<String>,
}

pub fn parse_conflict_policy_str(s: &str) -> FsResult<ConflictPolicy> {
    match s {
        "fail-and-stage" | "fail_and_stage" => Ok(ConflictPolicy::FailAndStage),
        "auto-merge-or-stage" | "auto_merge_or_stage" => Ok(ConflictPolicy::AutoMergeOrStage),
        "ours" | "ours-wins" | "ours_wins" => Ok(ConflictPolicy::OursWins),
        "theirs" | "theirs-wins" | "theirs_wins" => Ok(ConflictPolicy::TheirsWins),
        "duplicate" | "duplicate-conflict-copy" | "duplicate_conflict_copy" => {
            Ok(ConflictPolicy::DuplicateConflictCopy)
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown ConflictPolicy {other:?}"
        ))),
    }
}

pub async fn sync_bidirectional(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<BidirectionalSyncReq>,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let engine = BidirectionalSyncEngine::new(
                st.core.meta().clone(),
                st.core.blob().clone(),
            )
            .with_audit_sink(st.audit.clone());
            let mut opts = BidirectionalSyncOptions::default();
            if let Some(cp) = req.conflict_policy {
                opts.conflict_policy = cp;
            }
            if let Some(dev) = req.device_id {
                opts.device_id = dev;
            }
            if let Some(sid) = req.sync_id {
                opts.sync_options = SyncOptions {
                    sync_id: sid,
                    ..Default::default()
                };
            }
            let now = now_unix_ns();
            if let Some(url) = req.remote_url {
                let bearer = req.remote_bearer.unwrap_or_default();
                let transport = HttpSyncTransport::new(url, bearer)?;
                engine.sync_bidirectional(
                    BranchId(req.local_branch),
                    &transport,
                    BranchId(req.remote_branch),
                    opts,
                    now,
                )
            } else {
                let transport =
                    LocalPoolSyncTransport::new(st.core.meta().clone(), st.core.blob().clone());
                engine.sync_bidirectional(
                    BranchId(req.local_branch),
                    &transport,
                    BranchId(req.remote_branch),
                    opts,
                    now,
                )
            }
        })
        .await
    {
        Ok(outcome) => (StatusCode::OK, Json(outcome)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn auto_sync_status(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return (
            StatusCode::OK,
            Json(json!({ "configured": false })),
        )
            .into_response();
    };
    let g = cluster.auto_sync.lock();
    if let Some(sched) = g.as_ref() {
        (
            StatusCode::OK,
            Json(json!({
                "configured": true,
                "policy": sched.policy(),
                "stats": sched.stats(),
            })),
        )
            .into_response()
    } else {
        (StatusCode::OK, Json(json!({ "configured": false }))).into_response()
    }
}

#[derive(Deserialize)]
pub struct ConfigureAutoSyncReq {
    pub local_branch: u64,
    pub remote_branch: u64,
    pub remote_url: Option<String>,
    pub remote_bearer: Option<String>,
    pub policy: Option<AutoSyncPolicy>,
    pub device_id: Option<String>,
    #[serde(default)]
    pub start_background: bool,
}

pub async fn auto_sync_configure(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<ConfigureAutoSyncReq>,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let engine = Arc::new(
                BidirectionalSyncEngine::new(
                    st.core.meta().clone(),
                    st.core.blob().clone(),
                )
                .with_audit_sink(st.audit.clone()),
            );
            let remote: Arc<dyn fs_sync::SyncTransport> = if let Some(url) = req.remote_url {
                Arc::new(HttpSyncTransport::new(
                    url,
                    req.remote_bearer.unwrap_or_default(),
                )?)
            } else {
                Arc::new(LocalPoolSyncTransport::new(
                    st.core.meta().clone(),
                    st.core.blob().clone(),
                ))
            };
            let policy = req.policy.unwrap_or_default();
            let mut opts = BidirectionalSyncOptions::default();
            opts.conflict_policy = policy.conflict_policy;
            if let Some(dev) = req.device_id {
                opts.device_id = dev;
            }
            let sched = Arc::new(AutoSyncScheduler::new(
                engine,
                remote,
                BranchId(req.local_branch),
                BranchId(req.remote_branch),
                policy.clone(),
                opts,
            ));
            if let Some(prev) = cluster.auto_sync.lock().take() {
                prev.stop();
            }
            if req.start_background {
                sched.start_background(Some(st.core.ver().feed_hub().clone()));
            }
            let stats = sched.stats();
            *cluster.auto_sync.lock() = Some(sched);
            Ok(json!({
                "configured": true,
                "policy": policy,
                "stats": stats,
            }))
        })
        .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn auto_sync_trigger(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = auth_cluster_or_admin(&state, &headers) {
        return resp.into_response();
    }
    let Some(cluster) = state.cluster.clone() else {
        return ApiError(FsError::NotSupported).into_response();
    };
    match state
        .dispatcher
        .run(move || {
            let sched = cluster
                .auto_sync
                .lock()
                .clone()
                .ok_or_else(|| FsError::InvalidArgument("auto-sync not configured".into()))?;
            let outcome = sched.run_once(now_unix_ns())?;
            Ok(json!({
                "outcome": outcome,
                "stats": sched.stats(),
            }))
        })
        .await
    {
        Ok(v) => (StatusCode::OK, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}
