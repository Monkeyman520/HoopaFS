use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use fs_core::{
    CapabilitySet, ContainmentPolicy, OverlayCopyUpMode, PortabilityProfile, QuotaConfig,
    ThrottleConfig, VolumeId, WorkspaceId,
};
use serde::Deserialize;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;

use crate::fuse_mgr::MountFuseReq;
use crate::http::middleware::{ApiError, auth_admin};
use crate::state::DaemonState;
use crate::workspace_registry::{
    CreateManagedWorkspaceReq, CreateOverlayWorkspaceReq, CreatePassthroughWorkspaceReq,
    CreatePortableRoWorkspaceReq, OverlayLowerSpec,
};

#[derive(Deserialize)]
pub struct InitVolumeReq {
    pub volume_id: u64,
    pub root_mode: Option<u32>,
}

#[derive(Deserialize)]
pub struct CreateWorkspaceBody {
    pub workspace_id: Option<u64>,
    pub volume_id: u64,
    pub branch_id: u64,
    #[serde(default)]
    pub portable: bool,
    pub capabilities: Option<CapabilitySet>,
    pub quota: Option<QuotaConfig>,
    #[serde(default)]
    pub ephemeral: bool,
    #[serde(default)]
    pub throttle: Option<ThrottleConfig>,
}

#[derive(Deserialize)]
pub struct CreateOverlayBody {
    pub workspace_id: Option<u64>,
    pub upper_volume_id: Option<u64>,
    pub lower: OverlayLowerSpec,
    #[serde(default)]
    pub full_copy_up: bool,
    #[serde(default)]
    pub portable: bool,
    pub capabilities: Option<CapabilitySet>,
    pub quota: Option<QuotaConfig>,
    #[serde(default)]
    pub ephemeral: bool,
    #[serde(default)]
    pub throttle: Option<ThrottleConfig>,
}

#[derive(Deserialize)]
pub struct CreatePortableMountBody {
    pub workspace_id: Option<u64>,
    pub upper_volume_id: Option<u64>,
    pub path: std::path::PathBuf,
    #[serde(default)]
    pub selector: Option<fs_image::ImageViewSelector>,
    #[serde(default)]
    pub portable: bool,
    pub quota: Option<QuotaConfig>,
}

#[derive(Deserialize)]
pub struct CreatePassthroughBody {
    pub workspace_id: Option<u64>,
    pub host_root: std::path::PathBuf,
    #[serde(default)]
    pub containment_policy: ContainmentPolicy,
    #[serde(default)]
    pub portable: bool,
    pub capabilities: Option<CapabilitySet>,
    pub quota: Option<QuotaConfig>,
    #[serde(default)]
    pub throttle: Option<ThrottleConfig>,
    #[serde(default)]
    pub ephemeral: bool,
}

#[derive(Deserialize)]
pub struct SetThrottleBody {
    #[serde(default)]
    pub throttle: Option<ThrottleConfig>,
}
#[derive(Deserialize)]
pub struct IssueTokenBody {
    pub workspace_id: u64,
    pub capabilities: Option<CapabilitySet>,
    pub caller_identity: String,
    pub ttl_secs: Option<u64>,
}

pub async fn health(State(state): State<Arc<DaemonState>>, headers: HeaderMap) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    (
        StatusCode::OK,
        Json(json!({
            "status": "ok",
            "workspaces": state.workspaces.list().len(),
            "fuse_mounts": state.fuse_mgr.list().len(),
            "blocking_permits_available": state.dispatcher.available_permits(),
        })),
    )
        .into_response()
}

pub async fn init_volume(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<InitVolumeReq>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let (br, commit) = st
                .core
                .init_volume(VolumeId(req.volume_id), req.root_mode.unwrap_or(0o755))?;
            Ok(json!({
                "volume_id": req.volume_id,
                "branch_id": br.0,
                "commit_id": commit.0,
            }))
        })
        .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn list_workspaces(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    (StatusCode::OK, Json(state.workspaces.list())).into_response()
}

pub async fn create_workspace(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<CreateWorkspaceBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.create_managed(CreateManagedWorkspaceReq {
                workspace_id: req.workspace_id,
                volume_id: req.volume_id,
                branch_id: req.branch_id,
                portability: if req.portable {
                    PortabilityProfile::Portable
                } else {
                    PortabilityProfile::Native
                },
                capabilities: req.capabilities.unwrap_or_else(CapabilitySet::read_write),
                quota: req.quota.unwrap_or_default(),
                ephemeral: req.ephemeral,
            })?;
            if let Some(t) = req.throttle {
                st.workspaces
                    .set_workspace_throttle(entry.workspace.id, Some(t))?;
            }
            Ok(json!({
                "workspace_id": entry.workspace.id.0,
                "volume_id": entry.workspace.volume_id.0,
                "branch_id": entry.workspace.branch_id.0,
                "capabilities": entry.provider.capabilities(),
            }))
        })
        .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn create_overlay(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<CreateOverlayBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st.workspaces.create_overlay(CreateOverlayWorkspaceReq {
                workspace_id: req.workspace_id,
                upper_volume_id: req.upper_volume_id,
                lower: req.lower,
                copy_up_mode: if req.full_copy_up {
                    OverlayCopyUpMode::FullCopyUp
                } else {
                    OverlayCopyUpMode::ExtentCopyUp
                },
                portability: if req.portable {
                    PortabilityProfile::Portable
                } else {
                    PortabilityProfile::Native
                },
                capabilities: req.capabilities.unwrap_or_else(CapabilitySet::read_write),
                quota: req.quota.unwrap_or_default(),
                ephemeral: req.ephemeral,
            })?;
            if let Some(t) = req.throttle {
                st.workspaces
                    .set_workspace_throttle(entry.workspace.id, Some(t))?;
            }
            Ok(json!({
                "workspace_id": entry.workspace.id.0,
                "volume_id": entry.workspace.volume_id.0,
                "branch_id": entry.workspace.branch_id.0,
                "lower_origin": entry.lower_origin,
                "capabilities": entry.provider.capabilities(),
            }))
        })
        .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn create_portable_mount(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<CreatePortableMountBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st
                .workspaces
                .create_portable_ro(CreatePortableRoWorkspaceReq {
                    workspace_id: req.workspace_id,
                    upper_volume_id: req.upper_volume_id,
                    path: req.path,
                    selector: req.selector,
                    portability: if req.portable {
                        PortabilityProfile::Portable
                    } else {
                        PortabilityProfile::Native
                    },
                    quota: req.quota.unwrap_or_default(),
                })?;
            Ok(json!({
                "workspace_id": entry.workspace.id.0,
                "volume_id": entry.workspace.volume_id.0,
                "branch_id": entry.workspace.branch_id.0,
                "lower_origin": entry.lower_origin,
                "read_only": true,
            }))
        })
        .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn create_passthrough_workspace(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<CreatePassthroughBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || {
            let entry = st
                .workspaces
                .create_passthrough(CreatePassthroughWorkspaceReq {
                    workspace_id: req.workspace_id,
                    host_root: req.host_root,
                    containment_policy: req.containment_policy,
                    portability: if req.portable {
                        PortabilityProfile::Portable
                    } else {
                        PortabilityProfile::Native
                    },
                    capabilities: req.capabilities.unwrap_or_else(CapabilitySet::read_write),
                    quota: req.quota.unwrap_or_default(),
                    throttle: req.throttle,
                    ephemeral: req.ephemeral,
                })?;
            Ok(json!({
                "workspace_id": entry.workspace.id.0,
                "is_passthrough": entry.is_passthrough,
                "containment_level": entry.containment_level,
                "capabilities": entry.provider.capabilities(),
            }))
        })
        .await
    {
        Ok(v) => (StatusCode::CREATED, Json(v)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn set_pool_throttle(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<SetThrottleBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    state.workspaces.set_pool_throttle(req.throttle);
    (StatusCode::OK, Json(json!({ "pool_throttle": req.throttle }))).into_response()
}

pub async fn set_workspace_throttle(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
    Json(req): Json<SetThrottleBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    match state
        .workspaces
        .set_workspace_throttle(WorkspaceId(id), req.throttle)
    {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({ "workspace_id": id, "throttle": req.throttle })),
        )
            .into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}
pub async fn delete_workspace(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    match state.workspaces.remove(WorkspaceId(id)) {
        Ok(()) => (StatusCode::OK, Json(json!({ "removed": id }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn issue_token(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<IssueTokenBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let entry = match state.workspaces.get(WorkspaceId(req.workspace_id)) {
        Ok(e) => e,
        Err(e) => return ApiError(e).into_response(),
    };
    let req_caps = req.capabilities.unwrap_or(entry.workspace.capabilities);
    let clamped_caps = CapabilitySet {
        read: req_caps.read && entry.workspace.capabilities.read,
        write: req_caps.write && entry.workspace.capabilities.write,
        create: req_caps.create && entry.workspace.capabilities.create,
        delete: req_caps.delete && entry.workspace.capabilities.delete,
        version_admin: req_caps.version_admin && entry.workspace.capabilities.version_admin,
    };
    let issued = state.tokens.issue_with_ttl(
        WorkspaceId(req.workspace_id),
        clamped_caps,
        req.caller_identity,
        req.ttl_secs.map(std::time::Duration::from_secs),
    );
    (
        StatusCode::CREATED,
        Json(json!({
            "token_id": issued.token_id,
            "token": issued.secret,
            "workspace_id": issued.workspace_id.0,
            "session_id": issued.session_id.0,
        })),
    )
        .into_response()
}

pub async fn revoke_token(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    match state.tokens.revoke(id) {
        Ok(()) => (StatusCode::OK, Json(json!({ "revoked_token_id": id }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn list_fuse_mounts(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    (StatusCode::OK, Json(state.fuse_mgr.list())).into_response()
}

pub async fn mount_fuse(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<MountFuseReq>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || st.fuse_mgr.mount(req))
        .await
    {
        Ok(info) => (StatusCode::CREATED, Json(info)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn unmount_fuse(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let st = Arc::clone(&state);
    match state
        .dispatcher
        .run(move || st.fuse_mgr.unmount(id))
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({ "unmounted": id }))).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}

pub async fn stage6_capabilities(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    (StatusCode::OK, Json(state.stage6_capabilities_json())).into_response()
}

pub async fn stage6_metrics(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    (StatusCode::OK, Json(state.stage6_metrics_json())).into_response()
}

#[derive(Deserialize)]
pub struct ProbeExternalMountBody {
    pub path: PathBuf,
    #[serde(default)]
    pub protocol: Option<fs_storage::ExternalMountProtocol>,
}

pub async fn stage6_probe_external_mount(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Json(req): Json<ProbeExternalMountBody>,
) -> Response {
    if let Err(e) = auth_admin(&state, &headers) {
        return e.into_response();
    }
    let proto = req.protocol.unwrap_or(fs_storage::ExternalMountProtocol::Nfs);
    let path = req.path;
    match state
        .dispatcher
        .run(move || Ok(fs_storage::probe_external_mount(&path, proto)))
        .await
    {
        Ok(probe) => (StatusCode::OK, Json(probe)).into_response(),
        Err(e) => ApiError(e).into_response(),
    }
}
