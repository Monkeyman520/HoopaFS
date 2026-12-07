pub mod control_plane;
pub mod data_plane;
pub mod middleware;

use axum::Router;
use axum::routing::{delete, get, post, put};
use std::sync::Arc;

use crate::mcp::mcp_http_handler;
use crate::state::DaemonState;

/// Builds the unified `Axum` HTTP router combining data-plane routes, control-plane
/// admin routes, and the Streamable HTTP MCP endpoint over one authoritative `DaemonState`
/// (`INV-013`, Wave 2.3).
pub fn build_router(state: Arc<DaemonState>) -> Router {
    Router::new()
        // Data plane (CapabilityToken Bearer auth)
        .route(
            "/v1/fs/file",
            get(data_plane::get_file)
                .put(data_plane::put_file)
                .delete(data_plane::delete_file),
        )
        .route("/v1/fs/stat", get(data_plane::stat_path))
        .route("/v1/fs/list", get(data_plane::list_dir))
        .route("/v1/fs/mkdir", post(data_plane::mkdir_path))
        .route("/v1/fs/rename", post(data_plane::rename_path))
        .route("/v1/fs/symlink", post(data_plane::symlink_path))
        .route("/v1/fs/batch", post(data_plane::apply_batch_http))
        .route("/v1/fs/link", post(data_plane::link_path))
        .route("/v1/fs/punch-hole", post(data_plane::punch_hole_path))
        .route(
            "/v1/fs/xattr",
            get(data_plane::get_xattr)
                .put(data_plane::put_xattr)
                .delete(data_plane::delete_xattr),
        )
        .route("/v1/version/commits/watch", get(data_plane::watch_commits))
        .route("/v1/version/snapshots", post(data_plane::create_snapshot))
        .route(
            "/v1/version/checkpoints",
            post(data_plane::create_checkpoint),
        )
        .route(
            "/v1/version/checkpoints/{id}/rollback",
            post(data_plane::rollback_checkpoint),
        )
        .route("/v1/version/branches", post(data_plane::create_branch))
        .route("/v1/version/rollback", post(data_plane::rollback_branch))
        // Unified Streamable HTTP MCP endpoint (CapabilityToken Bearer auth)
        .route("/mcp", post(mcp_http_handler))
        // Control plane (Admin Bearer auth)
        .route("/v1/admin/health", get(control_plane::health))
        .route("/v1/admin/volumes", post(control_plane::init_volume))
        .route(
            "/v1/admin/workspaces",
            get(control_plane::list_workspaces).post(control_plane::create_workspace),
        )
        .route("/v1/admin/overlays", post(control_plane::create_overlay))
        .route(
            "/v1/admin/workspaces/passthrough",
            post(control_plane::create_passthrough_workspace),
        )
        .route(
            "/v1/admin/throttle/pool",
            put(control_plane::set_pool_throttle),
        )
        .route(
            "/v1/admin/workspaces/{id}/throttle",
            put(control_plane::set_workspace_throttle),
        )
        .route(
            "/v1/admin/portable-mounts",
            post(control_plane::create_portable_mount),
        )
        .route(
            "/v1/admin/workspaces/{id}",
            delete(control_plane::delete_workspace),
        )
        .route("/v1/admin/tokens", post(control_plane::issue_token))
        .route("/v1/admin/tokens/{id}", delete(control_plane::revoke_token))
        .route(
            "/v1/admin/fuse/mounts",
            get(control_plane::list_fuse_mounts).post(control_plane::mount_fuse),
        )
        .route(
            "/v1/admin/fuse/mounts/{id}",
            delete(control_plane::unmount_fuse),
        )
        .with_state(state)
}
