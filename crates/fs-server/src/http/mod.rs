pub mod cluster_plane;
pub mod control_plane;
pub mod data_plane;
pub mod middleware;
pub mod sync_plane;

use axum::Router;
use axum::routing::{delete, get, post, put};
use std::sync::Arc;

use crate::mcp::{mcp_http_handler, mcp_sse_handler};
use crate::state::DaemonState;

/// Builds the unified `Axum` HTTP router combining data-plane routes, control-plane
/// admin routes, sync/merge/SSE endpoints, and the Streamable HTTP MCP endpoint over one
/// authoritative `DaemonState` (`INV-013`).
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
        .route(
            "/v1/version/commits/stream",
            get(sync_plane::stream_commits_sse),
        )
        .route("/v1/version/diff", get(sync_plane::diff_versions_http))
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
        // Staged 3-way merge endpoints (VER-010, VER-011, INV-016)
        .route("/v1/merge", get(sync_plane::merge_list_http))
        .route("/v1/merge/begin", post(sync_plane::merge_begin_http))
        .route("/v1/merge/{id}", get(sync_plane::merge_get_http))
        .route(
            "/v1/merge/{id}/resolve",
            post(sync_plane::merge_resolve_http),
        )
        .route(
            "/v1/merge/{id}/commit",
            post(sync_plane::merge_commit_http),
        )
        .route("/v1/merge/{id}/abort", post(sync_plane::merge_abort_http))
        // Cross-device resumable sync endpoints (SYN-003..008, SYN-012, INV-015)
        .route("/v1/sync/negotiate", post(sync_plane::sync_negotiate))
        .route("/v1/sync/blobs/check", post(sync_plane::sync_check_blobs))
        .route("/v1/sync/blobs/stage", post(sync_plane::sync_stage_blob))
        .route("/v1/sync/blobs/retire", post(sync_plane::sync_retire_blobs))
        .route("/v1/sync/blobs/{id}", get(sync_plane::sync_fetch_blob))
        .route(
            "/v1/sync/commits/{id}",
            get(sync_plane::sync_fetch_commit_tree),
        )
        .route("/v1/sync/commits/stage", post(sync_plane::sync_stage_commit))
        .route("/v1/sync/branches/{id}", get(sync_plane::sync_fetch_branch))
        .route(
            "/v1/sync/delta/fastcdc/chunks",
            post(sync_plane::sync_fastcdc_chunks),
        )
        .route(
            "/v1/sync/delta/fastcdc/apply",
            post(sync_plane::sync_apply_fastcdc_delta),
        )
        .route(
            "/v1/sync/delta/rsync/signatures",
            post(sync_plane::sync_rsync_signatures),
        )
        .route(
            "/v1/sync/delta/rsync/apply",
            post(sync_plane::sync_apply_rsync_delta),
        )
        .route("/v1/sync/publish", post(sync_plane::sync_publish))
        .route(
            "/v1/sync/checkpoints/{id}",
            get(sync_plane::sync_get_checkpoint).put(sync_plane::sync_put_checkpoint),
        )
        // Stage 7 internal cluster RPCs + control/lease/shard/GC + bidirectional/auto sync
        .route("/internal/cluster/rpc", post(cluster_plane::internal_rpc))
        .route("/internal/cluster/frame", post(cluster_plane::internal_frame))
        .route("/v1/cluster/status", get(cluster_plane::cluster_status))
        .route("/v1/cluster/shards", get(cluster_plane::get_shards))
        .route("/v1/cluster/shards/assign", post(cluster_plane::assign_shard))
        .route("/v1/cluster/leases/acquire", post(cluster_plane::acquire_lease))
        .route("/v1/cluster/leases/renew", post(cluster_plane::renew_lease))
        .route("/v1/cluster/leases/revoke", post(cluster_plane::revoke_lease))
        .route("/v1/cluster/gc/collect", post(cluster_plane::gc_collect))
        .route("/v1/sync/bidirectional", post(cluster_plane::sync_bidirectional))
        .route("/v1/sync/auto/status", get(cluster_plane::auto_sync_status))
        .route("/v1/sync/auto/configure", post(cluster_plane::auto_sync_configure))
        .route("/v1/sync/auto/trigger", post(cluster_plane::auto_sync_trigger))
        // Unified Streamable HTTP MCP endpoint (CapabilityToken Bearer auth)
        .route("/mcp", post(mcp_http_handler).get(mcp_sse_handler))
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
        .route(
            "/v1/admin/audit/events",
            get(sync_plane::admin_audit_events),
        )
        .route(
            "/v1/admin/audit/verify",
            post(sync_plane::admin_audit_verify),
        )
        .route(
            "/v1/admin/mounts/capabilities",
            get(sync_plane::admin_mount_capabilities),
        )
        .route(
            "/v1/admin/mounts",
            get(sync_plane::admin_list_mounts).post(sync_plane::admin_start_mount),
        )
        .route(
            "/v1/admin/capabilities",
            get(control_plane::stage6_capabilities),
        )
        .route(
            "/v1/admin/stage6/metrics",
            get(control_plane::stage6_metrics),
        )
        .route(
            "/v1/admin/stage6/external-mount/probe",
            post(control_plane::stage6_probe_external_mount),
        )
        .route(
            "/v1/admin/mounts/{id}",
            delete(sync_plane::admin_stop_mount),
        )
        .with_state(state)
}
