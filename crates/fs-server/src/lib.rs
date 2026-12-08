pub mod auth;
pub mod fuse_mgr;
pub mod http;
pub mod mcp;
pub mod runtime;
pub mod state;
pub mod sync_client;
pub mod workspace_registry;

pub use auth::{IssuedToken, TokenPrincipal, TokenStore};
pub use fuse_mgr::{FuseMountInfo, FuseMountManager, MountFuseReq};
pub use http::build_router;
pub use runtime::BlockingDispatcher;
pub use state::{ClusterServerRuntime, DaemonState, ServerConfig};
pub use sync_client::HttpSyncTransport;
pub use workspace_registry::{
    CreateManagedWorkspaceReq, CreateOverlayWorkspaceReq, CreatePassthroughWorkspaceReq,
    CreatePortableRoWorkspaceReq,
    OverlayLowerSpec, WorkspaceEntry,
    WorkspaceRegistry, WorkspaceSummary,
};
