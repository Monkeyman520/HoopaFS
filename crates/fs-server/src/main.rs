use fs_core::{
    CapabilitySet, PortabilityProfile, QuotaConfig, VolumeId,
};
use fs_server::{
    CreateManagedWorkspaceReq, DaemonState, ServerConfig, build_router,
    mcp::run_mcp_stdio,
};
use fs_storage::{MetadataBackendKind, PoolOpenOptions, StorageBackendKind, open_pool};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::BufReader;

fn print_usage() {
    eprintln!(
        "Usage:\n  fs-server serve --pool-dir <path> [--bind 127.0.0.1:8080] [--admin-token <token>]\n  fs-server mcp-stdio --pool-dir <path> [--volume 1]"
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        print_usage();
        std::process::exit(2);
    };

    let mut pool_dir: Option<PathBuf> = None;
    let mut bind_addr = "127.0.0.1:8080".to_string();
    let mut admin_token = std::env::var("HOOPAFS_ADMIN_TOKEN")
        .unwrap_or_else(|_| "hoopa_admin_dev_token".to_string());
    let mut volume_id = 1u64;

    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--pool-dir" if i + 1 < args.len() => {
                pool_dir = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--bind" if i + 1 < args.len() => {
                bind_addr = args[i + 1].clone();
                i += 2;
            }
            "--admin-token" if i + 1 < args.len() => {
                admin_token = args[i + 1].clone();
                i += 2;
            }
            "--volume" if i + 1 < args.len() => {
                volume_id = args[i + 1].parse()?;
                i += 2;
            }
            other => {
                eprintln!("unknown argument: {}", other);
                print_usage();
                std::process::exit(2);
            }
        }
    }

    let pool_path = pool_dir.unwrap_or_else(|| PathBuf::from("./hoopafs-pool"));
    let core = Arc::new(open_pool(
        StorageBackendKind::Pack {
            path: pool_path,
            meta_kind: MetadataBackendKind::RouteD {
                checkpoint_every: 100,
            },
            segment_size_bytes: 0,
        },
        PoolOpenOptions::default(),
    )?);

    let cfg = ServerConfig {
        max_blocking_ops: 64,
        admin_token,
        bind_addr: bind_addr.clone(),
    };
    let state = DaemonState::new(core.clone(), &cfg);

    match cmd {
        "serve" => {
            let app = build_router(state);
            let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
            eprintln!("fs-server listening on {}", listener.local_addr()?);
            axum::serve(listener, app).await?;
        }
        "mcp-stdio" => {
            let (br, _) = core.init_volume(VolumeId(volume_id), 0o755)?;
            let ws = state.workspaces.create_managed(CreateManagedWorkspaceReq {
                workspace_id: Some(1),
                volume_id,
                branch_id: br.0,
                portability: PortabilityProfile::Native,
                capabilities: CapabilitySet::read_write(),
                quota: QuotaConfig::default(),
                ephemeral: false,
            })?;
            let tok = state.tokens.issue(
                ws.workspace.id,
                CapabilitySet::read_write(),
                "mcp-stdio-local",
            );
            let principal = state.tokens.authenticate(&tok.secret)?;
            run_mcp_stdio(
                state,
                principal,
                BufReader::new(tokio::io::stdin()),
                tokio::io::stdout(),
            )
            .await?;
        }
        _ => {
            print_usage();
            std::process::exit(2);
        }
    }
    Ok(())
}
