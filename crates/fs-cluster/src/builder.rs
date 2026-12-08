use fs_core::{
    CoreConfig, DurabilityMode, FencingToken, FilesystemProfile, FsResult, HoopaCore,
    LayoutConfig, NodeId, PoolId, PoolReservesConfig, ReadConsistency, ReaderPinRegistry,
    ShardId, SharedBlobStore, SharedMetadataStore, Stage7ClusterRequirements,
};
use fs_storage::{
    MemoryDurabilityDevice, RouteDMetadataStore,
};
use std::path::Path;
use std::sync::Arc;

use crate::dataplane::quorum_chunk::{ChunkNodeStore, QuorumChunkDataPlane, QuorumConfig};
use crate::dataplane::shared_object::SharedObjectDataPlane;
use crate::gc::FencedGc;
use crate::lease::LeaseManager;
use crate::raft::{
    FileRaftStorage, InMemoryRaftStorage, RaftConfig, RaftMetadataGroup, RaftStorage,
};
use crate::shard::{ShardNodeMux, ShardedMetadataRouter};
use crate::transport::ClusterTransport;
use crate::LeaseClock;

/// Distributed blob topology selected for a Stage 7 cluster node (`ADR-0018`, `ST-014`).
#[derive(Clone)]
pub enum DataPlaneMode {
    SharedObject {
        inner: SharedBlobStore,
        cache_cap_bytes: usize,
    },
    QuorumChunk {
        peers: Vec<NodeId>,
        config: QuorumConfig,
    },
}

/// Configuration for opening a Stage 7 clustered `HoopaCore` node without imposing any
/// Raft or network overhead on Standalone/Embedded pools (`T0007`).
#[derive(Debug, Clone)]
pub struct ClusterNodeConfig {
    pub node_id: NodeId,
    pub pool_id: PoolId,
    pub profile: FilesystemProfile,
    pub durability: DurabilityMode,
    pub reserves: PoolReservesConfig,
    pub layout: LayoutConfig,
    pub l1_cache_bytes: usize,
    pub shard_count: u32,
    pub voters: Vec<NodeId>,
    pub lease_ttl_ms: u64,
    pub read_consistency: ReadConsistency,
    pub initial_token: FencingToken,
    pub checkpoint_every: usize,
}

impl Default for ClusterNodeConfig {
    fn default() -> Self {
        Self {
            node_id: NodeId(1),
            pool_id: PoolId(1),
            profile: FilesystemProfile::DurableStorage,
            durability: DurabilityMode::Durable,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig::default(),
            l1_cache_bytes: 16 * 1024 * 1024,
            shard_count: 1,
            voters: vec![NodeId(1)],
            lease_ttl_ms: 5_000,
            read_consistency: ReadConsistency::Linearizable,
            initial_token: FencingToken(1),
            checkpoint_every: 64,
        }
    }
}

/// Assembled Stage 7 cluster node handle wrapping `HoopaCore`, shard multiplexer, router,
/// leases, optional chunk store, data plane, and fenced GC.
pub struct ClusterPoolHandle {
    pub core: Arc<HoopaCore>,
    pub mux: Arc<ShardNodeMux>,
    pub router: Arc<ShardedMetadataRouter>,
    pub leases: Arc<LeaseManager>,
    pub groups: Vec<Arc<RaftMetadataGroup>>,
    pub shared_dp: Option<Arc<SharedObjectDataPlane>>,
    pub quorum_dp: Option<Arc<QuorumChunkDataPlane>>,
    pub chunk_store: Option<Arc<ChunkNodeStore>>,
    pub pins: Arc<ReaderPinRegistry>,
    pub fenced_gc: Arc<FencedGc>,
}

/// Opens a Stage 7 cluster pool node, validating `FilesystemProfile::validate_stage7`
/// upfront (`INV-025`) before returning `HoopaCore` + cluster runtime components.
pub fn open_cluster_pool(
    cfg: ClusterNodeConfig,
    data_plane: DataPlaneMode,
    transport: Arc<dyn ClusterTransport>,
    clock: Arc<dyn LeaseClock>,
    data_dir: Option<&Path>,
) -> FsResult<ClusterPoolHandle> {
    let shard_count = cfg.shard_count.max(1);
    let mux = Arc::new(ShardNodeMux::new(cfg.node_id, cfg.pool_id, shard_count));
    let shared_leases = Arc::new(LeaseManager::new(clock.clone()));
    let mut groups = Vec::with_capacity(shard_count as usize);

    for sid in 0..shard_count {
        let shard_id = ShardId(sid as u64);
        let mut rcfg = RaftConfig::new(cfg.node_id, shard_id);
        rcfg.election_timeout_base_ticks = 6 + (cfg.node_id.0 as usize * 2);
        rcfg.heartbeat_interval_ticks = 2;

        let (storage, meta): (Arc<dyn RaftStorage>, Arc<RouteDMetadataStore>) =
            if let Some(root) = data_dir {
                let sdir = root.join(format!("shard_{sid}"));
                let raft_dir = sdir.join("raft");
                let meta_dir = sdir.join("meta");
                let st = Arc::new(FileRaftStorage::open(&raft_dir)?);
                let m = Arc::new(RouteDMetadataStore::open_dir(
                    &meta_dir,
                    cfg.pool_id,
                    cfg.durability,
                    cfg.checkpoint_every.max(1),
                )?);
                (st, m)
            } else {
                let st = Arc::new(InMemoryRaftStorage::new());
                let dev = Arc::new(MemoryDurabilityDevice::new());
                let m = Arc::new(RouteDMetadataStore::open_with_device(
                    cfg.pool_id,
                    dev,
                    cfg.durability,
                    cfg.checkpoint_every.max(1),
                )?);
                (st, m)
            };

        let leases = if sid == 0 {
            shared_leases.clone()
        } else {
            Arc::new(LeaseManager::new(clock.clone()))
        };
        let group = Arc::new(RaftMetadataGroup::open(
            rcfg,
            cfg.voters.clone(),
            storage,
            meta,
            leases,
            transport.clone(),
        )?);
        if cfg.voters.len() <= 1 {
            for _ in 0..16 {
                group.step_and_flush();
                if group.leader_id().is_some() {
                    break;
                }
            }
        }
        mux.add_shard(group.clone());
        groups.push(group);
    }

    let seed_nodes = if cfg.voters.is_empty() {
        vec![cfg.node_id]
    } else {
        cfg.voters.clone()
    };
    let router = Arc::new(
        ShardedMetadataRouter::new(cfg.node_id, cfg.pool_id, seed_nodes, transport.clone())
            .with_consistency(cfg.read_consistency)
            .with_lease_ttl_ms(cfg.lease_ttl_ms)
            .with_local_mux(mux.clone()),
    );
    let meta_store: SharedMetadataStore = router.clone();

    let mut chunk_store: Option<Arc<ChunkNodeStore>> = None;
    let mut shared_dp: Option<Arc<SharedObjectDataPlane>> = None;
    let mut quorum_dp: Option<Arc<QuorumChunkDataPlane>> = None;
    let mut reqs = Stage7ClusterRequirements {
        require_remote_metadata: true,
        require_leases_and_fencing: true,
        require_consensus_ha: cfg.voters.len() > 1,
        require_sharding: shard_count > 1,
        require_quorum_data: false,
    };

    let blob_store: SharedBlobStore = match data_plane {
        DataPlaneMode::SharedObject {
            inner,
            cache_cap_bytes,
        } => {
            let dp = Arc::new(SharedObjectDataPlane::new(
                inner,
                cache_cap_bytes,
                cfg.initial_token,
                None,
            ));
            shared_dp = Some(dp.clone());
            dp
        }
        DataPlaneMode::QuorumChunk { peers, config } => {
            reqs.require_quorum_data = true;
            let cs = Arc::new(ChunkNodeStore::new(cfg.node_id));
            mux.set_chunk_store(cs.clone());
            chunk_store = Some(cs);
            let qdp = Arc::new(QuorumChunkDataPlane::new(
                cfg.node_id,
                ShardId(0),
                peers,
                config,
                transport,
                cfg.initial_token,
                None,
            )?);
            quorum_dp = Some(qdp.clone());
            qdp
        }
    };

    let meta_caps = meta_store.capabilities();
    let blob_caps = blob_store.capabilities();
    cfg.profile.validate_stage7(&meta_caps, &blob_caps, &reqs)?;

    let core = Arc::new(HoopaCore::new(
        meta_store.clone(),
        blob_store.clone(),
        CoreConfig {
            profile: cfg.profile,
            durability: cfg.durability,
            layout: cfg.layout,
            l1_cache_bytes: cfg.l1_cache_bytes,
            max_concurrent_ops: 128,
        },
    )?);

    let pins = Arc::new(ReaderPinRegistry::new());
    let min_tok = cfg.initial_token;
    let fenced_gc = Arc::new(FencedGc::new(
        meta_store,
        blob_store,
        pins.clone(),
        Arc::new(move |guard| {
            if guard.fencing_token < min_tok {
                Err(fs_core::FsError::StaleLease {
                    lease_id: guard.lease_id.0,
                    fencing_token: guard.fencing_token.0,
                    reason: "fencing token below minimum threshold".into(),
                })
            } else {
                Ok(())
            }
        }),
    ));

    Ok(ClusterPoolHandle {
        core,
        mux,
        router,
        leases: shared_leases,
        groups,
        shared_dp,
        quorum_dp,
        chunk_store,
        pins,
        fenced_gc,
    })
}
