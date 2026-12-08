//! HoopaFS Stage 7 distributed metadata, lease/fencing, Sans-I/O Raft HA,
//! sharding, distributed data plane, and fenced GC (`fs-cluster`).

pub mod builder;
pub mod coherence;
pub mod dataplane;
pub mod gc;
pub mod lease;
pub mod raft;
pub mod remote_meta;
pub mod shard;
pub mod transport;

pub use builder::{ClusterNodeConfig, ClusterPoolHandle, DataPlaneMode, open_cluster_pool};
pub use coherence::ClusterCoherenceClient;
pub use dataplane::quorum_chunk::{ChunkNodeStore, QuorumChunkDataPlane, QuorumConfig};
pub use dataplane::shared_object::{DataPlaneLeaseValidator, SharedObjectDataPlane};
pub use gc::{FencedGc, GcLeaseValidator};
pub use lease::{LeaseClock, LeaseManager, ManualLeaseClock, SystemLeaseClock, lease_record_to_grant};
pub use raft::{
    FileRaftStorage, InMemoryRaftStorage, RaftAction, RaftClusterHarness, RaftConfig, RaftCore,
    RaftEvent, RaftHardState, RaftLogEntry, RaftMetadataGroup, RaftSnapshot, RaftSnapshotMeta,
    RaftStorage, Role,
};
pub use remote_meta::{RemoteMetadataBackend, RemoteMetadataServer};
pub use shard::{ShardNodeMux, ShardedMetadataRouter};
pub use transport::{
    ChunkRpc, ClusterHandler, ClusterRpcRequest, ClusterRpcResponse, ClusterTransport,
    FaultNetworkPolicy, HCLF_MAGIC, HttpClusterTransport, InMemoryFaultTransport, MetaMutateOp,
    MetaMutateResult, MetaReadOp, MetaReadResult, RaftRpcEnvelope, RaftRpcKind, RaftWireEntry,
    RaftWireEntryKind, TransportTelemetry, cluster_rpc_router, decode_binary_frame,
    encode_binary_frame,
};
