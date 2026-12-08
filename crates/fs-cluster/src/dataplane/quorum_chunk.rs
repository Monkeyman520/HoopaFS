use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, FencingToken, FsError, FsResult, LocationGeneration,
    NodeId, PhysicalLocation, PoolCapacityStats, PoolReservesConfig, ReserveClass, ShardId,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::dataplane::shared_object::DataPlaneLeaseValidator;
use crate::transport::{ChunkRpc, ClusterHandler, ClusterRpcRequest, ClusterRpcResponse, ClusterTransport};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredChunk {
    blake3_hash: [u8; 32],
    fencing_token: FencingToken,
    data: Vec<u8>,
}

/// Per-node chunk storage server participating in [`QuorumChunkDataPlane`].
pub struct ChunkNodeStore {
    node_id: NodeId,
    chunks: Mutex<HashMap<BlobId, StoredChunk>>,
    max_token_seen: Mutex<FencingToken>,
    online: Mutex<bool>,
}

impl ChunkNodeStore {
    pub fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            chunks: Mutex::new(HashMap::new()),
            max_token_seen: Mutex::new(FencingToken(0)),
            online: Mutex::new(true),
        }
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn set_online(&self, up: bool) {
        *self.online.lock() = up;
    }

    pub fn is_online(&self) -> bool {
        *self.online.lock()
    }

    pub fn chunk_count(&self) -> usize {
        self.chunks.lock().len()
    }

    pub fn has_chunk(&self, blob_id: BlobId) -> bool {
        self.chunks.lock().contains_key(&blob_id)
    }

    /// Test helper injecting a 1-byte silent bit-flip on a stored chunk (`E2E 6`).
    pub fn inject_bit_flip(&self, blob_id: BlobId, byte_offset: usize) -> bool {
        if let Some(chunk) = self.chunks.lock().get_mut(&blob_id) {
            if byte_offset < chunk.data.len() {
                chunk.data[byte_offset] ^= 0xFF;
                return true;
            }
        }
        false
    }
}

impl ClusterHandler for ChunkNodeStore {
    fn handle_rpc(&self, _from: NodeId, req: ClusterRpcRequest) -> FsResult<ClusterRpcResponse> {
        if !*self.online.lock() {
            return Err(FsError::Io(format!("chunk node {:?} offline", self.node_id)));
        }
        let ClusterRpcRequest::Chunk(chunk_rpc) = req else {
            return Err(FsError::CapabilityUnsupported(
                "ChunkNodeStore handles only Chunk RPCs".into(),
            ));
        };
        match chunk_rpc {
            ChunkRpc::PutChunk {
                blob_id,
                fencing_token,
                blake3_hash,
                data,
            } => {
                let mut max_tok = self.max_token_seen.lock();
                if fencing_token < *max_tok {
                    return Err(FsError::StaleLease {
                        lease_id: 0,
                        fencing_token: fencing_token.0,
                        reason: format!("fenced by higher token {:?}", *max_tok),
                    });
                }
                if fencing_token > *max_tok {
                    *max_tok = fencing_token;
                }
                let actual = *blake3::hash(&data).as_bytes();
                if actual != blake3_hash {
                    return Err(FsError::CorruptionDetected(
                        "put chunk BLAKE3 digest mismatch".into(),
                    ));
                }
                let size = data.len() as u64;
                self.chunks.lock().insert(
                    blob_id,
                    StoredChunk {
                        blake3_hash,
                        fencing_token,
                        data,
                    },
                );
                Ok(ClusterRpcResponse::ChunkAck { blake3_hash, size })
            }
            ChunkRpc::GetChunk {
                blob_id,
                offset,
                len,
            } => {
                let guard = self.chunks.lock();
                let sc = guard.get(&blob_id).ok_or(FsError::NotFound)?;
                let actual = *blake3::hash(&sc.data).as_bytes();
                if actual != sc.blake3_hash {
                    return Err(FsError::CorruptionDetected(format!(
                        "silent corruption detected on node {:?} for {:?}",
                        self.node_id, blob_id
                    )));
                }
                let start = (offset as usize).min(sc.data.len());
                let end = match len {
                    Some(l) => (start + l).min(sc.data.len()),
                    None => sc.data.len(),
                };
                Ok(ClusterRpcResponse::ChunkBytes {
                    data: sc.data[start..end].to_vec(),
                    blake3_hash: sc.blake3_hash,
                })
            }
            ChunkRpc::DeleteChunk {
                blob_id,
                fencing_token,
            } => {
                let max_tok = *self.max_token_seen.lock();
                if fencing_token < max_tok {
                    return Err(FsError::StaleLease {
                        lease_id: 0,
                        fencing_token: fencing_token.0,
                        reason: format!("gc delete fenced by token {:?}", max_tok),
                    });
                }
                self.chunks.lock().remove(&blob_id);
                Ok(ClusterRpcResponse::Unit)
            }
            ChunkRpc::VerifyChunk { blob_id } => {
                let guard = self.chunks.lock();
                let sc = guard.get(&blob_id).ok_or(FsError::NotFound)?;
                let actual = *blake3::hash(&sc.data).as_bytes();
                if actual != sc.blake3_hash {
                    return Err(FsError::CorruptionDetected(format!(
                        "chunk verification failed on node {:?} for {:?}",
                        self.node_id, blob_id
                    )));
                }
                Ok(ClusterRpcResponse::ChunkAck {
                    blake3_hash: sc.blake3_hash,
                    size: sc.data.len() as u64,
                })
            }
        }
    }
}

/// Configuration for $W$-of-$N$ quorum chunk replication (`ADR-0018`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuorumConfig {
    pub replication_factor_n: usize,
    pub write_quorum_w: usize,
    pub read_quorum_r: usize,
    pub enable_read_repair: bool,
}

impl Default for QuorumConfig {
    fn default() -> Self {
        Self {
            replication_factor_n: 3,
            write_quorum_w: 2,
            read_quorum_r: 2,
            enable_read_repair: true,
        }
    }
}

impl QuorumConfig {
    pub fn validate(&self, available_nodes: usize) -> FsResult<()> {
        if self.replication_factor_n == 0 || available_nodes < self.replication_factor_n {
            return Err(FsError::QuorumUnavailable(format!(
                "replication factor N={} exceeds available nodes {}",
                self.replication_factor_n, available_nodes
            )));
        }
        if self.write_quorum_w <= self.replication_factor_n / 2
            || self.write_quorum_w > self.replication_factor_n
        {
            return Err(FsError::InvalidArgument(format!(
                "write quorum W={} must satisfy N/2 < W <= N (N={})",
                self.write_quorum_w, self.replication_factor_n
            )));
        }
        Ok(())
    }
}

/// Multi-node quorum chunk `BlobStore` (`ST-014` Data) providing $W$-of-$N$ writes,
/// BLAKE3 digest verification, shard-aware replica placement, failover reads, and read-repair.
pub struct QuorumChunkDataPlane {
    client_id: NodeId,
    shard_id: ShardId,
    nodes: Vec<NodeId>,
    config: QuorumConfig,
    transport: Arc<dyn ClusterTransport>,
    active_token: Mutex<FencingToken>,
    lease_validator: Option<DataPlaneLeaseValidator>,
    next_blob_id: AtomicU64,
    blob_hashes: Mutex<HashMap<BlobId, [u8; 32]>>,
    blob_sizes: Mutex<HashMap<BlobId, u64>>,
    reserves: PoolReservesConfig,
    read_repairs: AtomicU64,
}

impl QuorumChunkDataPlane {
    pub fn new(
        client_id: NodeId,
        shard_id: ShardId,
        nodes: Vec<NodeId>,
        config: QuorumConfig,
        transport: Arc<dyn ClusterTransport>,
        initial_token: FencingToken,
        lease_validator: Option<DataPlaneLeaseValidator>,
    ) -> FsResult<Self> {
        config.validate(nodes.len())?;
        Ok(Self {
            client_id,
            shard_id,
            nodes,
            config,
            transport,
            active_token: Mutex::new(initial_token),
            lease_validator,
            next_blob_id: AtomicU64::new(1),
            blob_hashes: Mutex::new(HashMap::new()),
            blob_sizes: Mutex::new(HashMap::new()),
            reserves: PoolReservesConfig::default(),
            read_repairs: AtomicU64::new(0),
        })
    }

    pub fn set_fencing_token(&self, token: FencingToken) {
        *self.active_token.lock() = token;
    }

    pub fn read_repairs(&self) -> u64 {
        self.read_repairs.load(Ordering::Relaxed)
    }

    /// Deterministic shard-aware replica placement of size `N`.
    pub fn replicas_for_blob(&self, blob_id: BlobId) -> Vec<NodeId> {
        let len = self.nodes.len();
        let start = ((self.shard_id.0.wrapping_add(blob_id.0)) as usize) % len;
        (0..self.config.replication_factor_n)
            .map(|i| self.nodes[(start + i) % len])
            .collect()
    }

    fn check_fencing(&self) -> FsResult<FencingToken> {
        let tok = *self.active_token.lock();
        if let Some(ref v) = self.lease_validator {
            v(tok)?;
        }
        Ok(tok)
    }

    /// Reads and verifies by `BlobId`, failing over across replicas and repairing corrupted nodes.
    pub fn read_blob_by_id(&self, blob_id: BlobId, offset: u64, len: Option<usize>) -> FsResult<Bytes> {
        let replicas = self.replicas_for_blob(blob_id);
        let expected_hash = self.blob_hashes.lock().get(&blob_id).copied();
        let mut corrupt_replicas = Vec::new();
        let mut healthy: Option<(NodeId, Vec<u8>, [u8; 32])> = None;

        for node in &replicas {
            let res = self.transport.send_rpc(
                self.client_id,
                *node,
                ClusterRpcRequest::Chunk(ChunkRpc::GetChunk {
                    blob_id,
                    offset: 0,
                    len: None,
                }),
            );
            match res {
                Ok(ClusterRpcResponse::ChunkBytes { data, blake3_hash }) => {
                    let actual = *blake3::hash(&data).as_bytes();
                    let matches_expected = expected_hash.map(|h| h == actual).unwrap_or(true);
                    if actual == blake3_hash && matches_expected {
                        if healthy.is_none() {
                            healthy = Some((*node, data, blake3_hash));
                        }
                    } else {
                        corrupt_replicas.push(*node);
                    }
                }
                Err(FsError::CorruptionDetected(_)) => {
                    corrupt_replicas.push(*node);
                }
                _ => {}
            }
        }

        let Some((_good_node, full_data, good_hash)) = healthy else {
            return Err(FsError::QuorumUnavailable(format!(
                "no healthy replica available for {:?}",
                blob_id
            )));
        };

        if self.config.enable_read_repair && !corrupt_replicas.is_empty() {
            let tok = *self.active_token.lock();
            for bad_node in corrupt_replicas {
                if self
                    .transport
                    .send_rpc(
                        self.client_id,
                        bad_node,
                        ClusterRpcRequest::Chunk(ChunkRpc::PutChunk {
                            blob_id,
                            fencing_token: tok,
                            blake3_hash: good_hash,
                            data: full_data.clone(),
                        }),
                    )
                    .is_ok()
                {
                    self.read_repairs.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let start = (offset as usize).min(full_data.len());
        let end = match len {
            Some(l) => (start + l).min(full_data.len()),
            None => full_data.len(),
        };
        Ok(Bytes::copy_from_slice(&full_data[start..end]))
    }

    pub fn delete_blob_by_id(&self, blob_id: BlobId, fencing_token: FencingToken) -> FsResult<()> {
        if let Some(ref v) = self.lease_validator {
            v(fencing_token)?;
        }
        let replicas = self.replicas_for_blob(blob_id);
        let mut acks = 0usize;
        for node in replicas {
            if self
                .transport
                .send_rpc(
                    self.client_id,
                    node,
                    ClusterRpcRequest::Chunk(ChunkRpc::DeleteChunk {
                        blob_id,
                        fencing_token,
                    }),
                )
                .is_ok()
            {
                acks += 1;
            }
        }
        if acks == 0 {
            return Err(FsError::QuorumUnavailable(format!(
                "failed to delete {:?} on any replica",
                blob_id
            )));
        }
        self.blob_hashes.lock().remove(&blob_id);
        self.blob_sizes.lock().remove(&blob_id);
        Ok(())
    }
}

impl BlobStore for QuorumChunkDataPlane {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: true,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: false,
            supports_snapshots: true,
            supports_remote_blob: true,
            supports_leases_and_fencing: true,
            supports_quorum_data: true,
            ..Default::default()
        }
    }

    fn allocate_blob_id(&self) -> BlobId {
        BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed))
    }

    fn write_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        _reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let tok = self.check_fencing()?;
        let hash = *blake3::hash(data).as_bytes();
        let replicas = self.replicas_for_blob(blob_id);
        let mut acks = 0usize;
        let mut last_stale: Option<FsError> = None;

        for node in replicas {
            match self.transport.send_rpc(
                self.client_id,
                node,
                ClusterRpcRequest::Chunk(ChunkRpc::PutChunk {
                    blob_id,
                    fencing_token: tok,
                    blake3_hash: hash,
                    data: data.to_vec(),
                }),
            ) {
                Ok(ClusterRpcResponse::ChunkAck { .. }) => {
                    acks += 1;
                }
                Err(e @ FsError::StaleLease { .. }) => {
                    last_stale = Some(e);
                }
                _ => {}
            }
        }

        if let Some(stale) = last_stale {
            if acks < self.config.write_quorum_w {
                return Err(stale);
            }
        }

        if acks < self.config.write_quorum_w {
            return Err(FsError::QuorumUnavailable(format!(
                "quorum write failed for {:?}: {}/{} acks (need {})",
                blob_id, acks, self.config.replication_factor_n, self.config.write_quorum_w
            )));
        }

        self.blob_hashes.lock().insert(blob_id, hash);
        self.blob_sizes.lock().insert(blob_id, data.len() as u64);

        // Encode BlobId in offset so standard BlobStore read/verify/delete calls map cleanly
        Ok(PhysicalLocation {
            segment_id: self.shard_id.0,
            offset: blob_id.0,
            len: data.len() as u64,
            location_gen: LocationGeneration(tok.0.max(1)),
            crc32c: crc32fast::hash(data),
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        self.check_fencing()?;
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        self.read_blob_by_id(BlobId(location.offset), 0, None)
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        self.read_blob_by_id(BlobId(location.offset), offset, Some(len))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let bytes = self.read_blob(location)?;
        if crc32fast::hash(&bytes) != location.crc32c {
            return Err(FsError::CorruptionDetected(
                "quorum chunk crc32c mismatch".into(),
            ));
        }
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let tok = self.check_fencing()?;
        self.delete_blob_by_id(BlobId(location.offset), tok)
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let used: u64 = self.blob_sizes.lock().values().sum();
        PoolCapacityStats {
            total_capacity_bytes: self.reserves.total_capacity_bytes,
            used_bytes: used,
            ..Default::default()
        }
    }
}
