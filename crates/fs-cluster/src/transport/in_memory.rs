use fs_core::{FsError, FsResult, NodeId, OperationId};
use parking_lot::Mutex;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::transport::{ClusterHandler, ClusterRpcRequest, ClusterRpcResponse, ClusterTransport};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TransportTelemetry {
    pub rpcs_sent: u64,
    pub partitioned_drops: u64,
    pub dropped_requests: u64,
    pub dropped_responses: u64,
}

#[derive(Debug, Clone)]
pub struct FaultNetworkPolicy {
    pub drop_request_prob: f64,
    pub drop_response_prob: f64,
    pub reorder_messages: bool,
}

impl Default for FaultNetworkPolicy {
    fn default() -> Self {
        Self {
            drop_request_prob: 0.0,
            drop_response_prob: 0.0,
            reorder_messages: false,
        }
    }
}

#[derive(Default)]
struct NetworkState {
    handlers: HashMap<NodeId, Arc<dyn ClusterHandler>>,
    blocked_links: HashSet<(NodeId, NodeId)>,
    isolated_nodes: HashSet<NodeId>,
    drop_next_response_to: HashMap<NodeId, usize>,
    drop_next_request_to: HashMap<NodeId, usize>,
    policy: FaultNetworkPolicy,
    rng: Option<ChaCha8Rng>,
}

/// Deterministic fault-injectable in-process `ClusterTransport` supporting symmetric &
/// asymmetric network partitions, request drops, and dropped commit acks (`UnknownOutcome`).
pub struct InMemoryFaultTransport {
    state: Mutex<NetworkState>,
    rpcs_sent: AtomicU64,
    partitioned_drops: AtomicU64,
    dropped_requests: AtomicU64,
    dropped_responses: AtomicU64,
}

impl Default for InMemoryFaultTransport {
    fn default() -> Self {
        Self::new(20261208)
    }
}

impl InMemoryFaultTransport {
    pub fn new(seed: u64) -> Self {
        Self {
            state: Mutex::new(NetworkState {
                handlers: HashMap::new(),
                blocked_links: HashSet::new(),
                isolated_nodes: HashSet::new(),
                drop_next_response_to: HashMap::new(),
                drop_next_request_to: HashMap::new(),
                policy: FaultNetworkPolicy::default(),
                rng: Some(ChaCha8Rng::seed_from_u64(seed)),
            }),
            rpcs_sent: AtomicU64::new(0),
            partitioned_drops: AtomicU64::new(0),
            dropped_requests: AtomicU64::new(0),
            dropped_responses: AtomicU64::new(0),
        }
    }

    pub fn register_node(&self, node_id: NodeId, handler: Arc<dyn ClusterHandler>) {
        self.state.lock().handlers.insert(node_id, handler);
    }

    pub fn unregister_node(&self, node_id: NodeId) {
        self.state.lock().handlers.remove(&node_id);
    }

    pub fn set_policy(&self, policy: FaultNetworkPolicy) {
        self.state.lock().policy = policy;
    }

    /// Blocks traffic only in direction `from -> to` (asymmetric partition).
    pub fn block_direction(&self, from: NodeId, to: NodeId) {
        self.state.lock().blocked_links.insert((from, to));
    }

    /// Blocks traffic symmetrically between `a` and `b`.
    pub fn partition_pair(&self, a: NodeId, b: NodeId) {
        let mut g = self.state.lock();
        g.blocked_links.insert((a, b));
        g.blocked_links.insert((b, a));
    }

    /// Isolates `node` from all other registered peers (and common node IDs 0..=32).
    pub fn isolate_node(&self, node: NodeId) {
        let mut g = self.state.lock();
        g.isolated_nodes.insert(node);
        let peers: Vec<NodeId> = g.handlers.keys().copied().collect();
        for p in peers {
            if p != node {
                g.blocked_links.insert((node, p));
                g.blocked_links.insert((p, node));
            }
        }
        for id in 0..=32u64 {
            let p = NodeId(id);
            if p != node {
                g.blocked_links.insert((node, p));
                g.blocked_links.insert((p, node));
            }
        }
    }

    /// Partitions two disjoint groups symmetrically (`split-brain` test helper).
    pub fn split_groups(&self, group_a: &[NodeId], group_b: &[NodeId]) {
        let mut g = self.state.lock();
        for &a in group_a {
            for &b in group_b {
                if a != b {
                    g.blocked_links.insert((a, b));
                    g.blocked_links.insert((b, a));
                }
            }
        }
    }

    pub fn heal_all(&self) {
        let mut g = self.state.lock();
        g.blocked_links.clear();
        g.isolated_nodes.clear();
    }

    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        let g = self.state.lock();
        g.blocked_links.contains(&(from, to))
            || g.isolated_nodes.contains(&from)
            || g.isolated_nodes.contains(&to)
    }

    /// Injects `count` dropped responses AFTER `target` executes the RPC (triggering `UnknownOutcome` for mutations).
    pub fn drop_next_responses_from(&self, target: NodeId, count: usize) {
        let mut g = self.state.lock();
        let entry = g.drop_next_response_to.entry(target).or_insert(0);
        *entry += count;
    }

    /// Injects `count` dropped requests BEFORE `target` executes the RPC.
    pub fn drop_next_requests_to(&self, target: NodeId, count: usize) {
        let mut g = self.state.lock();
        let entry = g.drop_next_request_to.entry(target).or_insert(0);
        *entry += count;
    }

    pub fn telemetry(&self) -> TransportTelemetry {
        TransportTelemetry {
            rpcs_sent: self.rpcs_sent.load(Ordering::Relaxed),
            partitioned_drops: self.partitioned_drops.load(Ordering::Relaxed),
            dropped_requests: self.dropped_requests.load(Ordering::Relaxed),
            dropped_responses: self.dropped_responses.load(Ordering::Relaxed),
        }
    }
}

impl ClusterTransport for InMemoryFaultTransport {
    fn send_rpc(
        &self,
        from: NodeId,
        to: NodeId,
        req: ClusterRpcRequest,
    ) -> FsResult<ClusterRpcResponse> {
        self.rpcs_sent.fetch_add(1, Ordering::Relaxed);
        let op_id = req.mutation_op_id();

        let (handler, drop_req, drop_resp) = {
            let mut g = self.state.lock();
            if from != to
                && (g.blocked_links.contains(&(from, to))
                    || g.isolated_nodes.contains(&from)
                    || g.isolated_nodes.contains(&to))
            {
                self.partitioned_drops.fetch_add(1, Ordering::Relaxed);
                return Err(FsError::Io(format!(
                    "network partition: link {:?} -> {:?} blocked",
                    from, to
                )));
            }
            let handler = g.handlers.get(&to).cloned().ok_or_else(|| {
                FsError::Io(format!("unreachable node {:?}: no registered handler", to))
            })?;

            let mut drop_req = false;
            if let Some(c) = g.drop_next_request_to.get_mut(&to) {
                if *c > 0 {
                    *c -= 1;
                    drop_req = true;
                }
            }
            if !drop_req && g.policy.drop_request_prob > 0.0 {
                let p = g.policy.drop_request_prob;
                if let Some(ref mut rng) = g.rng {
                    drop_req = rng.gen_bool(p.clamp(0.0, 1.0));
                }
            }

            let mut drop_resp = false;
            if !drop_req {
                if let Some(c) = g.drop_next_response_to.get_mut(&to) {
                    if *c > 0 {
                        *c -= 1;
                        drop_resp = true;
                    }
                }
                if !drop_resp && g.policy.drop_response_prob > 0.0 {
                    let p = g.policy.drop_response_prob;
                    if let Some(ref mut rng) = g.rng {
                        drop_resp = rng.gen_bool(p.clamp(0.0, 1.0));
                    }
                }
            }
            (handler, drop_req, drop_resp)
        };

        if drop_req {
            self.dropped_requests.fetch_add(1, Ordering::Relaxed);
            return Err(FsError::Io(format!(
                "dropped RPC request {:?} -> {:?}",
                from, to
            )));
        }

        let resp = handler.handle_rpc(from, req)?;

        if drop_resp {
            self.dropped_responses.fetch_add(1, Ordering::Relaxed);
            if let Some(oid) = op_id {
                return Err(FsError::UnknownOutcome(oid));
            }
            return Err(FsError::UnknownOutcome(OperationId(0)));
        }

        if let ClusterRpcResponse::Error(err) = resp {
            return Err(err);
        }
        Ok(resp)
    }
}
