use parking_lot::Mutex;
use proto_common::{
    DurabilityMode, FsError, FsResult, MetadataEngine, MutationPlan, OperationId,
    RemoteSimBackend, TxOutcome,
};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct RemoteSimConfig {
    pub seed: u64,
    pub base_rtt_ms: u64,
    pub jitter_ms: u64,
    pub max_tx_bytes: usize,
    pub max_tx_ops: usize,
    pub max_tx_duration_ms: u64,
    pub drop_response_prob: f64,
    pub upload_fail_prob: f64,
    pub lease_ttl_ms: u64,
    pub supports_durability: bool,
    pub op_history_cap: usize,
}

impl Default for RemoteSimConfig {
    fn default() -> Self {
        Self {
            seed: 0xAE00_0001,
            base_rtt_ms: 5,
            jitter_ms: 2,
            max_tx_bytes: 256 * 1024,
            max_tx_ops: 128,
            max_tx_duration_ms: 2000,
            drop_response_prob: 0.0,
            upload_fail_prob: 0.0,
            lease_ttl_ms: 500,
            supports_durability: true,
            op_history_cap: 4096,
        }
    }
}

#[derive(Debug, Clone)]
struct StoredOpOutcome {
    digest: [u8; 32],
    outcome: TxOutcome,
}

#[derive(Debug, Clone)]
struct ActiveLease {
    token: u64,
    expires_at: Instant,
}

struct RemoteSimInner {
    rng: ChaCha8Rng,
    fencing_token: u64,
    active_lease: Option<ActiveLease>,
    op_table: HashMap<OperationId, StoredOpOutcome>,
    op_order: VecDeque<OperationId>,
}

/// Prototype H: Remote-like Simulated Backend validating bounded `MutationPlan`s,
/// network RTT/caps, lease fencing, explicit Capability checks (`INV-025`),
/// and `OperationId` idempotent resolution of `Unknown` commit outcomes (`INV-024`).
pub struct RemoteSimEngine<M: MetadataEngine> {
    meta: Arc<M>,
    cfg: RemoteSimConfig,
    inner: Mutex<RemoteSimInner>,
    pub rpc_round_trips: AtomicU64,
    pub unknown_outcomes_returned: AtomicU64,
    pub idempotent_cache_hits: AtomicU64,
    pub stale_lease_rejections: AtomicU64,
}

impl<M: MetadataEngine> RemoteSimEngine<M> {
    pub fn open_checked(
        meta: Arc<M>,
        cfg: RemoteSimConfig,
        requested_durability: DurabilityMode,
    ) -> FsResult<Self> {
        // INV-025: Never silently downgrade unsupported durability/capability requests!
        if requested_durability == DurabilityMode::Durable && !cfg.supports_durability {
            return Err(FsError::CapabilityUnsupported(
                "remote backend does not support Durable fsync guarantee".into(),
            ));
        }
        let rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        Ok(Self {
            meta,
            cfg,
            inner: Mutex::new(RemoteSimInner {
                rng,
                fencing_token: 0,
                active_lease: None,
                op_table: HashMap::new(),
                op_order: VecDeque::new(),
            }),
            rpc_round_trips: AtomicU64::new(0),
            unknown_outcomes_returned: AtomicU64::new(0),
            idempotent_cache_hits: AtomicU64::new(0),
            stale_lease_rejections: AtomicU64::new(0),
        })
    }

    pub fn acquire_lease(&self) -> u64 {
        let mut g = self.inner.lock();
        g.fencing_token += 1;
        let tok = g.fencing_token;
        g.active_lease = Some(ActiveLease {
            token: tok,
            expires_at: Instant::now() + Duration::from_millis(self.cfg.lease_ttl_ms),
        });
        tok
    }

    pub fn compute_plan_digest(plan: &MutationPlan) -> [u8; 32] {
        let bytes = serde_json::to_vec(&plan.ops).unwrap_or_default();
        *blake3::hash(&bytes).as_bytes()
    }

    fn simulate_rtt(&self, g: &mut RemoteSimInner) {
        self.rpc_round_trips.fetch_add(1, Ordering::Relaxed);
        let jitter = if self.cfg.jitter_ms > 0 {
            g.rng.gen_range(0..=self.cfg.jitter_ms)
        } else {
            0
        };
        let ms = self.cfg.base_rtt_ms + jitter;
        if ms > 0 {
            thread::sleep(Duration::from_millis(ms));
        }
    }

    /// Client-side safe submitter: if `Unknown` is returned, queries authoritative server status
    /// by `OperationId` instead of blindly re-executing a non-idempotent mutation (`INV-024`).
    pub fn submit_with_idempotent_retry(
        &self,
        plan: &MutationPlan,
        lease_token: u64,
    ) -> FsResult<TxOutcome> {
        let out = self.execute_remote_plan(plan, lease_token);
        if let TxOutcome::Unknown(oid) = out {
            if let Some(resolved) = self.query_operation_status(oid)? {
                return Ok(resolved);
            }
            return Ok(self.execute_remote_plan(plan, lease_token));
        }
        Ok(out)
    }

    pub fn simulate_blob_upload(&self) -> FsResult<()> {
        let mut g = self.inner.lock();
        self.simulate_rtt(&mut g);
        if self.cfg.upload_fail_prob > 0.0 && g.rng.gen_bool(self.cfg.upload_fail_prob.clamp(0.0, 1.0)) {
            return Err(FsError::Io("simulated remote blob upload failure".into()));
        }
        Ok(())
    }
}

impl<M: MetadataEngine> RemoteSimBackend for RemoteSimEngine<M> {
    fn execute_remote_plan(&self, plan: &MutationPlan, lease_token: u64) -> TxOutcome {
        // 1. Bounded transaction size/op checks (no unbounded MutationPlans)
        if plan.ops.len() > self.cfg.max_tx_ops {
            return TxOutcome::Aborted(FsError::InvalidArgument(format!(
                "tx op count {} exceeds cap {}",
                plan.ops.len(),
                self.cfg.max_tx_ops
            )));
        }
        let encoded_len = serde_json::to_vec(plan).map(|v| v.len()).unwrap_or(usize::MAX);
        if encoded_len > self.cfg.max_tx_bytes {
            return TxOutcome::Aborted(FsError::InvalidArgument(format!(
                "tx byte size {encoded_len} exceeds cap {}",
                self.cfg.max_tx_bytes
            )));
        }

        let digest = if plan.payload_digest == [0u8; 32] {
            Self::compute_plan_digest(plan)
        } else {
            plan.payload_digest
        };

        let drop_prob = self.cfg.drop_response_prob.clamp(0.0, 1.0);
        let mut g = self.inner.lock();
        let start = Instant::now();
        self.simulate_rtt(&mut g);
        if start.elapsed().as_millis() as u64 > self.cfg.max_tx_duration_ms {
            return TxOutcome::Aborted(FsError::Io("remote transaction duration cap exceeded".into()));
        }

        // 2. Lease & fencing token validation
        let lease_valid = match &g.active_lease {
            Some(l) => l.token == lease_token && Instant::now() <= l.expires_at,
            None => false,
        };
        if !lease_valid {
            self.stale_lease_rejections.fetch_add(1, Ordering::Relaxed);
            return TxOutcome::Aborted(FsError::Conflict("stale or expired writer lease".into()));
        }

        // 3. Idempotent OperationId lookup
        if let Some(prev) = g.op_table.get(&plan.op_id) {
            if prev.digest != digest {
                return TxOutcome::Aborted(FsError::InvalidArgument(
                    "OperationId reused with different payload digest".into(),
                ));
            }
            self.idempotent_cache_hits.fetch_add(1, Ordering::Relaxed);
            return prev.outcome.clone();
        }

        // 4. Execute atomically against authoritative MetadataEngine
        let outcome = self.meta.apply_plan(plan);
        g.op_table.insert(
            plan.op_id,
            StoredOpOutcome {
                digest,
                outcome: outcome.clone(),
            },
        );
        g.op_order.push_back(plan.op_id);
        while g.op_order.len() > self.cfg.op_history_cap {
            if let Some(evicted) = g.op_order.pop_front() {
                g.op_table.remove(&evicted);
            }
        }

        // 5. Optionally simulate lost commit response (`Unknown`) AFTER server committed
        if matches!(outcome, TxOutcome::Committed { .. })
            && drop_prob > 0.0
            && g.rng.gen_bool(drop_prob)
        {
            self.unknown_outcomes_returned.fetch_add(1, Ordering::Relaxed);
            return TxOutcome::Unknown(plan.op_id);
        }
        outcome
    }

    fn query_operation_status(&self, op_id: OperationId) -> FsResult<Option<TxOutcome>> {
        let mut g = self.inner.lock();
        self.simulate_rtt(&mut g);
        Ok(g.op_table.get(&op_id).map(|e| {
            self.idempotent_cache_hits.fetch_add(1, Ordering::Relaxed);
            e.outcome.clone()
        }))
    }
}
