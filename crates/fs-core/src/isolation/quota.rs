use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

use crate::error::{FsError, FsResult};
use crate::types::WorkspaceId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaConfig {
    pub max_logical_bytes: Option<u64>,
    pub max_inodes: Option<u64>,
    pub max_exclusive_write_bytes: Option<u64>,
    pub max_dirty_bytes: usize,
    pub max_concurrent_ops: usize,
}

impl Default for QuotaConfig {
    fn default() -> Self {
        Self {
            max_logical_bytes: None,
            max_inodes: None,
            max_exclusive_write_bytes: None,
            max_dirty_bytes: 64 * 1024 * 1024,
            max_concurrent_ops: 128,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceQuotaUsage {
    pub logical_bytes: u64,
    pub logical_inodes: u64,
    pub exclusive_write_bytes: u64,
    pub dirty_bytes: usize,
}

#[derive(Debug, Default)]
struct QuotaState {
    configs: HashMap<WorkspaceId, QuotaConfig>,
    usage: HashMap<WorkspaceId, WorkspaceQuotaUsage>,
    per_workspace_in_flight: HashMap<WorkspaceId, usize>,
    in_flight_ops: usize,
    max_concurrent_ops: usize,
}

/// CoW Dual-Track Quota (`SEC-007`, `SEC-009`, `ADR-0005`, `ADR-0012`):
/// 1) `Workspace Logical Quota` (`O(1)` incremental visible bytes + inodes)
/// 2) `Exclusive Write Budget` (un-reclaimed physical blobs charged to writer, unaffected by CoW deletions).
#[derive(Debug)]
pub struct DualTrackQuota {
    state: Mutex<QuotaState>,
}

impl Default for DualTrackQuota {
    fn default() -> Self {
        Self::new(256)
    }
}

impl DualTrackQuota {
    pub fn new(max_concurrent_ops: usize) -> Self {
        Self {
            state: Mutex::new(QuotaState {
                configs: HashMap::new(),
                usage: HashMap::new(),
                per_workspace_in_flight: HashMap::new(),
                in_flight_ops: 0,
                max_concurrent_ops: max_concurrent_ops.max(1),
            }),
        }
    }

    pub fn register_workspace(&self, ws: WorkspaceId, cfg: QuotaConfig) {
        let mut g = self.state.lock();
        g.configs.insert(ws, cfg);
        g.usage.entry(ws).or_default();
    }

    pub fn usage(&self, ws: WorkspaceId) -> WorkspaceQuotaUsage {
        self.state.lock().usage.get(&ws).copied().unwrap_or_default()
    }

    pub fn in_flight_ops_for(&self, ws: WorkspaceId) -> usize {
        self.state
            .lock()
            .per_workspace_in_flight
            .get(&ws)
            .copied()
            .unwrap_or(0)
    }

    pub fn total_in_flight_ops(&self) -> usize {
        self.state.lock().in_flight_ops
    }

    pub fn acquire_op_permit(self: &Arc<Self>) -> FsResult<OpPermitGuard> {
        let mut g = self.state.lock();
        if g.in_flight_ops >= g.max_concurrent_ops {
            return Err(FsError::QuotaExceeded(
                "max concurrent operations limit reached (SEC-009)".into(),
            ));
        }
        g.in_flight_ops += 1;
        Ok(OpPermitGuard {
            quota: Arc::clone(self),
            workspace_id: None,
        })
    }

    /// Acquires both a per-workspace concurrent operation permit and a pool-wide permit (`SEC-009`).
    pub fn acquire_workspace_op_permit(
        self: &Arc<Self>,
        ws: WorkspaceId,
    ) -> FsResult<OpPermitGuard> {
        let mut g = self.state.lock();
        if g.in_flight_ops >= g.max_concurrent_ops {
            return Err(FsError::QuotaExceeded(
                "pool max concurrent operations limit reached (SEC-009)".into(),
            ));
        }
        let ws_limit = g
            .configs
            .get(&ws)
            .map(|c| c.max_concurrent_ops.max(1))
            .unwrap_or(g.max_concurrent_ops);
        let ws_active = g.per_workspace_in_flight.get(&ws).copied().unwrap_or(0);
        if ws_active >= ws_limit {
            return Err(FsError::QuotaExceeded(format!(
                "workspace {:?} concurrent operations limit reached: {} >= {} (SEC-009)",
                ws, ws_active, ws_limit
            )));
        }
        g.in_flight_ops += 1;
        *g.per_workspace_in_flight.entry(ws).or_insert(0) += 1;
        Ok(OpPermitGuard {
            quota: Arc::clone(self),
            workspace_id: Some(ws),
        })
    }

    pub fn check_and_adjust_logical(
        &self,
        ws: WorkspaceId,
        delta_bytes: i64,
        delta_inodes: i64,
    ) -> FsResult<()> {
        let mut g = self.state.lock();
        let cfg = g.configs.get(&ws).copied().unwrap_or_default();
        let u = g.usage.entry(ws).or_default();

        let next_bytes = if delta_bytes >= 0 {
            u.logical_bytes.saturating_add(delta_bytes as u64)
        } else {
            u.logical_bytes.saturating_sub((-delta_bytes) as u64)
        };
        let next_inodes = if delta_inodes >= 0 {
            u.logical_inodes.saturating_add(delta_inodes as u64)
        } else {
            u.logical_inodes.saturating_sub((-delta_inodes) as u64)
        };

        if let Some(max_b) = cfg.max_logical_bytes {
            if delta_bytes > 0 && next_bytes > max_b {
                return Err(FsError::QuotaExceeded(format!(
                    "workspace logical byte quota exceeded: {} > {}",
                    next_bytes, max_b
                )));
            }
        }
        if let Some(max_i) = cfg.max_inodes {
            if delta_inodes > 0 && next_inodes > max_i {
                return Err(FsError::QuotaExceeded(format!(
                    "workspace inode quota exceeded: {} > {}",
                    next_inodes, max_i
                )));
            }
        }
        u.logical_bytes = next_bytes;
        u.logical_inodes = next_inodes;
        Ok(())
    }

    pub fn reserve_exclusive_physical(&self, ws: WorkspaceId, bytes: u64) -> FsResult<()> {
        let mut g = self.state.lock();
        let cfg = g.configs.get(&ws).copied().unwrap_or_default();
        let u = g.usage.entry(ws).or_default();
        let next = u.exclusive_write_bytes.saturating_add(bytes);
        if let Some(max_p) = cfg.max_exclusive_write_bytes {
            if next > max_p {
                return Err(FsError::QuotaExceeded(format!(
                    "exclusive write budget exceeded: {} > {}",
                    next, max_p
                )));
            }
        }
        u.exclusive_write_bytes = next;
        Ok(())
    }

    pub fn release_exclusive_physical(&self, ws: WorkspaceId, bytes: u64) {
        let mut g = self.state.lock();
        if let Some(u) = g.usage.get_mut(&ws) {
            u.exclusive_write_bytes = u.exclusive_write_bytes.saturating_sub(bytes);
        }
    }

    pub fn check_and_add_dirty(&self, ws: WorkspaceId, delta_dirty: isize) -> FsResult<()> {
        let mut g = self.state.lock();
        let cfg = g.configs.get(&ws).copied().unwrap_or_default();
        let u = g.usage.entry(ws).or_default();
        let next = if delta_dirty >= 0 {
            u.dirty_bytes.saturating_add(delta_dirty as usize)
        } else {
            u.dirty_bytes.saturating_sub((-delta_dirty) as usize)
        };
        if delta_dirty > 0 && next > cfg.max_dirty_bytes {
            return Err(FsError::QuotaExceeded(format!(
                "dirty buffer budget exceeded: {} > {}",
                next, cfg.max_dirty_bytes
            )));
        }
        u.dirty_bytes = next;
        Ok(())
    }
}

pub struct OpPermitGuard {
    quota: Arc<DualTrackQuota>,
    workspace_id: Option<WorkspaceId>,
}

impl Drop for OpPermitGuard {
    fn drop(&mut self) {
        let mut g = self.quota.state.lock();
        g.in_flight_ops = g.in_flight_ops.saturating_sub(1);
        if let Some(ws) = self.workspace_id {
            if let Some(cnt) = g.per_workspace_in_flight.get_mut(&ws) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    g.per_workspace_in_flight.remove(&ws);
                }
            }
        }
    }
}
