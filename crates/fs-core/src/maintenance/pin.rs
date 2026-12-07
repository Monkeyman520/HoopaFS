use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

/// Tracks active physical segment readers so Pack Compaction never reclaims
/// an old segment while any ReaderPinGuard is held (ADR-0004, INV-023).
#[derive(Debug, Default)]
pub struct ReaderPinRegistry {
    counts: Mutex<HashMap<u64, usize>>,
}

impl ReaderPinRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn pin(self: &Arc<Self>, segment_id: u64) -> ReaderPinGuard {
        let mut g = self.counts.lock();
        *g.entry(segment_id).or_insert(0) += 1;
        ReaderPinGuard {
            registry: Arc::clone(self),
            segment_id,
        }
    }

    pub fn active_pins(&self, segment_id: u64) -> usize {
        self.counts.lock().get(&segment_id).copied().unwrap_or(0)
    }

    pub fn total_active_pins(&self) -> usize {
        self.counts.lock().values().sum()
    }
}

#[derive(Debug)]
pub struct ReaderPinGuard {
    registry: Arc<ReaderPinRegistry>,
    segment_id: u64,
}

impl ReaderPinGuard {
    pub fn segment_id(&self) -> u64 {
        self.segment_id
    }
}

impl Drop for ReaderPinGuard {
    fn drop(&mut self) {
        let mut g = self.registry.counts.lock();
        if let Some(c) = g.get_mut(&self.segment_id) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                g.remove(&self.segment_id);
            }
        }
    }
}
