use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::FsResult;
use crate::traits::{ChangeFeedEntry, ChangeFeedNotice};
use crate::types::{BranchEpoch, BranchId, ChangeFeedFilter};

/// Bounded per-subscriber push queue capacity (`EVT-001` P1).
pub const DEFAULT_FEED_BUFFER_CAPACITY: usize = 256;

struct FeedSubscriber {
    branch_id: BranchId,
    filter: ChangeFeedFilter,
    capacity: usize,
    queue: VecDeque<ChangeFeedNotice>,
    resync_sent: bool,
}

impl FeedSubscriber {
    fn matches(&self, entry: &ChangeFeedEntry) -> bool {
        if entry.branch_id != self.branch_id {
            return false;
        }
        if !self.filter.event_kinds.is_empty() {
            let mut matched_kind = false;
            for kind in &self.filter.event_kinds {
                match kind.as_str() {
                    "create" | "created" if entry.summary.created > 0 => matched_kind = true,
                    "modify" | "modified" if entry.summary.modified > 0 => matched_kind = true,
                    "remove" | "removed" | "delete" if entry.summary.removed > 0 => {
                        matched_kind = true
                    }
                    _ => {}
                }
            }
            if !matched_kind {
                return false;
            }
        }
        if !self.filter.path_prefixes.is_empty() {
            if entry.summary.touched_paths.is_empty() {
                return false;
            }
            let any_prefix = entry.summary.touched_paths.iter().any(|p| {
                self.filter
                    .path_prefixes
                    .iter()
                    .any(|pref| p == pref || p.starts_with(pref))
            });
            if !any_prefix {
                return false;
            }
        }
        true
    }

    fn push_notice(&mut self, notice: ChangeFeedNotice) {
        if let ChangeFeedNotice::ResyncRequired { .. } = &notice {
            self.queue.clear();
            self.queue.push_back(notice);
            self.resync_sent = true;
            return;
        }
        if self.resync_sent {
            return;
        }
        if self.queue.len() >= self.capacity {
            let last_seq = self
                .queue
                .back()
                .and_then(|n| match n {
                    ChangeFeedNotice::Entry(e) => Some(e.seq),
                    ChangeFeedNotice::ResyncRequired { .. } => None,
                })
                .unwrap_or(0);
            self.queue.clear();
            self.queue.push_back(ChangeFeedNotice::ResyncRequired {
                branch_id: self.branch_id,
                reason: format!("subscriber buffer overflow (capacity={})", self.capacity),
                last_seq,
                new_epoch: None,
            });
            self.resync_sent = true;
            return;
        }
        self.queue.push_back(notice);
    }
}

/// Bounded in-process push subscription hub for `EVT-001` P1 (`INV-027`, `INV-029`).
pub struct ChangeFeedHub {
    next_sub_id: AtomicU64,
    subscribers: Mutex<HashMap<u64, FeedSubscriber>>,
}

impl Default for ChangeFeedHub {
    fn default() -> Self {
        Self::new()
    }
}

impl ChangeFeedHub {
    pub fn new() -> Self {
        Self {
            next_sub_id: AtomicU64::new(1),
            subscribers: Mutex::new(HashMap::new()),
        }
    }

    pub fn subscribe(
        &self,
        branch_id: BranchId,
        filter: ChangeFeedFilter,
        buffer_capacity: usize,
    ) -> u64 {
        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        let cap = buffer_capacity.max(1);
        self.subscribers.lock().insert(
            id,
            FeedSubscriber {
                branch_id,
                filter,
                capacity: cap,
                queue: VecDeque::with_capacity(cap.min(64)),
                resync_sent: false,
            },
        );
        id
    }

    pub fn unsubscribe(&self, sub_id: u64) -> bool {
        self.subscribers.lock().remove(&sub_id).is_some()
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscribers.lock().len()
    }

    pub fn publish_entry(&self, entry: &ChangeFeedEntry) {
        let mut subs = self.subscribers.lock();
        for sub in subs.values_mut() {
            if sub.matches(entry) {
                sub.push_notice(ChangeFeedNotice::Entry(entry.clone()));
            }
        }
    }

    pub fn notify_rollback(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        let mut subs = self.subscribers.lock();
        for sub in subs.values_mut() {
            if sub.branch_id == branch_id {
                sub.push_notice(ChangeFeedNotice::ResyncRequired {
                    branch_id,
                    reason: format!("branch rolled back to {}", new_epoch),
                    last_seq: 0,
                    new_epoch: Some(new_epoch),
                });
            }
        }
    }

    /// Drains up to `limit` queued notices for `sub_id`, clearing any `resync_sent` latch
    /// once the `ResyncRequired` notice has been delivered if the caller resets subscription.
    pub fn poll_subscription(&self, sub_id: u64, limit: usize) -> FsResult<Vec<ChangeFeedNotice>> {
        let mut subs = self.subscribers.lock();
        let sub = subs
            .get_mut(&sub_id)
            .ok_or(crate::error::FsError::NotFound)?;
        let take = limit.max(1).min(sub.queue.len());
        let mut out = Vec::with_capacity(take);
        for _ in 0..take {
            if let Some(item) = sub.queue.pop_front() {
                out.push(item);
            }
        }
        Ok(out)
    }

    /// Resets a lagged/rolled-back subscriber after the caller has resynchronized.
    pub fn ack_resync(&self, sub_id: u64) -> FsResult<()> {
        let mut subs = self.subscribers.lock();
        let sub = subs
            .get_mut(&sub_id)
            .ok_or(crate::error::FsError::NotFound)?;
        sub.queue.clear();
        sub.resync_sent = false;
        Ok(())
    }
}
