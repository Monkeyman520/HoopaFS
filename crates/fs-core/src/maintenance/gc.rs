use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::{FsError, FsResult};
use crate::io::HandleRegistry;
use crate::isolation::DualTrackQuota;
use crate::maintenance::pin::ReaderPinRegistry;
use crate::traits::{SharedBlobStore, SharedMetadataStore};
use crate::types::{BlobId, BlobState, WorkspaceId};

#[derive(Debug, Clone)]
pub struct MaintenanceBudget {
    pub max_items: usize,
    pub cancel: Arc<AtomicBool>,
}

impl Default for MaintenanceBudget {
    fn default() -> Self {
        Self {
            max_items: usize::MAX,
            cancel: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl MaintenanceBudget {
    pub fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    pub scanned: usize,
    pub retired: usize,
    pub marked_reclaimable: usize,
    pub deleted: usize,
    pub bytes_reclaimed: u64,
    pub deferred_pinned: usize,
    pub cancelled: bool,
}

/// Hybrid 5-state Blob GC Engine (`Staged -> Published -> Retired -> Reclaimable -> Deleted`)
/// enforcing mutex-protected `Retired -> Reclaimable` transition and zero resurrection (ADR-0004, INV-009, INV-022).
pub struct HybridGc {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
    pins: Arc<ReaderPinRegistry>,
    handles: Arc<HandleRegistry>,
    quota: Arc<DualTrackQuota>,
    gc_mutex: Mutex<()>,
}

impl HybridGc {
    pub fn new(
        meta: SharedMetadataStore,
        blob: SharedBlobStore,
        pins: Arc<ReaderPinRegistry>,
        handles: Arc<HandleRegistry>,
        quota: Arc<DualTrackQuota>,
    ) -> Self {
        Self {
            meta,
            blob,
            pins,
            handles,
            quota,
            gc_mutex: Mutex::new(()),
        }
    }

    /// Attempts to acquire/publish an existing blob reference under the GC mutex;
    /// strictly forbids resurrecting `Reclaimable` or `Deleted` blobs (INV-022).
    pub fn try_publish_existing(&self, blob_id: BlobId) -> FsResult<()> {
        let _g = self.gc_mutex.lock();
        let obj = self.meta.get_object(blob_id)?.ok_or(FsError::NotFound)?;
        match obj.state {
            BlobState::Published => Ok(()),
            BlobState::Staged | BlobState::Retired => {
                self.meta
                    .transition_object_state(blob_id, obj.state, BlobState::Published)?;
                Ok(())
            }
            BlobState::Reclaimable | BlobState::Deleted => Err(FsError::Conflict(format!(
                "cannot resurrect {:?} blob {:?}",
                obj.state, blob_id
            ))),
        }
    }

    pub fn run_gc(
        &self,
        budget: Option<&MaintenanceBudget>,
        extra_pinned_blobs: &[BlobId],
    ) -> FsResult<GcReport> {
        let _g = self.gc_mutex.lock();
        let mut report = GcReport::default();
        let max_items = budget.map(|b| b.max_items).unwrap_or(usize::MAX);

        let pinned_inodes = self.handles.active_pinned_inodes();
        let roots = self
            .meta
            .collect_retention_roots(&pinned_inodes, extra_pinned_blobs)?;
        let objects = self.meta.list_objects()?;

        for obj in objects {
            if let Some(b) = budget {
                if b.is_cancelled() {
                    report.cancelled = true;
                    break;
                }
            }
            if report.scanned >= max_items {
                break;
            }
            report.scanned += 1;

            let is_live = roots.live_blobs.contains(&obj.blob_id);
            let mut cur_state = obj.state;

            if (cur_state == BlobState::Staged || cur_state == BlobState::Published) && !is_live {
                let updated = self.meta.transition_object_state(
                    obj.blob_id,
                    cur_state,
                    BlobState::Retired,
                )?;
                cur_state = updated.state;
                report.retired += 1;
            }

            if cur_state == BlobState::Retired && !is_live {
                let updated = self.meta.transition_object_state(
                    obj.blob_id,
                    BlobState::Retired,
                    BlobState::Reclaimable,
                )?;
                cur_state = updated.state;
                report.marked_reclaimable += 1;
            }

            if cur_state == BlobState::Reclaimable {
                if self.pins.active_pins(obj.location.segment_id) > 0 {
                    report.deferred_pinned += 1;
                    continue;
                }
                self.blob.delete_blob(&obj.location)?;
                self.meta.transition_object_state(
                    obj.blob_id,
                    BlobState::Reclaimable,
                    BlobState::Deleted,
                )?;
                if let Some(ws_raw) = obj.exclusive_workspace_id {
                    self.quota
                        .release_exclusive_physical(WorkspaceId(ws_raw), obj.size);
                }
                report.deleted += 1;
                report.bytes_reclaimed += obj.size;
            }
        }

        Ok(report)
    }
}
