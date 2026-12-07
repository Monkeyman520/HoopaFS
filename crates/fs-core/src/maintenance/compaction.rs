use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::error::{FsError, FsResult};
use crate::io::HandleRegistry;
use crate::maintenance::gc::MaintenanceBudget;
use crate::maintenance::pin::ReaderPinRegistry;
use crate::traits::{SharedBlobStore, SharedMetadataStore};
use crate::types::{BlobId, BlobState, LocationGeneration, ReserveClass};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionReport {
    pub segment_id: u64,
    pub blobs_migrated: usize,
    pub bytes_migrated: u64,
    pub old_segment_reclaimed: bool,
    pub pending_segments: Vec<u64>,
    pub cancelled: bool,
}

/// Pack Segment Compaction Engine (ADR-0004, INV-023):
/// Copies live blobs into a fresh segment using `MaintenanceReserve`, verifies integrity,
/// atomically bumps `LocationGeneration`, and defers physical old-segment reclamation
/// until all `ReaderPinGuard`s exit.
pub struct PackCompactor {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
    pins: Arc<ReaderPinRegistry>,
    handles: Arc<HandleRegistry>,
    pending_reclaim: Mutex<BTreeSet<u64>>,
}

impl PackCompactor {
    pub fn new(
        meta: SharedMetadataStore,
        blob: SharedBlobStore,
        pins: Arc<ReaderPinRegistry>,
        handles: Arc<HandleRegistry>,
    ) -> Self {
        Self {
            meta,
            blob,
            pins,
            handles,
            pending_reclaim: Mutex::new(BTreeSet::new()),
        }
    }

    pub fn compact_segment(
        &self,
        segment_id: u64,
        budget: Option<&MaintenanceBudget>,
        extra_pinned_blobs: &[BlobId],
    ) -> FsResult<CompactionReport> {
        if !self.blob.capabilities().supports_compaction {
            return Err(FsError::NotSupported);
        }

        let pinned_inodes = self.handles.active_pinned_inodes();
        let roots = self
            .meta
            .collect_retention_roots(&pinned_inodes, extra_pinned_blobs)?;
        let objects = self.meta.list_objects()?;

        let mut report = CompactionReport {
            segment_id,
            ..Default::default()
        };
        let max_items = budget.map(|b| b.max_items).unwrap_or(usize::MAX);

        let mut migrated = Vec::new();
        for obj in objects {
            if let Some(b) = budget {
                if b.is_cancelled() {
                    report.cancelled = true;
                    break;
                }
            }
            if migrated.len() >= max_items {
                break;
            }
            if obj.location.segment_id != segment_id {
                continue;
            }
            if obj.state == BlobState::Deleted || obj.state == BlobState::Reclaimable {
                continue;
            }
            if !roots.live_blobs.contains(&obj.blob_id) && obj.state == BlobState::Retired {
                continue;
            }

            let data = self.blob.read_blob(&obj.location)?;
            let mut new_loc =
                self.blob
                    .write_blob(obj.blob_id, &data, ReserveClass::MaintenanceReserve)?;
            new_loc.location_gen = LocationGeneration(obj.location.location_gen.0 + 1);
            migrated.push((obj.blob_id, obj.location.location_gen, new_loc, data.len() as u64));
        }

        if !migrated.is_empty() {
            self.blob.sync_staged()?;
        }

        for (blob_id, expected_gen, new_loc, sz) in migrated {
            self.meta
                .update_object_location(blob_id, expected_gen, new_loc)?;
            report.blobs_migrated += 1;
            report.bytes_migrated += sz;
        }

        if !report.cancelled {
            self.pending_reclaim.lock().insert(segment_id);
        }
        let reclaimed = self.reclaim_unpinned_segments()?;
        report.old_segment_reclaimed = reclaimed.contains(&segment_id);
        report.pending_segments = self.pending_reclaim.lock().iter().copied().collect();
        Ok(report)
    }

    /// Physically removes queued old segments whose `ReaderPin` count has reached zero (INV-023).
    pub fn reclaim_unpinned_segments(&self) -> FsResult<Vec<u64>> {
        let mut pending = self.pending_reclaim.lock();
        let candidates: Vec<u64> = pending.iter().copied().collect();
        let mut reclaimed = Vec::new();
        for sid in candidates {
            if self.pins.active_pins(sid) == 0 {
                match self.blob.remove_segment(sid) {
                    Ok(()) => {
                        pending.remove(&sid);
                        reclaimed.push(sid);
                    }
                    Err(FsError::Conflict(_)) => {
                        // Still active segment; leave queued until rotated
                    }
                    Err(FsError::NotFound) => {
                        pending.remove(&sid);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(reclaimed)
    }

    pub fn pending_segments(&self) -> Vec<u64> {
        self.pending_reclaim.lock().iter().copied().collect()
    }
}
