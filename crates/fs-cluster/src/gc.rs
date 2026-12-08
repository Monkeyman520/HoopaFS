use fs_core::{
    BlobId, BlobState, FencingToken, FsError, FsResult, GcReport, LeaseGuard, ReaderPinRegistry,
    SharedBlobStore, SharedMetadataStore,
};
use parking_lot::Mutex;
use std::sync::Arc;

pub type GcLeaseValidator = Arc<dyn Fn(&LeaseGuard) -> FsResult<()> + Send + Sync>;

/// Distributed Fenced GC (`ADR-0018`, `INV-009`, `INV-022`, `INV-023`) requiring a valid
/// `LeaseGuard` / `FencingToken` and zero active `ReaderPin`s before marking objects
/// `Reclaimable` or deleting physical blobs/chunks.
pub struct FencedGc {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
    pins: Arc<ReaderPinRegistry>,
    lease_validator: GcLeaseValidator,
    gc_mutex: Mutex<()>,
}

impl FencedGc {
    pub fn new(
        meta: SharedMetadataStore,
        blob: SharedBlobStore,
        pins: Arc<ReaderPinRegistry>,
        lease_validator: GcLeaseValidator,
    ) -> Self {
        Self {
            meta,
            blob,
            pins,
            lease_validator,
            gc_mutex: Mutex::new(()),
        }
    }

    pub fn try_publish_existing(
        &self,
        blob_id: BlobId,
        guard: &LeaseGuard,
    ) -> FsResult<()> {
        (self.lease_validator)(guard)?;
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
                "blob {:?} in {:?} cannot resurrect (INV-022)",
                blob_id, obj.state
            ))),
        }
    }

    pub fn collect_fenced(
        &self,
        guard: &LeaseGuard,
        pinned_blobs: &[BlobId],
        min_fencing_token: Option<FencingToken>,
    ) -> FsResult<GcReport> {
        (self.lease_validator)(guard)?;
        if let Some(min_tok) = min_fencing_token {
            if guard.fencing_token < min_tok {
                return Err(FsError::StaleLease {
                    lease_id: guard.lease_id.0,
                    fencing_token: guard.fencing_token.0,
                    reason: format!("gc token {:?} < required {:?}", guard.fencing_token, min_tok),
                });
            }
        }

        let _g = self.gc_mutex.lock();
        let roots = self.meta.collect_retention_roots(&[], pinned_blobs)?;
        let all_objs = self.meta.list_objects()?;
        let mut report = GcReport::default();

        for obj in all_objs {
            report.scanned += 1;
            let reachable = roots.live_blobs.contains(&obj.blob_id);
            let pinned_seg = self.pins.active_pins(obj.location.segment_id) > 0;
            let pinned_blob = self.pins.active_pins(obj.blob_id.0) > 0;
            let pinned = pinned_seg || pinned_blob || pinned_blobs.contains(&obj.blob_id);

            match obj.state {
                BlobState::Published if !reachable => {
                    self.meta.transition_object_state(
                        obj.blob_id,
                        BlobState::Published,
                        BlobState::Retired,
                    )?;
                    report.retired += 1;
                    if !pinned {
                        (self.lease_validator)(guard)?;
                        self.meta.transition_object_state(
                            obj.blob_id,
                            BlobState::Retired,
                            BlobState::Reclaimable,
                        )?;
                        report.marked_reclaimable += 1;
                        self.blob.delete_blob(&obj.location)?;
                        self.meta.transition_object_state(
                            obj.blob_id,
                            BlobState::Reclaimable,
                            BlobState::Deleted,
                        )?;
                        report.deleted += 1;
                        report.bytes_reclaimed += obj.size;
                    } else {
                        report.deferred_pinned += 1;
                    }
                }
                BlobState::Retired | BlobState::Staged if !reachable => {
                    if pinned {
                        report.deferred_pinned += 1;
                        continue;
                    }
                    (self.lease_validator)(guard)?;
                    if obj.state == BlobState::Staged {
                        self.meta.transition_object_state(
                            obj.blob_id,
                            BlobState::Staged,
                            BlobState::Retired,
                        )?;
                        report.retired += 1;
                    }
                    self.meta.transition_object_state(
                        obj.blob_id,
                        BlobState::Retired,
                        BlobState::Reclaimable,
                    )?;
                    report.marked_reclaimable += 1;
                    self.blob.delete_blob(&obj.location)?;
                    self.meta.transition_object_state(
                        obj.blob_id,
                        BlobState::Reclaimable,
                        BlobState::Deleted,
                    )?;
                    report.deleted += 1;
                    report.bytes_reclaimed += obj.size;
                }
                BlobState::Reclaimable => {
                    if pinned {
                        report.deferred_pinned += 1;
                        continue;
                    }
                    (self.lease_validator)(guard)?;
                    self.blob.delete_blob(&obj.location)?;
                    self.meta.transition_object_state(
                        obj.blob_id,
                        BlobState::Reclaimable,
                        BlobState::Deleted,
                    )?;
                    report.deleted += 1;
                    report.bytes_reclaimed += obj.size;
                }
                _ => {}
            }
        }

        Ok(report)
    }
}
