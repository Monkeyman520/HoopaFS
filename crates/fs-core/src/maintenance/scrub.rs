use serde::{Deserialize, Serialize};

use crate::error::FsResult;
use crate::maintenance::gc::MaintenanceBudget;
use crate::traits::{SharedBlobStore, SharedMetadataStore};
use crate::types::BlobState;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScrubReport {
    pub objects_verified: usize,
    pub issues: Vec<String>,
    pub cancelled: bool,
}

impl ScrubReport {
    pub fn is_clean(&self) -> bool {
        self.issues.is_empty() && !self.cancelled
    }
}

/// Integrity Scrub verifying metadata invariants (`INV-001`, `INV-003`, `nlink == 1`)
/// and physical blob `CRC32C` payloads.
pub struct ScrubEngine {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
}

impl ScrubEngine {
    pub fn new(meta: SharedMetadataStore, blob: SharedBlobStore) -> Self {
        Self { meta, blob }
    }

    pub fn run_scrub(&self, budget: Option<&MaintenanceBudget>) -> FsResult<ScrubReport> {
        let mut report = ScrubReport {
            issues: self.meta.verify_integrity()?,
            ..Default::default()
        };
        let max_items = budget.map(|b| b.max_items).unwrap_or(usize::MAX);

        for obj in self.meta.list_objects()? {
            if let Some(b) = budget {
                if b.is_cancelled() {
                    report.cancelled = true;
                    break;
                }
            }
            if report.objects_verified >= max_items {
                break;
            }
            if obj.state == BlobState::Deleted || obj.state == BlobState::Reclaimable {
                continue;
            }
            if let Err(e) = self.blob.verify_blob(&obj.location) {
                report.issues.push(format!(
                    "blob {:?} verification failed: {}",
                    obj.blob_id, e
                ));
            }
            report.objects_verified += 1;
        }
        Ok(report)
    }
}
