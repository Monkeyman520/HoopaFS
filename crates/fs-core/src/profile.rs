use crate::types::ContainmentLevel;
use serde::{Deserialize, Serialize};

use crate::error::{FsError, FsResult};

/// Explicit backend capability declaration (INV-025, ADR-0003).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendCapabilities {
    pub durable_persistence: bool,
    pub shared_transaction_domain: bool,
    pub supports_range_read: bool,
    pub supports_compaction: bool,
    pub supports_ephemeral_checkpoints: bool,
    pub supports_snapshots: bool,
}

impl Default for BackendCapabilities {
    fn default() -> Self {
        Self {
            durable_persistence: true,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
        }
    }
}

/// Explicit provider-level capability declaration (`INV-025`, `ADR-0015`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderCapabilities {
    pub containment_level: ContainmentLevel,
    pub supports_hardlink: bool,
    pub supports_sparse: bool,
    pub supports_xattr: bool,
    pub supports_advisory_locks: bool,
    pub supports_mmap_under_strict_coherence: bool,
    pub supports_versioning: bool,
}

impl Default for ProviderCapabilities {
    fn default() -> Self {
        Self {
            containment_level: ContainmentLevel::None,
            supports_hardlink: true,
            supports_sparse: true,
            supports_xattr: true,
            supports_advisory_locks: true,
            supports_mmap_under_strict_coherence: false,
            supports_versioning: true,
        }
    }
}

/// Portability diagnostics profile (INV-018).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum PortabilityProfile {
    #[default]
    Native,
    Portable,
}

/// Named configuration profiles (CFG-001, ADR-0012).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FilesystemProfile {
    EphemeralAgent,
    PortableWorkspace,
    DurableStorage,
    HighThroughputData,
    RemoteWorkspace,
    SecureWorkspace,
}

impl FilesystemProfile {
    pub fn requires_durability(&self) -> bool {
        match self {
            Self::EphemeralAgent => false,
            Self::PortableWorkspace
            | Self::DurableStorage
            | Self::HighThroughputData
            | Self::RemoteWorkspace
            | Self::SecureWorkspace => true,
        }
    }

    pub fn validate(&self, meta_caps: &BackendCapabilities, blob_caps: &BackendCapabilities) -> FsResult<()> {
        if self.requires_durability() {
            if !meta_caps.durable_persistence {
                return Err(FsError::CapabilityUnsupported(format!(
                    "profile {:?} requires durable metadata backend, got volatile",
                    self
                )));
            }
            if !blob_caps.durable_persistence {
                return Err(FsError::CapabilityUnsupported(format!(
                    "profile {:?} requires durable blob backend, got volatile",
                    self
                )));
            }
        }
        Ok(())
    }
}
