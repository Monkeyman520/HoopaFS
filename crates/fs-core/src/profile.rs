use crate::security::{CompressionPolicy, DedupPolicy, EncryptionPolicy, EncryptionScope};
use crate::types::ContainmentLevel;
use serde::{Deserialize, Serialize};

use crate::error::{FsError, FsResult};

/// Explicit backend capability declaration (INV-025, ADR-0003, ADR-0017).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendCapabilities {
    pub durable_persistence: bool,
    pub shared_transaction_domain: bool,
    pub supports_range_read: bool,
    pub supports_compaction: bool,
    pub supports_ephemeral_checkpoints: bool,
    pub supports_snapshots: bool,
    #[serde(default)]
    pub supports_full_encryption: bool,
    #[serde(default)]
    pub supports_keychain: bool,
    #[serde(default)]
    pub supports_compression: bool,
    #[serde(default)]
    pub supports_dedup: bool,
    #[serde(default)]
    pub supports_tiering: bool,
    #[serde(default)]
    pub supports_remote_blob: bool,
    #[serde(default)]
    pub supports_registered_io: bool,
    #[serde(default)]
    pub supports_fuse_passthrough: bool,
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
            supports_full_encryption: false,
            supports_keychain: false,
            supports_compression: false,
            supports_dedup: false,
            supports_tiering: false,
            supports_remote_blob: false,
            supports_registered_io: false,
            supports_fuse_passthrough: false,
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

    pub fn requires_full_encryption(&self) -> bool {
        matches!(self, Self::SecureWorkspace)
    }

    /// Validates an explicit `EncryptionPolicy` against backend capabilities (`INV-025`, `INV-017`).
    pub fn validate_encryption(
        &self,
        policy: &EncryptionPolicy,
        meta_caps: &BackendCapabilities,
        blob_caps: &BackendCapabilities,
    ) -> FsResult<()> {
        self.validate(meta_caps, blob_caps)?;
        if self.requires_full_encryption() && policy.scope != EncryptionScope::FullEncryption {
            return Err(FsError::CapabilityUnsupported(format!(
                "profile {:?} requires FullEncryption policy, got {:?}",
                self, policy.scope
            )));
        }
        if policy.scope == EncryptionScope::FullEncryption
            && (!meta_caps.supports_full_encryption || !blob_caps.supports_full_encryption)
        {
            return Err(FsError::CapabilityUnsupported(
                "FullEncryption requested on backend without full encryption support".into(),
            ));
        }
        Ok(())
    }

    /// Validates Stage 6 capabilities (`RemoteWorkspace`, compression, same-domain dedup) (`INV-025`, `ADR-0017`).
    /// Returns `Ok(true)` when dedup under `FullEncryption` was explicitly opted in and requires an audit warning.
    pub fn validate_stage6(
        &self,
        meta_caps: &BackendCapabilities,
        blob_caps: &BackendCapabilities,
        encryption: &EncryptionPolicy,
        compression: &CompressionPolicy,
        dedup: &DedupPolicy,
    ) -> FsResult<bool> {
        self.validate_encryption(encryption, meta_caps, blob_caps)?;
        compression.validate()?;
        if *self == Self::RemoteWorkspace
            && !(blob_caps.supports_remote_blob || blob_caps.supports_tiering)
        {
            return Err(FsError::CapabilityUnsupported(
                "RemoteWorkspace profile requires a remote or tiered blob backend".into(),
            ));
        }
        if compression.is_enabled() && !blob_caps.supports_compression {
            return Err(FsError::CapabilityUnsupported(format!(
                "compression {:?} requested on blob backend without supports_compression",
                compression.algorithm
            )));
        }
        if dedup.enabled {
            if !blob_caps.supports_dedup {
                return Err(FsError::CapabilityUnsupported(
                    "deduplication requested on blob backend without supports_dedup".into(),
                ));
            }
            return dedup.validate(encryption);
        }
        Ok(false)
    }
}
