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
    #[serde(default)]
    pub supports_remote_metadata: bool,
    #[serde(default)]
    pub supports_leases_and_fencing: bool,
    #[serde(default)]
    pub supports_consensus_ha: bool,
    #[serde(default)]
    pub supports_sharding: bool,
    #[serde(default)]
    pub supports_quorum_data: bool,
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
            supports_remote_metadata: false,
            supports_leases_and_fencing: false,
            supports_consensus_ha: false,
            supports_sharding: false,
            supports_quorum_data: false,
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

/// Stage 7 distributed capability requirements validated against `BackendCapabilities` (`INV-025`, `ADR-0018`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stage7ClusterRequirements {
    pub require_remote_metadata: bool,
    pub require_leases_and_fencing: bool,
    pub require_consensus_ha: bool,
    pub require_sharding: bool,
    pub require_quorum_data: bool,
}

impl FilesystemProfile {
    /// Validates Stage 7 distributed capabilities without silent fallback (`INV-025`, `ADR-0018`).
    pub fn validate_stage7(
        &self,
        meta_caps: &BackendCapabilities,
        blob_caps: &BackendCapabilities,
        reqs: &Stage7ClusterRequirements,
    ) -> FsResult<()> {
        self.validate(meta_caps, blob_caps)?;
        if reqs.require_remote_metadata && !meta_caps.supports_remote_metadata {
            return Err(FsError::CapabilityUnsupported(
                "Stage 7 remote metadata requested on backend without supports_remote_metadata".into(),
            ));
        }
        if reqs.require_leases_and_fencing
            && (!meta_caps.supports_leases_and_fencing || !blob_caps.supports_leases_and_fencing)
        {
            return Err(FsError::CapabilityUnsupported(
                "Stage 7 lease/fencing requested on backend without supports_leases_and_fencing".into(),
            ));
        }
        if reqs.require_consensus_ha && !meta_caps.supports_consensus_ha {
            return Err(FsError::CapabilityUnsupported(
                "Stage 7 Raft HA consensus requested on backend without supports_consensus_ha".into(),
            ));
        }
        if reqs.require_sharding && !meta_caps.supports_sharding {
            return Err(FsError::CapabilityUnsupported(
                "Stage 7 Volume sharding requested on backend without supports_sharding".into(),
            ));
        }
        if reqs.require_quorum_data && !blob_caps.supports_quorum_data {
            return Err(FsError::CapabilityUnsupported(
                "Stage 7 quorum data plane requested on blob backend without supports_quorum_data".into(),
            ));
        }
        Ok(())
    }
}
