use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::error::FsResult;
use crate::types::{BranchId, CommitId, PoolId, SessionId, VolumeId, WorkspaceId};

/// Supported AEAD cipher suites (`SEC-012`, `SEC-013`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum CipherSuite {
    #[default]
    XChaCha20Poly1305,
    Aes256Gcm,
}

/// Encryption coverage scope (`SEC-012`, `SEC-013`, `INV-017`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum EncryptionScope {
    #[default]
    None,
    DataOnly,
    FullEncryption,
}

/// Argon2id KDF cost parameters (`SEC-012`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KdfParams {
    pub memory_kib: u32,
    pub iterations: u32,
    pub parallelism: u32,
}

impl Default for KdfParams {
    fn default() -> Self {
        Self {
            memory_kib: 64 * 1024,
            iterations: 3,
            parallelism: 4,
        }
    }
}

impl KdfParams {
    /// Low-cost KDF parameters reserved strictly for fast deterministic unit tests.
    pub fn fast_for_tests() -> Self {
        Self {
            memory_kib: 1024,
            iterations: 1,
            parallelism: 1,
        }
    }
}

/// Storage encryption configuration (`SEC-012`, `SEC-013`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncryptionPolicy {
    pub scope: EncryptionScope,
    pub cipher: CipherSuite,
    pub kdf: KdfParams,
    pub block_size: usize,
}

impl Default for EncryptionPolicy {
    fn default() -> Self {
        Self {
            scope: EncryptionScope::None,
            cipher: CipherSuite::XChaCha20Poly1305,
            kdf: KdfParams::default(),
            block_size: crate::format::PFS_BLOCK_SIZE,
        }
    }
}

impl EncryptionPolicy {
    pub fn full_default() -> Self {
        Self {
            scope: EncryptionScope::FullEncryption,
            ..Self::default()
        }
    }

    pub fn is_encrypted(&self) -> bool {
        self.scope != EncryptionScope::None
    }
}

pub type KeySlotId = u32;

/// Credential kind bound to a `KeySlot` (`SEC-014`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum KeySlotKind {
    Argon2idPassphrase,
    OsKeychain,
    KmsEnvelope,
}

/// Public metadata for a wrapped Master Key slot (`KeySlot`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeySlotMeta {
    pub slot_id: KeySlotId,
    pub kind: KeySlotKind,
    pub label: String,
    pub key_epoch: u64,
    pub salt: [u8; 32],
    pub kdf: KdfParams,
    pub wrapped_key: Vec<u8>,
    pub wrap_nonce: Vec<u8>,
    pub key_id: Option<String>,
    pub revoked: bool,
    pub created_ns: u64,
}

/// Trait implemented by `fs-crypto` providers supplying or unwrapping 256-bit Master Keys (`SEC-014`).
pub trait KeyProvider: Send + Sync {
    fn kind(&self) -> KeySlotKind;
    fn provider_name(&self) -> &str;
    fn is_available(&self) -> bool;
    fn unwrap_slot(&self, slot: &KeySlotMeta) -> FsResult<[u8; 32]>;
    fn wrap_master_key(
        &self,
        slot_id: KeySlotId,
        label: &str,
        key_epoch: u64,
        master_key: &[u8; 32],
        now_ns: u64,
    ) -> FsResult<KeySlotMeta>;
}

/// Pluggable envelope KMS provider seam (`SEC-014`).
pub trait KmsProvider: Send + Sync {
    fn kms_name(&self) -> &str;
    fn wrap_dek(&self, key_id: &str, plaintext_dek: &[u8; 32]) -> FsResult<Vec<u8>>;
    fn unwrap_dek(&self, key_id: &str, wrapped_dek: &[u8]) -> FsResult<[u8; 32]>;
}

/// Audited security and lifecycle actions (`SEC-016`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AuditAction {
    KeyUnlock,
    KeyRotate,
    KeyRevoke,
    DecryptionError,
    IntegrityTamper,
    SyncNegotiate,
    SyncPublish,
    SyncAbort,
    MergeBegin,
    MergeCommit,
    MergeAbort,
    MountStart,
    MountStop,
    SandboxEnforce,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AuditOutcome {
    Success,
    Denied,
    Failed,
}

/// Structured security/lifecycle audit event (`SEC-016`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub seq: u64,
    pub timestamp_ns: u64,
    pub action: AuditAction,
    pub outcome: AuditOutcome,
    pub actor: String,
    pub pool_id: Option<PoolId>,
    pub volume_id: Option<VolumeId>,
    pub branch_id: Option<BranchId>,
    pub workspace_id: Option<WorkspaceId>,
    pub session_id: Option<SessionId>,
    pub commit_id: Option<CommitId>,
    pub detail: String,
}

impl AuditEvent {
    pub fn new(
        action: AuditAction,
        outcome: AuditOutcome,
        actor: impl Into<String>,
        detail: impl Into<String>,
        timestamp_ns: u64,
    ) -> Self {
        Self {
            seq: 0,
            timestamp_ns,
            action,
            outcome,
            actor: actor.into(),
            pool_id: None,
            volume_id: None,
            branch_id: None,
            workspace_id: None,
            session_id: None,
            commit_id: None,
            detail: detail.into(),
        }
    }
}

/// Tamper-evident or in-memory audit event sink (`SEC-016`).
pub trait AuditSink: Send + Sync {
    fn record(&self, event: AuditEvent) -> FsResult<u64>;
    fn recent(&self, limit: usize) -> FsResult<Vec<AuditEvent>> {
        let _ = limit;
        Ok(Vec::new())
    }
    fn verify_chain(&self) -> FsResult<()> {
        Ok(())
    }
}

/// Default no-op audit sink when auditing is not explicitly attached.
#[derive(Debug, Default)]
pub struct NoopAuditSink;

impl AuditSink for NoopAuditSink {
    fn record(&self, _event: AuditEvent) -> FsResult<u64> {
        Ok(0)
    }
}

pub type SharedKeyProvider = Arc<dyn KeyProvider>;
pub type SharedKmsProvider = Arc<dyn KmsProvider>;
pub type SharedAuditSink = Arc<dyn AuditSink>;
