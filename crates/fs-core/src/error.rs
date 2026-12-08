use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::types::OperationId;

#[derive(Debug, Error, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsError {
    #[error("not found")]
    NotFound,
    #[error("already exists")]
    AlreadyExists,
    #[error("directory not empty")]
    NotEmpty,
    #[error("not a directory")]
    NotADirectory,
    #[error("is a directory")]
    IsADirectory,
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("namespace escape denied: {0}")]
    NamespaceEscape(String),
    #[error("quota exceeded: {0}")]
    QuotaExceeded(String),
    #[error("portability violation: {0}")]
    PortabilityViolation(String),
    #[error("rename would create directory cycle")]
    RenameCycle,
    #[error("transaction conflict: {0}")]
    Conflict(String),
    #[error("stale branch epoch (ESTALE)")]
    StaleEpoch,
    #[error("operation not supported (ENOTSUP)")]
    NotSupported,
    #[error("no space left on device (ENOSPC)")]
    NoSpace,
    #[error("change feed cursor expired or crossed rollback: resync required")]
    ResyncRequired,
    #[error("data or metadata corruption detected: {0}")]
    CorruptionDetected(String),
    #[error("incompatible format: {0}")]
    IncompatibleFormat(String),
    #[error("capability unsupported: {0}")]
    CapabilityUnsupported(String),
    #[error("storage pool is already locked by another writer: {0}")]
    PoolLocked(String),
    #[error("unknown commit outcome for operation {0}")]
    UnknownOutcome(OperationId),
    #[error("operation id {0} reused with mismatched payload digest")]
    OperationDigestMismatch(OperationId),
    #[error("io error: {0}")]
    Io(String),
    #[error("operation cancelled")]
    Cancelled,
    #[error("rate limit exceeded (EAGAIN): {0}")]
    RateLimited(String),
    #[error("operation would block (EWOULDBLOCK): {0}")]
    WouldBlock(String),
    #[error("too many hard links (EMLINK)")]
    TooManyLinks,
    #[error("decryption or authentication tag verification failed: {0}")]
    DecryptionFailed(String),
    #[error("key is locked or unavailable: {0}")]
    KeyLocked(String),
    #[error("merge conflict: {0}")]
    MergeConflict(String),
    #[error("sync target diverged: {0}")]
    SyncDiverged(String),
    #[error("stale or fenced lease {lease_id} (token {fencing_token}): {reason}")]
    StaleLease {
        lease_id: u64,
        fencing_token: u64,
        reason: String,
    },
    #[error("not shard leader (term {term}, leader hint {leader_hint:?})")]
    NotLeader {
        leader_hint: Option<u64>,
        term: u64,
    },
    #[error("wrong shard (expected shard {expected_shard}, epoch {shard_epoch})")]
    WrongShard {
        expected_shard: u64,
        shard_epoch: u64,
    },
    #[error("cross-shard atomic operation not supported (EXDEV): {0}")]
    CrossShardNotSupported(String),
    #[error("quorum unavailable: {0}")]
    QuorumUnavailable(String),
}

pub type FsResult<T> = Result<T, FsError>;
