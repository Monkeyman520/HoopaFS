//! HoopaFS Stage 5A cryptographic primitives (`fs-crypto`).
//!
//! Provides:
//! - [`aead`]: `MasterKey` (`ZeroizeOnDrop`), `AeadCipher` (`XChaCha20-Poly1305` and
//!   `AES-256-GCM`), domain-separated `derive_epoch_subkey`, and `EpochNonceAllocator`.
//! - [`slots`]: `Argon2id` KDF and versioned `KeySlotTable` for multi-provider wrapping,
//!   rotation, and revocation without bulk re-encryption.
//! - [`providers`]: `PassphraseKeyProvider`, `OsKeychainProvider` (`INV-025` honest
//!   `CapabilityUnsupported` fallback), `FileEnvelopeKmsProvider`, and `KmsKeyProvider`.
//! - [`audit`]: `JsonlAuditSink` (append-only BLAKE3-chained JSONL + bounded ring),
//!   `MemoryAuditSink`, and `CompositeAuditSink`.

pub mod aead;
pub mod audit;
pub mod providers;
pub mod slots;

pub use aead::{
    build_aad, derive_epoch_subkey, nonce_len_for, AeadCipher, EpochNonceAllocator,
    InMemoryNonceAuditRecorder, MasterKey, NonceAuditRecorder, AAD_KEYSLOT_WRAP,
    AAD_KMS_ENVELOPE, AAD_LIVE_PAGE, AAD_LIVE_RECORD, AAD_LIVE_SUPERBLOCK, AAD_PFS_BLOCK,
    AAD_PFS_MANIFEST, AAD_PFS_METADATA, AEAD_TAG_LEN, AES256_GCM_NONCE_LEN, MAX_AES_EPOCH,
    MAX_AES_SEQ, XCHACHA20_NONCE_LEN,
};
pub use audit::{AuditLogEntry, CompositeAuditSink, JsonlAuditSink, MemoryAuditSink};
pub use providers::{
    FileEnvelopeKmsProvider, KmsKeyProvider, OsKeychainProvider, PassphraseKeyProvider,
};
pub use slots::{derive_argon2id_kek, slot_wrap_aad, unwrap_with_key, wrap_with_key, KeySlotTable};
