//! AEAD cipher wrappers, zeroizing MasterKey, domain-separated subkey derivation,
//! and collision-free monotonic epoch nonce allocation (`SEC-012`, `SEC-013`, `INV-017`).

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce as AesNonce};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use parking_lot::Mutex;
use rand::rngs::OsRng;
use rand::RngCore;
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use fs_core::{CipherSuite, FsError, FsResult};

/// Nonce length in bytes for `CipherSuite::XChaCha20Poly1305` (192-bit).
pub const XCHACHA20_NONCE_LEN: usize = 24;
/// Nonce length in bytes for `CipherSuite::Aes256Gcm` (96-bit).
pub const AES256_GCM_NONCE_LEN: usize = 12;
/// Authentication tag length in bytes for both supported AEAD suites (128-bit).
pub const AEAD_TAG_LEN: usize = 16;
/// Maximum epoch representable in a 48-bit packed AES-256-GCM nonce field.
pub const MAX_AES_EPOCH: u64 = (1u64 << 48) - 1;
/// Maximum sequence number representable in a 48-bit packed AES-256-GCM nonce field.
pub const MAX_AES_SEQ: u64 = (1u64 << 48) - 1;

/// Standard AAD domain separation tags for HoopaFS subsystems.
pub const AAD_KEYSLOT_WRAP: &[u8] = b"hoopafs-keyslot-wrap-v1";
pub const AAD_KMS_ENVELOPE: &[u8] = b"hoopafs-kms-envelope-v1";
pub const AAD_PFS_MANIFEST: &[u8] = b"hoopafs-pfs-manifest-v1";
pub const AAD_PFS_METADATA: &[u8] = b"hoopafs-pfs-metadata-v1";
pub const AAD_PFS_BLOCK: &[u8] = b"hoopafs-pfs-block-v1";
pub const AAD_LIVE_SUPERBLOCK: &[u8] = b"hoopafs-live-superblock-v1";
pub const AAD_LIVE_RECORD: &[u8] = b"hoopafs-live-record-v1";
pub const AAD_LIVE_PAGE: &[u8] = b"hoopafs-live-page-v1";

/// 256-bit Master Key material zeroized automatically on drop.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct MasterKey {
    bytes: [u8; 32],
}

impl MasterKey {
    /// Generate a fresh cryptographically random 256-bit Master Key via `OsRng`.
    pub fn random() -> Self {
        let mut bytes = [0u8; 32];
        OsRng.fill_bytes(&mut bytes);
        Self { bytes }
    }

    /// Construct a `MasterKey` from raw 32-byte key material.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self { bytes }
    }

    /// Construct a `MasterKey` from a byte slice, rejecting lengths other than 32.
    pub fn from_slice(slice: &[u8]) -> FsResult<Self> {
        let arr: [u8; 32] = slice.try_into().map_err(|_| {
            FsError::InvalidArgument(format!(
                "master key must be 32 bytes, got {}",
                slice.len()
            ))
        })?;
        Ok(Self { bytes: arr })
    }

    /// Borrow the raw 32-byte key material.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.bytes
    }
}

impl fmt::Debug for MasterKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MasterKey([REDACTED])")
    }
}

impl PartialEq for MasterKey {
    fn eq(&self, other: &Self) -> bool {
        let mut diff = 0u8;
        for (a, b) in self.bytes.iter().zip(other.bytes.iter()) {
            diff |= a ^ b;
        }
        diff == 0
    }
}

impl Eq for MasterKey {}

/// Build a canonical length-prefixed AAD buffer from a domain tag and context bytes.
pub fn build_aad(domain_tag: &[u8], context: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + domain_tag.len() + 8 + context.len());
    out.extend_from_slice(&(domain_tag.len() as u64).to_le_bytes());
    out.extend_from_slice(domain_tag);
    out.extend_from_slice(&(context.len() as u64).to_le_bytes());
    out.extend_from_slice(context);
    out
}

/// Derive a domain-separated, epoch-bound 256-bit subkey via `blake3::derive_key`.
///
/// Pairing per-epoch subkeys with deterministic `(object_or_page_id, seq)` nonces
/// guarantees zero `(key, nonce)` collisions across crashes and epoch increments
/// for both 96-bit `AES-256-GCM` and 192-bit `XChaCha20-Poly1305`.
pub fn derive_epoch_subkey(master_key: &MasterKey, domain_tag: &[u8], key_epoch: u64) -> MasterKey {
    let mut input = Zeroizing::new(Vec::with_capacity(32 + 8 + 8 + domain_tag.len()));
    input.extend_from_slice(master_key.as_bytes());
    input.extend_from_slice(&key_epoch.to_le_bytes());
    input.extend_from_slice(&(domain_tag.len() as u64).to_le_bytes());
    input.extend_from_slice(domain_tag);

    let derived = blake3::derive_key("hoopafs-epoch-subkey-v1", &input);
    MasterKey::from_bytes(derived)
}

/// Authenticated Encryption with Associated Data (AEAD) wrapper supporting
/// `XChaCha20-Poly1305` (24-byte nonce) and `AES-256-GCM` (12-byte nonce).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AeadCipher {
    suite: CipherSuite,
}

impl AeadCipher {
    pub fn new(suite: CipherSuite) -> Self {
        Self { suite }
    }

    pub fn suite(&self) -> CipherSuite {
        self.suite
    }

    pub fn nonce_len(&self) -> usize {
        nonce_len_for(self.suite)
    }

    pub fn tag_len(&self) -> usize {
        AEAD_TAG_LEN
    }

    /// Encrypt and authenticate `plaintext` with `aad` using a `MasterKey`.
    pub fn seal(
        &self,
        key: &MasterKey,
        nonce: &[u8],
        aad: &[u8],
        plaintext: &[u8],
    ) -> FsResult<Vec<u8>> {
        self.seal_raw(key.as_bytes(), nonce, aad, plaintext)
    }

    /// Verify authentication tag and decrypt `ciphertext` with `aad` using a `MasterKey`.
    /// Returns `FsError::DecryptionFailed` on any authentication tag or ciphertext mismatch.
    pub fn open(
        &self,
        key: &MasterKey,
        nonce: &[u8],
        aad: &[u8],
        ciphertext: &[u8],
    ) -> FsResult<Vec<u8>> {
        self.open_raw(key.as_bytes(), nonce, aad, ciphertext)
    }

    /// Encrypt and authenticate using raw 32-byte key material (e.g. an ephemeral KEK).
    pub fn seal_raw(
        &self,
        key: &[u8; 32],
        nonce: &[u8],
        aad: &[u8],
        plaintext: &[u8],
    ) -> FsResult<Vec<u8>> {
        self.validate_nonce_len(nonce)?;
        let payload = Payload {
            msg: plaintext,
            aad,
        };
        match self.suite {
            CipherSuite::XChaCha20Poly1305 => {
                let cipher = XChaCha20Poly1305::new(key.into());
                cipher
                    .encrypt(XNonce::from_slice(nonce), payload)
                    .map_err(|_| FsError::InvalidArgument("xchacha20poly1305 seal failed".into()))
            }
            CipherSuite::Aes256Gcm => {
                let cipher = Aes256Gcm::new(key.into());
                cipher
                    .encrypt(AesNonce::from_slice(nonce), payload)
                    .map_err(|_| FsError::InvalidArgument("aes256gcm seal failed".into()))
            }
        }
    }

    /// Verify and decrypt using raw 32-byte key material.
    pub fn open_raw(
        &self,
        key: &[u8; 32],
        nonce: &[u8],
        aad: &[u8],
        ciphertext: &[u8],
    ) -> FsResult<Vec<u8>> {
        self.validate_nonce_len(nonce)?;
        if ciphertext.len() < AEAD_TAG_LEN {
            return Err(FsError::DecryptionFailed(
                "ciphertext shorter than AEAD authentication tag".into(),
            ));
        }
        let payload = Payload {
            msg: ciphertext,
            aad,
        };
        match self.suite {
            CipherSuite::XChaCha20Poly1305 => {
                let cipher = XChaCha20Poly1305::new(key.into());
                cipher
                    .decrypt(XNonce::from_slice(nonce), payload)
                    .map_err(|_| {
                        FsError::DecryptionFailed(
                            "xchacha20poly1305 authentication tag verification failed".into(),
                        )
                    })
            }
            CipherSuite::Aes256Gcm => {
                let cipher = Aes256Gcm::new(key.into());
                cipher
                    .decrypt(AesNonce::from_slice(nonce), payload)
                    .map_err(|_| {
                        FsError::DecryptionFailed(
                            "aes256gcm authentication tag verification failed".into(),
                        )
                    })
            }
        }
    }

    fn validate_nonce_len(&self, nonce: &[u8]) -> FsResult<()> {
        let expected = self.nonce_len();
        if nonce.len() != expected {
            return Err(FsError::InvalidArgument(format!(
                "invalid nonce length for {:?}: expected {} bytes, got {}",
                self.suite,
                expected,
                nonce.len()
            )));
        }
        Ok(())
    }
}

/// Return the required nonce length in bytes for a `CipherSuite`.
pub const fn nonce_len_for(suite: CipherSuite) -> usize {
    match suite {
        CipherSuite::XChaCha20Poly1305 => XCHACHA20_NONCE_LEN,
        CipherSuite::Aes256Gcm => AES256_GCM_NONCE_LEN,
    }
}

/// Optional callback trait for auditing every emitted nonce and asserting uniqueness.
pub trait NonceAuditRecorder: Send + Sync {
    fn record_nonce(
        &self,
        cipher: CipherSuite,
        domain_tag: &[u8],
        key_epoch: u64,
        object_or_page_id: u64,
        seq: u64,
        nonce: &[u8],
    ) -> FsResult<()>;
}

/// Thread-safe in-memory nonce uniqueness auditor for tests and fault-injection harnesses.
#[derive(Debug, Default)]
pub struct InMemoryNonceAuditRecorder {
    seen: Mutex<HashSet<(u8, Vec<u8>)>>,
}

impl InMemoryNonceAuditRecorder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn recorded_count(&self) -> usize {
        self.seen.lock().len()
    }
}

impl NonceAuditRecorder for InMemoryNonceAuditRecorder {
    fn record_nonce(
        &self,
        cipher: CipherSuite,
        _domain_tag: &[u8],
        key_epoch: u64,
        _object_or_page_id: u64,
        seq: u64,
        nonce: &[u8],
    ) -> FsResult<()> {
        let suite_id = match cipher {
            CipherSuite::XChaCha20Poly1305 => 1u8,
            CipherSuite::Aes256Gcm => 2u8,
        };
        let mut guard = self.seen.lock();
        if !guard.insert((suite_id, nonce.to_vec())) {
            return Err(FsError::CorruptionDetected(format!(
                "duplicate nonce detected at epoch={}, seq={}",
                key_epoch, seq
            )));
        }
        Ok(())
    }
}

/// Monotonic, epoch-scoped deterministic Nonce allocator.
///
/// Guarantees zero `(key, nonce)` reuse within an epoch and across epoch bumps:
/// - `XChaCha20Poly1305` (24 bytes): `[key_epoch(8B) | seq(8B) | domain_obj_digest(8B)]`
/// - `Aes256Gcm` (12 bytes): `[key_epoch(6B) | seq(6B)]` (48-bit epoch x 48-bit seq)
pub struct EpochNonceAllocator {
    cipher: CipherSuite,
    key_epoch: u64,
    next_seq: u64,
    max_seq: u64,
    exhausted: bool,
    recorder: Option<Arc<dyn NonceAuditRecorder>>,
}

impl fmt::Debug for EpochNonceAllocator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EpochNonceAllocator")
            .field("cipher", &self.cipher)
            .field("key_epoch", &self.key_epoch)
            .field("next_seq", &self.next_seq)
            .field("max_seq", &self.max_seq)
            .field("exhausted", &self.exhausted)
            .finish()
    }
}

impl EpochNonceAllocator {
    /// Create a new allocator starting at `key_epoch` and `seq = 0`.
    pub fn new(cipher: CipherSuite, key_epoch: u64) -> FsResult<Self> {
        Self::with_state(cipher, key_epoch, 0)
    }

    /// Restore an allocator at a persisted `(key_epoch, next_seq)` state.
    pub fn with_state(cipher: CipherSuite, key_epoch: u64, next_seq: u64) -> FsResult<Self> {
        let default_max = match cipher {
            CipherSuite::XChaCha20Poly1305 => u64::MAX,
            CipherSuite::Aes256Gcm => MAX_AES_SEQ,
        };
        if cipher == CipherSuite::Aes256Gcm && key_epoch > MAX_AES_EPOCH {
            return Err(FsError::KeyLocked(format!(
                "AES-256-GCM key_epoch {} exceeds 48-bit limit {}",
                key_epoch, MAX_AES_EPOCH
            )));
        }
        if next_seq > default_max {
            return Err(FsError::KeyLocked(format!(
                "nonce sequence {} exceeds cipher limit {}",
                next_seq, default_max
            )));
        }
        Ok(Self {
            cipher,
            key_epoch,
            next_seq,
            max_seq: default_max,
            exhausted: false,
            recorder: None,
        })
    }

    /// Configure an inclusive maximum sequence limit for this epoch (must not exceed cipher limit).
    pub fn with_max_seq(mut self, max_seq: u64) -> FsResult<Self> {
        let cipher_max = match self.cipher {
            CipherSuite::XChaCha20Poly1305 => u64::MAX,
            CipherSuite::Aes256Gcm => MAX_AES_SEQ,
        };
        if max_seq > cipher_max {
            return Err(FsError::InvalidArgument(format!(
                "max_seq {} exceeds cipher limit {}",
                max_seq, cipher_max
            )));
        }
        if self.next_seq > max_seq {
            self.exhausted = true;
        }
        self.max_seq = max_seq;
        Ok(self)
    }

    /// Attach an optional `NonceAuditRecorder`.
    pub fn with_recorder(mut self, recorder: Arc<dyn NonceAuditRecorder>) -> Self {
        self.recorder = Some(recorder);
        self
    }

    pub fn cipher(&self) -> CipherSuite {
        self.cipher
    }

    pub fn key_epoch(&self) -> u64 {
        self.key_epoch
    }

    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub fn is_exhausted(&self) -> bool {
        self.exhausted
    }

    /// Allocate the next unique deterministic nonce in the current epoch.
    pub fn next_nonce(&mut self, domain_tag: &[u8], object_or_page_id: u64) -> FsResult<Vec<u8>> {
        if self.exhausted || self.next_seq > self.max_seq {
            return Err(FsError::KeyLocked(format!(
                "epoch {} nonce counter exhausted (max_seq={}); bump epoch or rotate key",
                self.key_epoch, self.max_seq
            )));
        }
        let seq = self.next_seq;
        let nonce = Self::encode_epoch_seq_nonce(
            self.cipher,
            domain_tag,
            self.key_epoch,
            object_or_page_id,
            seq,
        )?;

        if let Some(ref rec) = self.recorder {
            rec.record_nonce(
                self.cipher,
                domain_tag,
                self.key_epoch,
                object_or_page_id,
                seq,
                &nonce,
            )?;
        }

        if seq == self.max_seq || seq == u64::MAX {
            self.exhausted = true;
        } else {
            self.next_seq = seq + 1;
        }
        Ok(nonce)
    }

    /// Advance `key_epoch` by 1 and reset `seq` to 0 (used on recovery or explicit epoch bump).
    pub fn bump_epoch(&mut self) -> FsResult<u64> {
        let next_epoch = self.key_epoch.checked_add(1).ok_or_else(|| {
            FsError::KeyLocked("key_epoch overflowed u64::MAX; master key rotation required".into())
        })?;
        if self.cipher == CipherSuite::Aes256Gcm && next_epoch > MAX_AES_EPOCH {
            return Err(FsError::KeyLocked(format!(
                "AES-256-GCM key_epoch {} exceeds 48-bit limit",
                next_epoch
            )));
        }
        self.key_epoch = next_epoch;
        self.next_seq = 0;
        self.exhausted = false;
        Ok(self.key_epoch)
    }

    /// Encode a deterministic nonce from `(key_epoch, seq)` plus `(domain_tag, object_or_page_id)`.
    pub fn encode_epoch_seq_nonce(
        cipher: CipherSuite,
        domain_tag: &[u8],
        key_epoch: u64,
        object_or_page_id: u64,
        seq: u64,
    ) -> FsResult<Vec<u8>> {
        match cipher {
            CipherSuite::XChaCha20Poly1305 => {
                let mut h = blake3::Hasher::new();
                h.update(b"hoopafs-nonce-tag-v1");
                h.update(&(domain_tag.len() as u64).to_le_bytes());
                h.update(domain_tag);
                h.update(&object_or_page_id.to_le_bytes());
                let digest = h.finalize();

                let mut nonce = Vec::with_capacity(XCHACHA20_NONCE_LEN);
                nonce.extend_from_slice(&key_epoch.to_le_bytes());
                nonce.extend_from_slice(&seq.to_le_bytes());
                nonce.extend_from_slice(&digest.as_bytes()[..8]);
                Ok(nonce)
            }
            CipherSuite::Aes256Gcm => {
                if key_epoch > MAX_AES_EPOCH {
                    return Err(FsError::KeyLocked(format!(
                        "AES-256-GCM key_epoch {} exceeds 48-bit limit",
                        key_epoch
                    )));
                }
                if seq > MAX_AES_SEQ {
                    return Err(FsError::KeyLocked(format!(
                        "AES-256-GCM seq {} exceeds 48-bit limit",
                        seq
                    )));
                }
                let mut nonce = Vec::with_capacity(AES256_GCM_NONCE_LEN);
                nonce.extend_from_slice(&key_epoch.to_le_bytes()[..6]);
                nonce.extend_from_slice(&seq.to_le_bytes()[..6]);
                Ok(nonce)
            }
        }
    }

    /// Derive a deterministic page/object nonce from `(key_epoch, object_or_page_id, seq)`.
    ///
    /// Intended for page-level storage backends (such as `RedbSingleFileStore`) paired with
    /// `derive_epoch_subkey(master_key, domain_tag, key_epoch)` so `(domain_tag, key_epoch)`
    /// selects an independent 256-bit subkey and `(object_or_page_id, seq)` uniquely
    /// identifies the nonce within that subkey.
    pub fn derive_page_nonce(
        cipher: CipherSuite,
        domain_tag: &[u8],
        key_epoch: u64,
        object_or_page_id: u64,
        seq: u64,
    ) -> FsResult<Vec<u8>> {
        match cipher {
            CipherSuite::XChaCha20Poly1305 => {
                let mut h = blake3::Hasher::new();
                h.update(b"hoopafs-page-nonce-v1");
                h.update(&(domain_tag.len() as u64).to_le_bytes());
                h.update(domain_tag);
                h.update(&key_epoch.to_le_bytes());
                let digest = h.finalize();

                let mut nonce = Vec::with_capacity(XCHACHA20_NONCE_LEN);
                nonce.extend_from_slice(&digest.as_bytes()[..8]);
                nonce.extend_from_slice(&object_or_page_id.to_le_bytes());
                nonce.extend_from_slice(&seq.to_le_bytes());
                Ok(nonce)
            }
            CipherSuite::Aes256Gcm => {
                if object_or_page_id > MAX_AES_EPOCH || seq > MAX_AES_SEQ {
                    return Err(FsError::InvalidArgument(format!(
                        "page_id {} or write_seq {} exceeds 48-bit AES-GCM page nonce capacity",
                        object_or_page_id, seq
                    )));
                }
                let mut nonce = Vec::with_capacity(AES256_GCM_NONCE_LEN);
                nonce.extend_from_slice(&object_or_page_id.to_le_bytes()[..6]);
                nonce.extend_from_slice(&seq.to_le_bytes()[..6]);
                Ok(nonce)
            }
        }
    }
}
