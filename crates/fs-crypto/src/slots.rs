//! Argon2id key derivation and versioned multi-slot Master Key management (`SEC-012`, `SEC-014`).
//!
//! Raw Master Keys are never persisted in plaintext; each `KeySlotMeta` wraps the 256-bit
//! Master Key independently using a slot-specific KEK derived from Argon2id, the OS
//! Keychain, or a `KmsProvider`.

use std::sync::Arc;

use argon2::{Algorithm, Argon2, Params, Version};
use rand::rngs::OsRng;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

use fs_core::{
    CipherSuite, FsError, FsResult, KdfParams, KeyProvider, KeySlotId, KeySlotKind, KeySlotMeta,
};

use crate::aead::{
    AeadCipher, MasterKey, AAD_KEYSLOT_WRAP, AEAD_TAG_LEN, XCHACHA20_NONCE_LEN,
};

/// Expected wrapped key length: 32-byte MasterKey + 16-byte AEAD authentication tag.
const WRAPPED_MASTER_KEY_LEN: usize = 32 + AEAD_TAG_LEN;

/// Derive a 256-bit Key Encryption Key (KEK) from a passphrase and 32-byte salt using `Argon2id` (`V0x13`).
pub fn derive_argon2id_kek(
    passphrase: &[u8],
    salt: &[u8; 32],
    kdf: KdfParams,
) -> FsResult<Zeroizing<[u8; 32]>> {
    if kdf.memory_kib == 0 || kdf.iterations == 0 || kdf.parallelism == 0 {
        return Err(FsError::InvalidArgument(
            "argon2id parameters must all be non-zero".into(),
        ));
    }
    let params = Params::new(kdf.memory_kib, kdf.iterations, kdf.parallelism, Some(32))
        .map_err(|e| FsError::InvalidArgument(format!("invalid Argon2id params: {e}")))?;
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut kek = Zeroizing::new([0u8; 32]);
    argon2
        .hash_password_into(passphrase, salt, &mut *kek)
        .map_err(|e| FsError::InvalidArgument(format!("argon2id derivation failed: {e}")))?;
    Ok(kek)
}

/// Build canonical AAD binding immutable `KeySlotMeta` fields to the wrapped Master Key.
pub fn slot_wrap_aad(
    slot_id: KeySlotId,
    kind: KeySlotKind,
    key_epoch: u64,
    salt: &[u8; 32],
    key_id: Option<&str>,
) -> Vec<u8> {
    let kind_byte = match kind {
        KeySlotKind::Argon2idPassphrase => 1u8,
        KeySlotKind::OsKeychain => 2u8,
        KeySlotKind::KmsEnvelope => 3u8,
    };
    let key_id_bytes = key_id.map(str::as_bytes).unwrap_or(&[]);
    let mut aad = Vec::with_capacity(
        AAD_KEYSLOT_WRAP.len() + 4 + 1 + 8 + 32 + 1 + 8 + key_id_bytes.len(),
    );
    aad.extend_from_slice(AAD_KEYSLOT_WRAP);
    aad.extend_from_slice(&slot_id.to_le_bytes());
    aad.push(kind_byte);
    aad.extend_from_slice(&key_epoch.to_le_bytes());
    aad.extend_from_slice(salt);
    if let Some(id) = key_id {
        aad.push(1);
        aad.extend_from_slice(&(id.len() as u64).to_le_bytes());
        aad.extend_from_slice(id.as_bytes());
    } else {
        aad.push(0);
    }
    aad
}

/// Wrap `master_key` using a 32-byte KEK into a `KeySlotMeta`.
#[allow(clippy::too_many_arguments)]
pub fn wrap_with_key(
    kek: &[u8; 32],
    slot_id: KeySlotId,
    kind: KeySlotKind,
    label: impl Into<String>,
    key_epoch: u64,
    salt: [u8; 32],
    kdf: KdfParams,
    key_id: Option<String>,
    master_key: &MasterKey,
    now_ns: u64,
) -> FsResult<KeySlotMeta> {
    let mut wrap_nonce = vec![0u8; XCHACHA20_NONCE_LEN];
    OsRng.fill_bytes(&mut wrap_nonce);

    let aad = slot_wrap_aad(slot_id, kind, key_epoch, &salt, key_id.as_deref());
    let cipher = AeadCipher::new(CipherSuite::XChaCha20Poly1305);
    let wrapped_key = cipher.seal_raw(kek, &wrap_nonce, &aad, master_key.as_bytes())?;

    Ok(KeySlotMeta {
        slot_id,
        kind,
        label: label.into(),
        key_epoch,
        salt,
        kdf,
        wrapped_key,
        wrap_nonce,
        key_id,
        revoked: false,
        created_ns: now_ns,
    })
}

/// Unwrap a `KeySlotMeta` using the corresponding 32-byte KEK.
///
/// Rejects revoked slots (`PermissionDenied`), malformed slot payloads (`CorruptionDetected`),
/// and wrong KEKs / tampered slot metadata (`DecryptionFailed`).
pub fn unwrap_with_key(kek: &[u8; 32], slot: &KeySlotMeta) -> FsResult<MasterKey> {
    if slot.revoked {
        return Err(FsError::PermissionDenied(format!(
            "key slot {} ('{}') is revoked",
            slot.slot_id, slot.label
        )));
    }
    if slot.wrap_nonce.len() != XCHACHA20_NONCE_LEN {
        return Err(FsError::CorruptionDetected(format!(
            "key slot {} has invalid wrap_nonce length {} (expected {})",
            slot.slot_id,
            slot.wrap_nonce.len(),
            XCHACHA20_NONCE_LEN
        )));
    }
    if slot.wrapped_key.len() != WRAPPED_MASTER_KEY_LEN {
        return Err(FsError::CorruptionDetected(format!(
            "key slot {} has invalid wrapped_key length {} (expected {})",
            slot.slot_id,
            slot.wrapped_key.len(),
            WRAPPED_MASTER_KEY_LEN
        )));
    }

    let aad = slot_wrap_aad(
        slot.slot_id,
        slot.kind,
        slot.key_epoch,
        &slot.salt,
        slot.key_id.as_deref(),
    );
    let cipher = AeadCipher::new(CipherSuite::XChaCha20Poly1305);
    let plaintext = Zeroizing::new(cipher.open_raw(
        kek,
        &slot.wrap_nonce,
        &aad,
        &slot.wrapped_key,
    )?);
    MasterKey::from_slice(&plaintext)
}

/// Versioned table of wrapped Master Key slots supporting multi-provider unlock,
/// non-destructive credential rotation, and slot revocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeySlotTable {
    slots: Vec<KeySlotMeta>,
    next_slot_id: KeySlotId,
}

impl Default for KeySlotTable {
    fn default() -> Self {
        Self::new()
    }
}

impl KeySlotTable {
    /// Create an empty `KeySlotTable`.
    pub fn new() -> Self {
        Self {
            slots: Vec::new(),
            next_slot_id: 1,
        }
    }

    /// Reconstruct a `KeySlotTable` from persisted `KeySlotMeta` entries, checking uniqueness.
    pub fn from_slots(slots: Vec<KeySlotMeta>) -> FsResult<Self> {
        let mut seen = std::collections::HashSet::with_capacity(slots.len());
        let mut max_id = 0u32;
        for slot in &slots {
            if !seen.insert(slot.slot_id) {
                return Err(FsError::CorruptionDetected(format!(
                    "duplicate key slot_id {} in key slot table",
                    slot.slot_id
                )));
            }
            max_id = max_id.max(slot.slot_id);
        }
        let next_slot_id = max_id
            .checked_add(1)
            .ok_or_else(|| FsError::InvalidArgument("key slot_id space exhausted".into()))?;
        Ok(Self {
            slots,
            next_slot_id: next_slot_id.max(1),
        })
    }

    pub fn slots(&self) -> &[KeySlotMeta] {
        &self.slots
    }

    pub fn active_slots(&self) -> Vec<&KeySlotMeta> {
        self.slots.iter().filter(|s| !s.revoked).collect()
    }

    pub fn get(&self, slot_id: KeySlotId) -> Option<&KeySlotMeta> {
        self.slots.iter().find(|s| s.slot_id == slot_id)
    }

    pub fn next_slot_id(&self) -> KeySlotId {
        self.next_slot_id
    }

    /// Ensure at least one non-revoked key slot exists.
    pub fn verify_not_empty(&self) -> FsResult<()> {
        if self.slots.iter().any(|s| !s.revoked) {
            Ok(())
        } else {
            Err(FsError::KeyLocked(
                "no active key slots present in key slot table".into(),
            ))
        }
    }

    /// Wrap `master_key` using `provider` and append a new `KeySlotMeta`.
    pub fn add_slot(
        &mut self,
        provider: &dyn KeyProvider,
        label: impl Into<String>,
        key_epoch: u64,
        master_key: &MasterKey,
        now_ns: u64,
    ) -> FsResult<KeySlotMeta> {
        let slot_id = self.next_slot_id;
        let next_id = slot_id
            .checked_add(1)
            .ok_or_else(|| FsError::InvalidArgument("key slot_id space exhausted".into()))?;
        let label_str = label.into();
        let meta = provider.wrap_master_key(
            slot_id,
            &label_str,
            key_epoch,
            master_key.as_bytes(),
            now_ns,
        )?;
        if meta.slot_id != slot_id {
            return Err(FsError::InvalidArgument(format!(
                "provider returned mismatched slot_id {} (expected {})",
                meta.slot_id, slot_id
            )));
        }
        if meta.revoked {
            return Err(FsError::InvalidArgument(
                "newly created key slot must not be revoked".into(),
            ));
        }
        self.slots.push(meta.clone());
        self.next_slot_id = next_id;
        Ok(meta)
    }

    /// Insert a pre-constructed `KeySlotMeta`, enforcing unique `slot_id`.
    pub fn push_slot(&mut self, slot: KeySlotMeta) -> FsResult<()> {
        if self.slots.iter().any(|s| s.slot_id == slot.slot_id) {
            return Err(FsError::AlreadyExists);
        }
        if slot.slot_id >= self.next_slot_id {
            self.next_slot_id = slot
                .slot_id
                .checked_add(1)
                .ok_or_else(|| FsError::InvalidArgument("key slot_id space exhausted".into()))?;
        }
        self.slots.push(slot);
        Ok(())
    }

    /// Mark an existing slot as revoked so it can no longer unlock the Master Key.
    pub fn revoke_slot(&mut self, slot_id: KeySlotId) -> FsResult<()> {
        let slot = self
            .slots
            .iter_mut()
            .find(|s| s.slot_id == slot_id)
            .ok_or(FsError::NotFound)?;
        slot.revoked = true;
        Ok(())
    }

    /// Rotate an existing credential slot by wrapping the same `master_key` into a new slot
    /// first and only then revoking `old_slot_id` (fail-safe ordering).
    pub fn rotate_slot(
        &mut self,
        old_slot_id: KeySlotId,
        new_provider: &dyn KeyProvider,
        new_label: impl Into<String>,
        new_key_epoch: u64,
        master_key: &MasterKey,
        now_ns: u64,
    ) -> FsResult<KeySlotMeta> {
        if self.get(old_slot_id).is_none() {
            return Err(FsError::NotFound);
        }
        let new_meta =
            self.add_slot(new_provider, new_label, new_key_epoch, master_key, now_ns)?;
        self.revoke_slot(old_slot_id)?;
        Ok(new_meta)
    }

    /// Generate a new random `MasterKey`, wrap it for every supplied `(provider, label)` at
    /// `new_key_epoch`, and revoke all prior slots only after all new slots succeed.
    pub fn rotate_master_key(
        &mut self,
        providers: &[(&dyn KeyProvider, String)],
        new_key_epoch: u64,
        now_ns: u64,
    ) -> FsResult<MasterKey> {
        if providers.is_empty() {
            return Err(FsError::InvalidArgument(
                "rotate_master_key requires at least one key provider".into(),
            ));
        }
        let new_master = MasterKey::random();
        let old_ids: Vec<KeySlotId> = self
            .slots
            .iter()
            .filter(|s| !s.revoked)
            .map(|s| s.slot_id)
            .collect();

        let original_len = self.slots.len();
        let original_next_id = self.next_slot_id;
        for (provider, label) in providers {
            if let Err(err) =
                self.add_slot(*provider, label.clone(), new_key_epoch, &new_master, now_ns)
            {
                self.slots.truncate(original_len);
                self.next_slot_id = original_next_id;
                return Err(err);
            }
        }
        for old_id in old_ids {
            let _ = self.revoke_slot(old_id);
        }
        Ok(new_master)
    }

    /// Attempt to unlock the `MasterKey` using the first compatible, non-revoked slot
    /// and matching `KeyProvider`.
    pub fn unlock_any(
        &self,
        providers: &[Arc<dyn KeyProvider>],
    ) -> FsResult<(KeySlotId, MasterKey)> {
        self.verify_not_empty()?;
        if providers.is_empty() {
            return Err(FsError::KeyLocked(
                "no key providers supplied for unlock".into(),
            ));
        }

        let mut best_error: Option<FsError> = None;
        for slot in self.slots.iter().filter(|s| !s.revoked) {
            for provider in providers {
                if provider.kind() != slot.kind {
                    continue;
                }
                if !provider.is_available() {
                    let err = FsError::CapabilityUnsupported(format!(
                        "key provider '{}' is unavailable in the current environment",
                        provider.provider_name()
                    ));
                    update_unlock_error(&mut best_error, err);
                    continue;
                }
                match provider.unwrap_slot(slot) {
                    Ok(mut raw_key) => {
                        let master = MasterKey::from_bytes(raw_key);
                        raw_key.zeroize();
                        return Ok((slot.slot_id, master));
                    }
                    Err(err) => {
                        update_unlock_error(&mut best_error, err);
                    }
                }
            }
        }

        Err(best_error.unwrap_or_else(|| {
            FsError::KeyLocked("no matching key provider for active key slots".into())
        }))
    }
}

fn error_priority(err: &FsError) -> u8 {
    match err {
        FsError::CorruptionDetected(_) => 6,
        FsError::DecryptionFailed(_) => 5,
        FsError::PermissionDenied(_) => 4,
        FsError::CapabilityUnsupported(_) => 3,
        FsError::KeyLocked(_) => 2,
        _ => 1,
    }
}

fn update_unlock_error(slot: &mut Option<FsError>, candidate: FsError) {
    match slot {
        None => *slot = Some(candidate),
        Some(existing) if error_priority(&candidate) > error_priority(existing) => {
            *slot = Some(candidate);
        }
        _ => {}
    }
}
