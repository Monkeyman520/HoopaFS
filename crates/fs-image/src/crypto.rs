use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, CipherSuite, CompressionPolicy, EncryptionPolicy,
    EncryptionScope, FsError, FsResult, KeySlotId, KeySlotMeta, MAGIC_PFS, MAGIC_PFS_FOOTER,
    SharedAuditSink, SharedKeyProvider, now_unix_ns,
};
use fs_crypto::{
    AAD_PFS_BLOCK, AAD_PFS_MANIFEST, AAD_PFS_METADATA, AeadCipher, EpochNonceAllocator,
    KeySlotTable, MAX_AES_EPOCH, MasterKey, build_aad, derive_epoch_subkey, nonce_len_for,
};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::format::{
    CRYPTO_FLAG_FULL_ENCRYPTION, FEATURE_COMPAT_HARDLINK_XATTR, FEATURE_MERKLE_BLAKE3,
    FEATURE_P1_COMPRESSED, FEATURE_P1_ENCRYPTED, KNOWN_CRYPTO_BOOTSTRAP_FLAGS,
    MAX_CRYPTO_BOOTSTRAP_LEN, PFS_AEAD_TAG_LEN, PFS_BLOCK_SIZE, PFS_CRYPTO_BOOTSTRAP_HEADER_LEN,
    PFS_CRYPTO_BOOTSTRAP_MAGIC, PFS_CRYPTO_BOOTSTRAP_VERSION, PFS_FOOTER_SIZE, PFS_FORMAT_VERSION,
    PFS_HEADER_SIZE, PfsCompressedBlockEntry, PfsFooter, PfsHeader, PfsManifest, PfsMetadata,
    compress_pfs_blocks, expected_encrypted_data_len, write_file_atomic,
};
use crate::merkle::MerkleTree;

/// Serialized cryptographic bootstrap header stored between `PfsHeader` and `Manifest`
/// when `FEATURE_P1_ENCRYPTED` is active (`SEC-012`, `IMG-012`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsCryptoBootstrap {
    pub version: u32,
    pub flags: u32,
    pub cipher: CipherSuite,
    pub key_epoch: u64,
    pub slots: Vec<KeySlotMeta>,
    pub manifest_nonce: Vec<u8>,
    pub metadata_nonce: Vec<u8>,
    pub plaintext_data_len: u64,
}

impl PfsCryptoBootstrap {
    pub fn encode(&self) -> FsResult<Vec<u8>> {
        let json = serde_json::to_vec(self).map_err(|e| FsError::Io(e.to_string()))?;
        if json.len() > MAX_CRYPTO_BOOTSTRAP_LEN {
            return Err(FsError::InvalidArgument(format!(
                "pfs crypto bootstrap length {} exceeds limit {}",
                json.len(),
                MAX_CRYPTO_BOOTSTRAP_LEN
            )));
        }
        let len_u32 = u32::try_from(json.len())
            .map_err(|_| FsError::InvalidArgument("pfs crypto bootstrap overflows u32".into()))?;
        let mut out = Vec::with_capacity(PFS_CRYPTO_BOOTSTRAP_HEADER_LEN + json.len());
        out.extend_from_slice(&PFS_CRYPTO_BOOTSTRAP_MAGIC);
        out.extend_from_slice(&len_u32.to_le_bytes());
        out.extend_from_slice(&json);
        Ok(out)
    }

    pub fn decode(bytes: &[u8], header: &PfsHeader) -> FsResult<Self> {
        if bytes.len() < PFS_CRYPTO_BOOTSTRAP_HEADER_LEN {
            return Err(FsError::CorruptionDetected(
                "pfs crypto bootstrap region truncated".into(),
            ));
        }
        if bytes[..4] != PFS_CRYPTO_BOOTSTRAP_MAGIC {
            return Err(FsError::CorruptionDetected(
                "pfs crypto bootstrap magic mismatch".into(),
            ));
        }
        let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        if len == 0 || len > MAX_CRYPTO_BOOTSTRAP_LEN {
            return Err(FsError::CorruptionDetected(format!(
                "pfs crypto bootstrap length {len} out of bounds"
            )));
        }
        if PFS_CRYPTO_BOOTSTRAP_HEADER_LEN + len != bytes.len() {
            return Err(FsError::CorruptionDetected(format!(
                "pfs crypto bootstrap length mismatch: declared {}, region {}",
                PFS_CRYPTO_BOOTSTRAP_HEADER_LEN + len,
                bytes.len()
            )));
        }
        let parsed: Self = serde_json::from_slice(&bytes[PFS_CRYPTO_BOOTSTRAP_HEADER_LEN..])
            .map_err(|e| {
                FsError::CorruptionDetected(format!("invalid pfs crypto bootstrap JSON: {e}"))
            })?;
        parsed.validate_against_header(header)?;
        Ok(parsed)
    }

    pub fn validate_against_header(&self, header: &PfsHeader) -> FsResult<()> {
        if self.version == 0 || self.version > PFS_CRYPTO_BOOTSTRAP_VERSION {
            return Err(FsError::IncompatibleFormat(format!(
                "unsupported pfs crypto bootstrap version {}",
                self.version
            )));
        }
        let unknown_flags = self.flags & !KNOWN_CRYPTO_BOOTSTRAP_FLAGS;
        if unknown_flags != 0 || (self.flags & CRYPTO_FLAG_FULL_ENCRYPTION) == 0 {
            return Err(FsError::IncompatibleFormat(format!(
                "unsupported pfs crypto bootstrap flags 0x{:08x}",
                self.flags
            )));
        }
        if self.flags != header.crypto_bootstrap_flags {
            return Err(FsError::CorruptionDetected(
                "pfs crypto bootstrap flags mismatch with header".into(),
            ));
        }
        if self.cipher == CipherSuite::Aes256Gcm && self.key_epoch > MAX_AES_EPOCH {
            return Err(FsError::KeyLocked(format!(
                "AES-256-GCM key_epoch {} exceeds 48-bit limit {}",
                self.key_epoch, MAX_AES_EPOCH
            )));
        }
        let expected_nonce_len = nonce_len_for(self.cipher);
        if self.manifest_nonce.len() != expected_nonce_len {
            return Err(FsError::CorruptionDetected(format!(
                "invalid manifest_nonce length {} (expected {expected_nonce_len})",
                self.manifest_nonce.len()
            )));
        }
        if self.metadata_nonce.len() != expected_nonce_len {
            return Err(FsError::CorruptionDetected(format!(
                "invalid metadata_nonce length {} (expected {expected_nonce_len})",
                self.metadata_nonce.len()
            )));
        }
        KeySlotTable::from_slots(self.slots.clone())?;
        if header.is_compressed() {
            if header.data_len < PFS_AEAD_TAG_LEN as u64 {
                return Err(FsError::CorruptionDetected(
                    "compressed+encrypted data_len smaller than AEAD tag".into(),
                ));
            }
        } else {
            let expected_ct_len = expected_encrypted_data_len(self.plaintext_data_len)?;
            if expected_ct_len != header.data_len {
                return Err(FsError::CorruptionDetected(format!(
                    "encrypted data_len mismatch: header={}, expected_from_plaintext={expected_ct_len}",
                    header.data_len
                )));
            }
        }
        Ok(())
    }
}

/// Active block decryption context held by `PortableImageLower` after Master Key unlock.
pub(crate) struct PfsBlockCrypto {
    pub cipher: CipherSuite,
    pub key_epoch: u64,
    pub block_key: MasterKey,
}

impl PfsBlockCrypto {
    pub fn from_master_key(bootstrap: &PfsCryptoBootstrap, master_key: &MasterKey) -> Self {
        Self {
            cipher: bootstrap.cipher,
            key_epoch: bootstrap.key_epoch,
            block_key: derive_epoch_subkey(master_key, AAD_PFS_BLOCK, bootstrap.key_epoch),
        }
    }

    pub fn decrypt_block(
        &self,
        header: &PfsHeader,
        blk_idx: usize,
        ciphertext: &[u8],
    ) -> FsResult<Vec<u8>> {
        let nonce = EpochNonceAllocator::encode_epoch_seq_nonce(
            self.cipher,
            AAD_PFS_BLOCK,
            self.key_epoch,
            blk_idx as u64,
            blk_idx as u64,
        )?;
        let aad = pfs_section_aad(
            header,
            self.cipher,
            self.key_epoch,
            AAD_PFS_BLOCK,
            blk_idx as u64,
        );
        AeadCipher::new(self.cipher).open(&self.block_key, &nonce, &aad, ciphertext)
    }
}

/// Builds domain-separated AAD binding `(MAGIC_PFS, format_version, incompat_features, block_size,
/// crypto_bootstrap_flags, cipher, key_epoch, section_tag, block_index)` without depending on mutable
/// file offsets so `KeySlot` rotation never requires bulk re-encryption.
pub(crate) fn pfs_section_aad(
    header: &PfsHeader,
    cipher: CipherSuite,
    key_epoch: u64,
    section_tag: &[u8],
    block_index: u64,
) -> Vec<u8> {
    let cipher_id = match cipher {
        CipherSuite::XChaCha20Poly1305 => 1u8,
        CipherSuite::Aes256Gcm => 2u8,
    };
    let mut ctx = Vec::with_capacity(8 + 4 + 8 + 4 + 4 + 1 + 8 + 8);
    ctx.extend_from_slice(&header.magic);
    ctx.extend_from_slice(&header.format_version.to_le_bytes());
    ctx.extend_from_slice(&header.incompat_features.to_le_bytes());
    ctx.extend_from_slice(&header.block_size.to_le_bytes());
    ctx.extend_from_slice(&header.crypto_bootstrap_flags.to_le_bytes());
    ctx.push(cipher_id);
    ctx.extend_from_slice(&key_epoch.to_le_bytes());
    ctx.extend_from_slice(&block_index.to_le_bytes());
    build_aad(section_tag, &ctx)
}

pub(crate) fn emit_pfs_audit(
    audit: Option<&SharedAuditSink>,
    action: AuditAction,
    outcome: AuditOutcome,
    actor: &str,
    detail: impl Into<String>,
) {
    if let Some(sink) = audit {
        let _ = sink.record(AuditEvent::new(
            action,
            outcome,
            actor,
            detail,
            now_unix_ns(),
        ));
    }
}

pub(crate) fn unlock_pfs_master_key(
    bootstrap: &PfsCryptoBootstrap,
    key_providers: &[SharedKeyProvider],
    audit: Option<&SharedAuditSink>,
    actor: &str,
) -> FsResult<(KeySlotId, MasterKey)> {
    let table = match KeySlotTable::from_slots(bootstrap.slots.clone()) {
        Ok(t) => t,
        Err(e) => {
            emit_pfs_audit(
                audit,
                AuditAction::KeyUnlock,
                AuditOutcome::Failed,
                actor,
                format!("corrupted key slot table: {e}"),
            );
            return Err(e);
        }
    };
    match table.unlock_any(key_providers) {
        Ok((slot_id, mk)) => {
            emit_pfs_audit(
                audit,
                AuditAction::KeyUnlock,
                AuditOutcome::Success,
                actor,
                format!(
                    "unlocked pfs master key via slot {} (cipher={:?}, epoch={})",
                    slot_id, bootstrap.cipher, bootstrap.key_epoch
                ),
            );
            Ok((slot_id, mk))
        }
        Err(err) => {
            let outcome = match &err {
                FsError::PermissionDenied(_)
                | FsError::KeyLocked(_)
                | FsError::DecryptionFailed(_) => AuditOutcome::Denied,
                _ => AuditOutcome::Failed,
            };
            emit_pfs_audit(
                audit,
                AuditAction::KeyUnlock,
                outcome,
                actor,
                format!("pfs key unlock failed: {err}"),
            );
            Err(err)
        }
    }
}

pub(crate) fn decrypt_pfs_manifest(
    header: &PfsHeader,
    bootstrap: &PfsCryptoBootstrap,
    master_key: &MasterKey,
    ciphertext: &[u8],
    audit: Option<&SharedAuditSink>,
    actor: &str,
) -> FsResult<PfsManifest> {
    let key = derive_epoch_subkey(master_key, AAD_PFS_MANIFEST, bootstrap.key_epoch);
    let aad = pfs_section_aad(
        header,
        bootstrap.cipher,
        bootstrap.key_epoch,
        AAD_PFS_MANIFEST,
        0,
    );
    let plain = match AeadCipher::new(bootstrap.cipher).open(
        &key,
        &bootstrap.manifest_nonce,
        &aad,
        ciphertext,
    ) {
        Ok(pt) => Zeroizing::new(pt),
        Err(e) => {
            emit_pfs_audit(
                audit,
                AuditAction::DecryptionError,
                AuditOutcome::Failed,
                actor,
                format!("manifest AEAD verification failed: {e}"),
            );
            return Err(e);
        }
    };
    serde_json::from_slice(&plain)
        .map_err(|e| FsError::CorruptionDetected(format!("invalid decrypted pfs manifest: {e}")))
}

pub(crate) fn decrypt_pfs_metadata(
    header: &PfsHeader,
    bootstrap: &PfsCryptoBootstrap,
    master_key: &MasterKey,
    ciphertext: &[u8],
    audit: Option<&SharedAuditSink>,
    actor: &str,
) -> FsResult<PfsMetadata> {
    let key = derive_epoch_subkey(master_key, AAD_PFS_METADATA, bootstrap.key_epoch);
    let aad = pfs_section_aad(
        header,
        bootstrap.cipher,
        bootstrap.key_epoch,
        AAD_PFS_METADATA,
        0,
    );
    let plain = match AeadCipher::new(bootstrap.cipher).open(
        &key,
        &bootstrap.metadata_nonce,
        &aad,
        ciphertext,
    ) {
        Ok(pt) => Zeroizing::new(pt),
        Err(e) => {
            emit_pfs_audit(
                audit,
                AuditAction::DecryptionError,
                AuditOutcome::Failed,
                actor,
                format!("metadata AEAD verification failed: {e}"),
            );
            return Err(e);
        }
    };
    serde_json::from_slice(&plain)
        .map_err(|e| FsError::CorruptionDetected(format!("invalid decrypted pfs metadata: {e}")))
}

pub(crate) fn redacted_encrypted_manifest(
    header: &PfsHeader,
    plaintext_data_len: u64,
) -> PfsManifest {
    PfsManifest {
        scope: crate::format::ImageScope::Directory {
            source_label: "[encrypted]".to_string(),
        },
        portability: fs_core::PortabilityProfile::Portable,
        created_ns: 0,
        total_logical_bytes: plaintext_data_len,
        total_unique_data_bytes: header.data_len,
        views: Vec::new(),
        portability_diagnostics: Vec::new(),
        git_report: crate::format::GitWorkspaceReport::default(),
        compressed_blocks: Vec::new(),
    }
}

/// Serializes, AEAD-encrypts (`manifest`, `metadata`, `64 KiB` data blocks), builds a ciphertext
/// BLAKE3 Merkle tree, and atomically writes an encrypted `.pfs` v1 file (`SEC-012`, `IMG-012`).
///
/// Only ciphertext and authenticated public bootstrap headers ever touch disk (including temp staging files).
#[allow(clippy::too_many_arguments)]
pub fn write_pfs_encrypted_atomic(
    out_pfs: &Path,
    manifest: &PfsManifest,
    metadata: &PfsMetadata,
    data_buf: &[u8],
    policy: &EncryptionPolicy,
    providers: &[SharedKeyProvider],
    slot_labels: &[String],
    audit: Option<&SharedAuditSink>,
) -> FsResult<PfsHeader> {
    let (hdr, _) = write_pfs_encrypted_with_compression_atomic(
        out_pfs,
        manifest,
        metadata,
        data_buf,
        policy,
        None,
        providers,
        slot_labels,
        audit,
    )?;
    Ok(hdr)
}

/// Executes `Compress-then-Encrypt` (`LZ4`/`Zstd` per `64 KiB` block -> AEAD -> BLAKE3 Merkle)
/// and atomically writes an encrypted (optionally compressed) `.pfs` v1 file (`IMG-011`, `SEC-012`).
#[allow(clippy::too_many_arguments)]
pub fn write_pfs_encrypted_with_compression_atomic(
    out_pfs: &Path,
    manifest: &PfsManifest,
    metadata: &PfsMetadata,
    data_buf: &[u8],
    policy: &EncryptionPolicy,
    compression: Option<&CompressionPolicy>,
    providers: &[SharedKeyProvider],
    slot_labels: &[String],
    audit: Option<&SharedAuditSink>,
) -> FsResult<(PfsHeader, PfsManifest)> {
    if policy.scope != EncryptionScope::FullEncryption {
        return Err(FsError::CapabilityUnsupported(format!(
            "encrypted .pfs export requires EncryptionScope::FullEncryption, got {:?}",
            policy.scope
        )));
    }
    if policy.block_size != PFS_BLOCK_SIZE {
        return Err(FsError::InvalidArgument(format!(
            "unsupported encrypted .pfs block_size {} (expected {})",
            policy.block_size, PFS_BLOCK_SIZE
        )));
    }
    if providers.is_empty() {
        emit_pfs_audit(
            audit,
            AuditAction::KeyUnlock,
            AuditOutcome::Denied,
            "pfs-export",
            "FullEncryption export rejected: no key providers or passphrase supplied",
        );
        return Err(FsError::KeyLocked(
            "FullEncryption export requires at least one KeyProvider or passphrase".into(),
        ));
    }

    let key_epoch = 1u64;
    let master_key = MasterKey::random();
    let mut slot_table = KeySlotTable::new();
    for (idx, provider) in providers.iter().enumerate() {
        let label = slot_labels
            .get(idx)
            .cloned()
            .unwrap_or_else(|| format!("{}-{}", provider.provider_name(), idx + 1));
        if let Err(e) = slot_table.add_slot(
            provider.as_ref(),
            label,
            key_epoch,
            &master_key,
            manifest.created_ns,
        ) {
            emit_pfs_audit(
                audit,
                AuditAction::KeyUnlock,
                AuditOutcome::Failed,
                "pfs-export",
                format!(
                    "failed to wrap master key with provider '{}': {e}",
                    provider.provider_name()
                ),
            );
            return Err(e);
        }
    }

    let cipher = AeadCipher::new(policy.cipher);
    let mut manifest_alloc = EpochNonceAllocator::new(policy.cipher, key_epoch)?;
    let mut metadata_alloc = EpochNonceAllocator::new(policy.cipher, key_epoch)?;
    let mut block_alloc = EpochNonceAllocator::new(policy.cipher, key_epoch)?;

    let manifest_nonce = manifest_alloc.next_nonce(AAD_PFS_MANIFEST, 0)?;
    let metadata_nonce = metadata_alloc.next_nonce(AAD_PFS_METADATA, 0)?;

    let bootstrap = PfsCryptoBootstrap {
        version: PFS_CRYPTO_BOOTSTRAP_VERSION,
        flags: CRYPTO_FLAG_FULL_ENCRYPTION,
        cipher: policy.cipher,
        key_epoch,
        slots: slot_table.slots().to_vec(),
        manifest_nonce: manifest_nonce.clone(),
        metadata_nonce: metadata_nonce.clone(),
        plaintext_data_len: data_buf.len() as u64,
    };
    let bootstrap_bytes = bootstrap.encode()?;

    let has_hardlink_or_xattr = metadata.trees.iter().any(|t| {
        t.entries
            .iter()
            .any(|e| e.nlink > 1 || e.canonical_inode_id.is_some() || !e.xattrs.is_empty())
    });
    let compat_features = if has_hardlink_or_xattr {
        FEATURE_COMPAT_HARDLINK_XATTR
    } else {
        0
    };

    let comp_enabled = compression.map(|c| c.is_enabled()).unwrap_or(false);
    let incompat_features = if comp_enabled {
        FEATURE_MERKLE_BLAKE3 | FEATURE_P1_ENCRYPTED | FEATURE_P1_COMPRESSED
    } else {
        FEATURE_MERKLE_BLAKE3 | FEATURE_P1_ENCRYPTED
    };

    let (block_payloads, comp_entries): (Vec<Vec<u8>>, Vec<PfsCompressedBlockEntry>) =
        if let Some(comp) = compression.filter(|c| c.is_enabled()) {
            let (comp_blocks, mut entries, _) = compress_pfs_blocks(data_buf, comp)?;
            let mut enc_off = 0u64;
            for entry in &mut entries {
                entry.offset_in_data = enc_off;
                entry.stored_len = entry
                    .stored_len
                    .checked_add(PFS_AEAD_TAG_LEN as u32)
                    .ok_or_else(|| FsError::CorruptionDetected("encrypted stored_len overflow".into()))?;
                enc_off = enc_off
                    .checked_add(entry.stored_len as u64)
                    .ok_or_else(|| FsError::CorruptionDetected("encrypted data_len overflow".into()))?;
            }
            (comp_blocks, entries)
        } else {
            let plain_chunks: Vec<Vec<u8>> = if data_buf.is_empty() {
                vec![Vec::new()]
            } else {
                data_buf.chunks(PFS_BLOCK_SIZE).map(|s| s.to_vec()).collect()
            };
            (plain_chunks, Vec::new())
        };

    let mut final_manifest = manifest.clone();
    final_manifest.compressed_blocks = comp_entries;

    // Build header template (offsets finalized below); AAD does not bind file offsets.
    let mut hdr = PfsHeader {
        magic: MAGIC_PFS,
        format_version: PFS_FORMAT_VERSION,
        compat_features,
        incompat_features,
        ro_compat_features: 0,
        block_size: PFS_BLOCK_SIZE as u32,
        crypto_bootstrap_flags: CRYPTO_FLAG_FULL_ENCRYPTION,
        manifest_offset: 0,
        manifest_len: 0,
        metadata_offset: 0,
        metadata_len: 0,
        data_offset: 0,
        data_len: 0,
        merkle_offset: 0,
        merkle_len: 0,
        root_hash: [0u8; 32],
        metadata_hash: [0u8; 32],
        header_crc32c: 0,
    };

    let manifest_plain = Zeroizing::new(
        serde_json::to_vec(&final_manifest).map_err(|e| FsError::Io(e.to_string()))?,
    );
    let metadata_plain = Zeroizing::new(
        serde_json::to_vec(metadata).map_err(|e| FsError::Io(e.to_string()))?,
    );

    let manifest_key = derive_epoch_subkey(&master_key, AAD_PFS_MANIFEST, key_epoch);
    let metadata_key = derive_epoch_subkey(&master_key, AAD_PFS_METADATA, key_epoch);
    let block_key = derive_epoch_subkey(&master_key, AAD_PFS_BLOCK, key_epoch);

    let manifest_aad = pfs_section_aad(&hdr, policy.cipher, key_epoch, AAD_PFS_MANIFEST, 0);
    let enc_manifest = cipher.seal(&manifest_key, &manifest_nonce, &manifest_aad, &manifest_plain)?;

    let metadata_aad = pfs_section_aad(&hdr, policy.cipher, key_epoch, AAD_PFS_METADATA, 0);
    let enc_metadata = cipher.seal(&metadata_key, &metadata_nonce, &metadata_aad, &metadata_plain)?;
    let metadata_hash = *blake3::hash(&enc_metadata).as_bytes();

    let mut enc_blocks: Vec<Vec<u8>> = Vec::with_capacity(block_payloads.len());
    let mut enc_data_len = 0u64;
    for (blk_idx, chunk) in block_payloads.iter().enumerate() {
        let blk_nonce = block_alloc.next_nonce(AAD_PFS_BLOCK, blk_idx as u64)?;
        let blk_aad = pfs_section_aad(
            &hdr,
            policy.cipher,
            key_epoch,
            AAD_PFS_BLOCK,
            blk_idx as u64,
        );
        let ct = cipher.seal(&block_key, &blk_nonce, &blk_aad, chunk)?;
        enc_data_len = enc_data_len
            .checked_add(ct.len() as u64)
            .ok_or_else(|| FsError::CorruptionDetected("encrypted data_len overflow".into()))?;
        enc_blocks.push(ct);
    }

    let ct_slices: Vec<&[u8]> = enc_blocks.iter().map(Vec::as_slice).collect();
    let tree = MerkleTree::build(&ct_slices);
    let merkle_bytes = serde_json::to_vec(&tree).map_err(|e| FsError::Io(e.to_string()))?;

    let manifest_offset = (PFS_HEADER_SIZE + bootstrap_bytes.len()) as u64;
    let manifest_len = enc_manifest.len() as u64;
    let metadata_offset = manifest_offset + manifest_len;
    let metadata_len = enc_metadata.len() as u64;
    let data_offset = metadata_offset + metadata_len;
    let merkle_offset = data_offset + enc_data_len;
    let merkle_len = merkle_bytes.len() as u64;

    hdr.manifest_offset = manifest_offset;
    hdr.manifest_len = manifest_len;
    hdr.metadata_offset = metadata_offset;
    hdr.metadata_len = metadata_len;
    hdr.data_offset = data_offset;
    hdr.data_len = enc_data_len;
    hdr.merkle_offset = merkle_offset;
    hdr.merkle_len = merkle_len;
    hdr.root_hash = tree.root;
    hdr.metadata_hash = metadata_hash;
    hdr.header_crc32c = hdr.compute_crc();

    let hdr_bytes = hdr.to_bytes();
    let footer = PfsFooter {
        magic: MAGIC_PFS_FOOTER,
        root_hash: tree.root,
        metadata_hash,
    }
    .to_bytes();

    write_file_atomic(out_pfs, |f| {
        f.write_all(&hdr_bytes).map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&bootstrap_bytes)
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&enc_manifest)
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&enc_metadata)
            .map_err(|e| FsError::Io(e.to_string()))?;
        for blk in &enc_blocks {
            f.write_all(blk).map_err(|e| FsError::Io(e.to_string()))?;
        }
        f.write_all(&merkle_bytes)
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&footer).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    })?;

    emit_pfs_audit(
        audit,
        AuditAction::KeyUnlock,
        AuditOutcome::Success,
        "pfs-export",
        format!(
            "exported encrypted .pfs (cipher={:?}, slots={}, blocks={}, epoch={})",
            policy.cipher,
            bootstrap.slots.len(),
            enc_blocks.len(),
            key_epoch
        ),
    );

    Ok((hdr, final_manifest))
}

/// Reads and validates an encrypted `.pfs` header + `PfsCryptoBootstrap` without unlocking keys.
pub(crate) fn read_pfs_header_and_bootstrap(
    pfs_path: &Path,
) -> FsResult<(File, u64, PfsHeader, PfsCryptoBootstrap)> {
    let mut f = File::open(pfs_path).map_err(|e| FsError::Io(e.to_string()))?;
    let file_len = f
        .metadata()
        .map_err(|e| FsError::Io(e.to_string()))?
        .len();
    if file_len < (PFS_HEADER_SIZE + PFS_FOOTER_SIZE) as u64 {
        return Err(FsError::CorruptionDetected(
            "pfs file smaller than minimum header + footer size".into(),
        ));
    }
    let mut hdr_buf = [0u8; PFS_HEADER_SIZE];
    f.read_exact(&mut hdr_buf)
        .map_err(|e| FsError::Io(e.to_string()))?;
    let header = PfsHeader::from_bytes(&hdr_buf)?;
    header.validate(file_len)?;
    if !header.is_encrypted() {
        return Err(FsError::InvalidArgument(
            "pfs image is not encrypted (FEATURE_P1_ENCRYPTED unset)".into(),
        ));
    }

    let bootstrap_len = usize::try_from(header.manifest_offset - PFS_HEADER_SIZE as u64)
        .map_err(|_| FsError::CorruptionDetected("bootstrap_len overflow".into()))?;
    let mut boot_buf = vec![0u8; bootstrap_len];
    f.seek(SeekFrom::Start(PFS_HEADER_SIZE as u64))
        .map_err(|e| FsError::Io(e.to_string()))?;
    f.read_exact(&mut boot_buf)
        .map_err(|e| FsError::Io(e.to_string()))?;
    let bootstrap = PfsCryptoBootstrap::decode(&boot_buf, &header)?;

    let footer_offset = header.footer_offset()?;
    let mut footer_buf = [0u8; PFS_FOOTER_SIZE];
    f.seek(SeekFrom::Start(footer_offset))
        .map_err(|e| FsError::Io(e.to_string()))?;
    f.read_exact(&mut footer_buf)
        .map_err(|e| FsError::Io(e.to_string()))?;
    let footer = PfsFooter::from_bytes(&footer_buf)?;
    if footer.root_hash != header.root_hash || footer.metadata_hash != header.metadata_hash {
        return Err(FsError::CorruptionDetected(
            "pfs footer hash mismatch with header".into(),
        ));
    }

    let meta_len = usize::try_from(header.metadata_len)
        .map_err(|_| FsError::CorruptionDetected("metadata_len overflow".into()))?;
    let mut meta_buf = vec![0u8; meta_len];
    f.seek(SeekFrom::Start(header.metadata_offset))
        .map_err(|e| FsError::Io(e.to_string()))?;
    f.read_exact(&mut meta_buf)
        .map_err(|e| FsError::Io(e.to_string()))?;
    if *blake3::hash(&meta_buf).as_bytes() != header.metadata_hash {
        return Err(FsError::CorruptionDetected(
            "pfs encrypted metadata hash mismatch".into(),
        ));
    }

    Ok((f, file_len, header, bootstrap))
}

/// Atomically rewrites `PfsHeader` + `PfsCryptoBootstrap` while streaming all existing
/// ciphertext sections (`manifest`, `metadata`, `data`, `merkle`, `footer`) verbatim
/// without bulk decryption or re-encryption.
pub(crate) fn rewrite_pfs_bootstrap_atomic(
    pfs_path: &Path,
    old_header: &PfsHeader,
    new_bootstrap: &PfsCryptoBootstrap,
) -> FsResult<PfsHeader> {
    new_bootstrap.validate_against_header(old_header)?;
    let new_bootstrap_bytes = new_bootstrap.encode()?;
    let old_bootstrap_len = old_header.manifest_offset - PFS_HEADER_SIZE as u64;
    let new_bootstrap_len = new_bootstrap_bytes.len() as u64;
    let delta: i128 = new_bootstrap_len as i128 - old_bootstrap_len as i128;

    let shift_off = |off: u64| -> FsResult<u64> {
        let shifted = (off as i128) + delta;
        u64::try_from(shifted)
            .map_err(|_| FsError::CorruptionDetected("pfs shifted section offset overflow".into()))
    };

    let mut new_hdr = *old_header;
    new_hdr.manifest_offset = shift_off(old_header.manifest_offset)?;
    new_hdr.metadata_offset = shift_off(old_header.metadata_offset)?;
    new_hdr.data_offset = shift_off(old_header.data_offset)?;
    new_hdr.merkle_offset = shift_off(old_header.merkle_offset)?;
    new_hdr.header_crc32c = new_hdr.compute_crc();
    let new_hdr_bytes = new_hdr.to_bytes();

    let tail_start = old_header.manifest_offset;
    let tail_end = old_header
        .footer_offset()?
        .checked_add(PFS_FOOTER_SIZE as u64)
        .ok_or_else(|| FsError::CorruptionDetected("pfs footer end overflow".into()))?;
    let mut remaining = tail_end
        .checked_sub(tail_start)
        .ok_or_else(|| FsError::CorruptionDetected("pfs tail range underflow".into()))?;

    let mut src = File::open(pfs_path).map_err(|e| FsError::Io(e.to_string()))?;
    src.seek(SeekFrom::Start(tail_start))
        .map_err(|e| FsError::Io(e.to_string()))?;

    write_file_atomic(pfs_path, |dst| {
        dst.write_all(&new_hdr_bytes)
            .map_err(|e| FsError::Io(e.to_string()))?;
        dst.write_all(&new_bootstrap_bytes)
            .map_err(|e| FsError::Io(e.to_string()))?;

        let mut copy_buf = vec![0u8; 64 * 1024];
        while remaining > 0 {
            let chunk = remaining.min(copy_buf.len() as u64) as usize;
            src.read_exact(&mut copy_buf[..chunk])
                .map_err(|e| FsError::Io(e.to_string()))?;
            dst.write_all(&copy_buf[..chunk])
                .map_err(|e| FsError::Io(e.to_string()))?;
            remaining -= chunk as u64;
        }
        Ok(())
    })?;

    Ok(new_hdr)
}
