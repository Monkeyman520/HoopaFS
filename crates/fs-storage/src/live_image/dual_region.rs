use bytes::Bytes;
use fs_core::{
    AuditAction, AuditOutcome, BackendCapabilities, BlobId, BlobState, BlobStore, BranchEpoch,
    BranchId, BranchMeta, ChangeFeedEntry, ChangeSummary, CipherSuite, CommitId, CommitNode,
    CommitOutcome, CommitTreeExport, CURRENT_FORMAT_VERSION, DurabilityDevice, DurabilityMode,
    EncryptionScope, FormatHeader, FsError, FsResult, InodeId, InodeMeta, KeyProvider, KeySlotId,
    KeySlotKind, KeySlotMeta, LocationGeneration, LogicalLineageId, MAGIC_DUAL, MergeSessionId,
    MetadataMemoryStats, MetadataStore, MutationPlan, ObjectRecord, OperationId, PhysicalLocation,
    PoolCapacityStats, PoolId, PoolReservesConfig, ReaddirCookie, ReaddirPage, ReserveClass,
    RetentionRoots, SharedAuditSink, SnapshotId, SnapshotMeta, StagedMergeSession, SyncAnchor,
    VolumeId,
};
use fs_crypto::{
    AeadCipher, EpochNonceAllocator, KeySlotTable, MasterKey, AAD_LIVE_RECORD,
    AAD_LIVE_SUPERBLOCK, AEAD_TAG_LEN, build_aad, derive_epoch_subkey, nonce_len_for,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use zeroize::Zeroizing;

use crate::live_image::{
    FEATURE_LIVE_FULL_ENCRYPTION, LiveImageCryptoConfig, create_initial_key_material, emit_audit,
    now_unix_ns, unlock_key_material, validate_live_crypto_policy,
};
use crate::lock::PoolLock;
use crate::metadata::common::{
    BranchFeedState, BranchTreeState, CommitTreeSnapshot, EphemeralView, MetadataCoreState,
    PersistentBTree,
};

const SB_SLOT_0_OFF: u64 = 0;
const SB_SLOT_1_OFF: u64 = 4096;
const META_SLOT_0_OFF: u64 = 8192;
const META_SLOT_1_OFF: u64 = 2 * 1024 * 1024;
const META_SLOT_MAX_LEN: u64 = META_SLOT_1_OFF - META_SLOT_0_OFF;
const CRYPTO_SLOT_0_OFF: u64 = 8192;
const CRYPTO_SLOT_1_OFF: u64 = 8192 + 65536;
const CRYPTO_SLOT_MAX_LEN: u64 = 65536;
const ENC_META_SLOT_0_OFF: u64 = 8192 + 2 * 65536;
const ENC_META_SLOT_1_OFF: u64 = 2 * 1024 * 1024;
const ENC_META_SLOT_MAX_LEN: u64 = ENC_META_SLOT_1_OFF - ENC_META_SLOT_0_OFF;
const DATA_REGION_OFFSET: u64 = 4 * 1024 * 1024;
const FILE_IMAGE: u64 = 1;
const ENC_SB_LEN: usize = 136;
const BLOB_REC_MAGIC: u32 = 0x4842_4C42; // "HBLB"
const BLOB_REC_HDR_LEN: usize = 36;

/// Single-file host DurabilityDevice wrapping one `work.img` file.
pub(crate) struct SingleFileDevice {
    file: Mutex<File>,
}

impl SingleFileDevice {
    pub(crate) fn open(path: &Path) -> FsResult<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self {
            file: Mutex::new(file),
        })
    }
}

impl DurabilityDevice for SingleFileDevice {
    fn write_at(
        &self,
        _file_id: u64,
        offset: u64,
        data: &[u8],
        _reserve: ReserveClass,
    ) -> FsResult<()> {
        let mut f = self.file.lock();
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))
    }

    fn append(&self, _file_id: u64, data: &[u8], _reserve: ReserveClass) -> FsResult<u64> {
        let mut f = self.file.lock();
        let off = f
            .seek(SeekFrom::End(0))
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(off)
    }

    fn read_at(&self, _file_id: u64, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let mut f = self.file.lock();
        let total = f.metadata().map_err(|e| FsError::Io(e.to_string()))?.len();
        if offset >= total {
            return Ok(Vec::new());
        }
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let avail = (total - offset).min(len as u64) as usize;
        let mut buf = vec![0u8; avail];
        f.read_exact(&mut buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(buf)
    }

    fn sync_data(&self, _file_id: u64) -> FsResult<()> {
        self.file
            .lock()
            .sync_data()
            .map_err(|e| FsError::Io(e.to_string()))
    }

    fn sync_all(&self) -> FsResult<()> {
        self.file
            .lock()
            .sync_data()
            .map_err(|e| FsError::Io(e.to_string()))
    }

    fn file_len(&self, _file_id: u64) -> FsResult<u64> {
        Ok(self
            .file
            .lock()
            .metadata()
            .map_err(|e| FsError::Io(e.to_string()))?
            .len())
    }

    fn remove_file(&self, _file_id: u64) -> FsResult<()> {
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct DualSuperblock {
    slot_gen: u64,
    meta_offset: u64,
    meta_len: u64,
    meta_crc32c: u32,
    blob_tail: u64,
}

fn encode_sb(sb: &DualSuperblock) -> [u8; 80] {
    let hdr = FormatHeader::new(MAGIC_DUAL, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
    let mut buf = [0u8; 80];
    buf[0..40].copy_from_slice(&hdr);
    buf[40..48].copy_from_slice(&sb.slot_gen.to_le_bytes());
    buf[48..56].copy_from_slice(&sb.meta_offset.to_le_bytes());
    buf[56..64].copy_from_slice(&sb.meta_len.to_le_bytes());
    buf[64..68].copy_from_slice(&sb.meta_crc32c.to_le_bytes());
    buf[68..76].copy_from_slice(&sb.blob_tail.to_le_bytes());
    let crc = crc32fast::hash(&buf[40..76]);
    buf[76..80].copy_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_sb(bytes: &[u8]) -> FsResult<DualSuperblock> {
    if bytes.len() < 80 {
        return Err(FsError::CorruptionDetected("superblock short".into()));
    }
    let hdr = FormatHeader::decode(&bytes[0..40])?;
    hdr.validate(MAGIC_DUAL, CURRENT_FORMAT_VERSION, 0)?;
    let stored_crc = u32::from_le_bytes(bytes[76..80].try_into().unwrap());
    if crc32fast::hash(&bytes[40..76]) != stored_crc {
        return Err(FsError::CorruptionDetected("superblock crc mismatch".into()));
    }
    Ok(DualSuperblock {
        slot_gen: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
        meta_offset: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
        meta_len: u64::from_le_bytes(bytes[56..64].try_into().unwrap()),
        meta_crc32c: u32::from_le_bytes(bytes[64..68].try_into().unwrap()),
        blob_tail: u64::from_le_bytes(bytes[68..76].try_into().unwrap()),
    })
}

fn cipher_to_id(cipher: CipherSuite) -> u8 {
    match cipher {
        CipherSuite::XChaCha20Poly1305 => 1,
        CipherSuite::Aes256Gcm => 2,
    }
}

fn id_to_cipher(id: u8) -> FsResult<CipherSuite> {
    match id {
        1 => Ok(CipherSuite::XChaCha20Poly1305),
        2 => Ok(CipherSuite::Aes256Gcm),
        _ => Err(FsError::IncompatibleFormat(format!(
            "unknown DualRegionContainer cipher id {id}"
        ))),
    }
}

#[derive(Debug, Clone)]
struct DualEncryptedSuperblock {
    slot_gen: u64,
    meta_slot_gen: u64,
    cipher: CipherSuite,
    key_epoch: u64,
    next_nonce_seq: u64,
    meta_offset: u64,
    meta_len: u64,
    meta_crc32c: u32,
    blob_tail: u64,
    key_slots_offset: u64,
    key_slots_len: u64,
    key_slots_crc32c: u32,
}

fn encode_enc_sb(sb: &DualEncryptedSuperblock) -> [u8; ENC_SB_LEN] {
    let hdr = FormatHeader::new(
        MAGIC_DUAL,
        CURRENT_FORMAT_VERSION,
        0,
        FEATURE_LIVE_FULL_ENCRYPTION,
        0,
    )
    .encode();
    let mut buf = [0u8; ENC_SB_LEN];
    buf[0..40].copy_from_slice(&hdr);
    buf[40..48].copy_from_slice(&sb.slot_gen.to_le_bytes());
    buf[48..56].copy_from_slice(&sb.meta_slot_gen.to_le_bytes());
    buf[56] = cipher_to_id(sb.cipher);
    buf[64..72].copy_from_slice(&sb.key_epoch.to_le_bytes());
    buf[72..80].copy_from_slice(&sb.next_nonce_seq.to_le_bytes());
    buf[80..88].copy_from_slice(&sb.meta_offset.to_le_bytes());
    buf[88..96].copy_from_slice(&sb.meta_len.to_le_bytes());
    buf[96..100].copy_from_slice(&sb.meta_crc32c.to_le_bytes());
    buf[104..112].copy_from_slice(&sb.blob_tail.to_le_bytes());
    buf[112..120].copy_from_slice(&sb.key_slots_offset.to_le_bytes());
    buf[120..128].copy_from_slice(&sb.key_slots_len.to_le_bytes());
    buf[128..132].copy_from_slice(&sb.key_slots_crc32c.to_le_bytes());
    let crc = crc32fast::hash(&buf[40..132]);
    buf[132..136].copy_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_enc_sb(bytes: &[u8]) -> FsResult<DualEncryptedSuperblock> {
    if bytes.len() < ENC_SB_LEN {
        return Err(FsError::CorruptionDetected("encrypted superblock short".into()));
    }
    let hdr = FormatHeader::decode(&bytes[0..40])?;
    hdr.validate(MAGIC_DUAL, CURRENT_FORMAT_VERSION, FEATURE_LIVE_FULL_ENCRYPTION)?;
    if (hdr.incompat_features & FEATURE_LIVE_FULL_ENCRYPTION) == 0 {
        return Err(FsError::IncompatibleFormat(
            "existing DualRegionContainer is unencrypted; cannot open with FullEncryption".into(),
        ));
    }
    let stored_crc = u32::from_le_bytes(bytes[132..136].try_into().unwrap());
    if crc32fast::hash(&bytes[40..132]) != stored_crc {
        return Err(FsError::CorruptionDetected("encrypted superblock crc mismatch".into()));
    }
    let cipher = id_to_cipher(bytes[56])?;
    Ok(DualEncryptedSuperblock {
        slot_gen: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
        meta_slot_gen: u64::from_le_bytes(bytes[48..56].try_into().unwrap()),
        cipher,
        key_epoch: u64::from_le_bytes(bytes[64..72].try_into().unwrap()),
        next_nonce_seq: u64::from_le_bytes(bytes[72..80].try_into().unwrap()),
        meta_offset: u64::from_le_bytes(bytes[80..88].try_into().unwrap()),
        meta_len: u64::from_le_bytes(bytes[88..96].try_into().unwrap()),
        meta_crc32c: u32::from_le_bytes(bytes[96..100].try_into().unwrap()),
        blob_tail: u64::from_le_bytes(bytes[104..112].try_into().unwrap()),
        key_slots_offset: u64::from_le_bytes(bytes[112..120].try_into().unwrap()),
        key_slots_len: u64::from_le_bytes(bytes[120..128].try_into().unwrap()),
        key_slots_crc32c: u32::from_le_bytes(bytes[128..132].try_into().unwrap()),
    })
}

fn meta_aad(slot_gen: u64, key_epoch: u64, nonce_seq: u64) -> Vec<u8> {
    let mut ctx = Vec::with_capacity(32);
    ctx.extend_from_slice(&MAGIC_DUAL);
    ctx.extend_from_slice(&slot_gen.to_le_bytes());
    ctx.extend_from_slice(&key_epoch.to_le_bytes());
    ctx.extend_from_slice(&nonce_seq.to_le_bytes());
    build_aad(AAD_LIVE_SUPERBLOCK, &ctx)
}

fn blob_aad(blob_id: u64, key_epoch: u64, nonce_seq: u64, plaintext_len: u64) -> Vec<u8> {
    let mut ctx = Vec::with_capacity(40);
    ctx.extend_from_slice(&MAGIC_DUAL);
    ctx.extend_from_slice(&blob_id.to_le_bytes());
    ctx.extend_from_slice(&key_epoch.to_le_bytes());
    ctx.extend_from_slice(&nonce_seq.to_le_bytes());
    ctx.extend_from_slice(&plaintext_len.to_le_bytes());
    build_aad(AAD_LIVE_RECORD, &ctx)
}

struct DualCryptoState {
    cipher: CipherSuite,
    master_key: MasterKey,
    key_slots: KeySlotTable,
    nonce_alloc: EpochNonceAllocator,
    audit: Option<SharedAuditSink>,
    active_crypto_off: u64,
    key_slots_len: u64,
    key_slots_crc32c: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DualMetaBranchSer {
    meta: BranchMeta,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}


#[derive(Debug, Clone, Serialize, Deserialize)]
struct DualMetaCommitSer {
    node: CommitNode,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}


#[derive(Debug, Clone, Serialize, Deserialize)]
struct DualMetaSnapshotPayload {
    pool_id: PoolId,
    next_id: u64,
    durable_rev: u64,
    feed_seq: u64,
    next_blob_id: u64,
    used_blob_bytes: u64,
    volumes: Vec<(VolumeId, CommitId)>,
    branches: Vec<DualMetaBranchSer>,
    commits: Vec<DualMetaCommitSer>,
    snapshots: Vec<SnapshotMeta>,
    sync_anchors: Vec<SyncAnchor>,
    objects: Vec<ObjectRecord>,
    feeds: Vec<(BranchId, BranchFeedState)>,
    op_cache: Vec<(OperationId, ([u8; 32], CommitOutcome))>,
    #[serde(default)]
    merge_sessions: Vec<StagedMergeSession>,
}

struct DualInner {
    state: MetadataCoreState,
    slot_gen: u64,
    meta_slot_gen: u64,
    active_sb_off: u64,
    active_meta_off: u64,
    blob_tail: u64,
    used_blob_bytes: u64,
    crypto: Option<DualCryptoState>,
}

/// Primary `LiveImage` (`work.img`, ADR-0009, ADR-0012):
/// Double-buffered Region A ping-pong superblocks/metadata + Region B sequential append-only blob log.
pub struct DualRegionContainer {
    inner: Mutex<DualInner>,
    device: Arc<dyn DurabilityDevice>,
    durability: DurabilityMode,
    reserves: PoolReservesConfig,
    next_blob_id: AtomicU64,
    encrypted: bool,
    supports_keychain: bool,
    _lock: Option<PoolLock>,
}

impl DualRegionContainer {
    pub fn open_file(
        path: &Path,
        pool_id: PoolId,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
    ) -> FsResult<Self> {
        let lock_path = path.with_extension("img.lock");
        let lock = PoolLock::acquire(&lock_path)?;
        let dev = Arc::new(SingleFileDevice::open(path)?);
        Self::open_internal(pool_id, dev, durability, reserves, Some(lock), None)
    }

    pub fn open_with_device(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
    ) -> FsResult<Self> {
        Self::open_internal(pool_id, device, durability, reserves, None, None)
    }

    pub fn open_file_encrypted(
        path: &Path,
        pool_id: PoolId,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        crypto: LiveImageCryptoConfig,
    ) -> FsResult<Self> {
        validate_live_crypto_policy(&crypto)?;
        let lock_path = path.with_extension("img.lock");
        let lock = PoolLock::acquire(&lock_path)?;
        let dev = Arc::new(SingleFileDevice::open(path)?);
        if crypto.policy.scope == EncryptionScope::None {
            return Self::open_internal(pool_id, dev, durability, reserves, Some(lock), None);
        }
        Self::open_internal(pool_id, dev, durability, reserves, Some(lock), Some(crypto))
    }

    pub fn open_with_device_encrypted(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        crypto: LiveImageCryptoConfig,
    ) -> FsResult<Self> {
        validate_live_crypto_policy(&crypto)?;
        if crypto.policy.scope == EncryptionScope::None {
            return Self::open_internal(pool_id, device, durability, reserves, None, None);
        }
        Self::open_internal(pool_id, device, durability, reserves, None, Some(crypto))
    }

    pub fn is_encrypted(&self) -> bool {
        self.encrypted
    }

    pub fn key_epoch(&self) -> Option<u64> {
        self.inner
            .lock()
            .crypto
            .as_ref()
            .map(|c| c.nonce_alloc.key_epoch())
    }

    pub fn add_key_slot(
        &self,
        provider: &dyn KeyProvider,
        label: impl Into<String>,
    ) -> FsResult<KeySlotMeta> {
        let mut g = self.inner.lock();
        let meta = {
            let crypto = g.crypto.as_mut().ok_or_else(|| {
                FsError::CapabilityUnsupported("DualRegionContainer is not encrypted".into())
            })?;
            let epoch = crypto.nonce_alloc.key_epoch();
            let mk = crypto.master_key.clone();
            crypto
                .key_slots
                .add_slot(provider, label, epoch, &mk, now_unix_ns())?
        };
        self.persist_key_slots_locked(&mut g)?;
        if let Some(ref crypto) = g.crypto {
            emit_audit(
                crypto.audit.as_ref(),
                AuditAction::KeyRotate,
                AuditOutcome::Success,
                Some(g.state.pool_id),
                format!("added key slot {}", meta.slot_id),
            );
        }
        Ok(meta)
    }

    pub fn revoke_key_slot(&self, slot_id: KeySlotId) -> FsResult<()> {
        let mut g = self.inner.lock();
        {
            let crypto = g.crypto.as_mut().ok_or_else(|| {
                FsError::CapabilityUnsupported("DualRegionContainer is not encrypted".into())
            })?;
            if crypto.key_slots.active_slots().len() <= 1
                && crypto.key_slots.get(slot_id).is_some_and(|s| !s.revoked)
            {
                return Err(FsError::InvalidArgument(
                    "cannot revoke the last active key slot".into(),
                ));
            }
            crypto.key_slots.revoke_slot(slot_id)?;
        }
        self.persist_key_slots_locked(&mut g)?;
        if let Some(ref crypto) = g.crypto {
            emit_audit(
                crypto.audit.as_ref(),
                AuditAction::KeyRevoke,
                AuditOutcome::Success,
                Some(g.state.pool_id),
                format!("revoked key slot {slot_id}"),
            );
        }
        Ok(())
    }

    pub fn rotate_key_slot(
        &self,
        old_slot_id: KeySlotId,
        new_provider: &dyn KeyProvider,
        new_label: impl Into<String>,
    ) -> FsResult<KeySlotMeta> {
        let mut g = self.inner.lock();
        let meta = {
            let crypto = g.crypto.as_mut().ok_or_else(|| {
                FsError::CapabilityUnsupported("DualRegionContainer is not encrypted".into())
            })?;
            let epoch = crypto.nonce_alloc.key_epoch();
            let mk = crypto.master_key.clone();
            crypto.key_slots.rotate_slot(
                old_slot_id,
                new_provider,
                new_label,
                epoch,
                &mk,
                now_unix_ns(),
            )?
        };
        self.persist_key_slots_locked(&mut g)?;
        if let Some(ref crypto) = g.crypto {
            emit_audit(
                crypto.audit.as_ref(),
                AuditAction::KeyRotate,
                AuditOutcome::Success,
                Some(g.state.pool_id),
                format!("rotated key slot {old_slot_id} -> {}", meta.slot_id),
            );
        }
        Ok(meta)
    }

    fn persist_key_slots_locked(&self, inner: &mut DualInner) -> FsResult<()> {
        let next_crypto_off = if inner.crypto.as_ref().map(|c| c.active_crypto_off) == Some(CRYPTO_SLOT_0_OFF) {
            CRYPTO_SLOT_1_OFF
        } else {
            CRYPTO_SLOT_0_OFF
        };
        let next_sb_off = if inner.active_sb_off == SB_SLOT_0_OFF {
            SB_SLOT_1_OFF
        } else {
            SB_SLOT_0_OFF
        };
        let next_gen = inner.slot_gen + 1;
        let (slot_bytes, slot_crc) = {
            let crypto = inner.crypto.as_mut().ok_or_else(|| {
                FsError::CapabilityUnsupported("DualRegionContainer is not encrypted".into())
            })?;
            let bytes = serde_json::to_vec(&crypto.key_slots)
                .map_err(|e| FsError::Io(e.to_string()))?;
            if bytes.len() as u64 > CRYPTO_SLOT_MAX_LEN {
                return Err(FsError::NoSpace);
            }
            let crc = crc32fast::hash(&bytes);
            crypto.active_crypto_off = next_crypto_off;
            crypto.key_slots_len = bytes.len() as u64;
            crypto.key_slots_crc32c = crc;
            (bytes, crc)
        };
        self.device.write_at(
            FILE_IMAGE,
            next_crypto_off,
            &slot_bytes,
            ReserveClass::MetadataReserve,
        )?;
        self.device.sync_data(FILE_IMAGE)?;

        // Re-read current active meta len/crc from latest superblock or re-persist metadata cleanly
        // Re-persisting metadata into alternate meta slot updates both superblock and metadata atomically.
        let _ = (next_sb_off, next_gen, slot_crc);
        let old_crypto_off = inner.crypto.as_ref().map(|c| c.active_crypto_off);
        Self::persist_meta_locked(
            inner,
            self.device.as_ref(),
            DurabilityMode::Durable,
            self.reserves,
            self.next_blob_id.load(Ordering::Relaxed),
        )?;
        // Scrub prior crypto slot so revoked slots cannot linger on disk
        if let Some(old_off) = old_crypto_off {
            if old_off != next_crypto_off {
                let zeros = vec![0u8; 4096];
                let _ = self.device.write_at(
                    FILE_IMAGE,
                    old_off,
                    &zeros,
                    ReserveClass::MetadataReserve,
                );
                let _ = self.device.sync_data(FILE_IMAGE);
            }
        }
        Ok(())
    }

    fn open_internal(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        lock: Option<PoolLock>,
        crypto: Option<LiveImageCryptoConfig>,
    ) -> FsResult<Self> {
        let len = device.file_len(FILE_IMAGE).unwrap_or(0);
        if len == 0 {
            let state = MetadataCoreState::new(pool_id);
            let (crypto_state, supports_keychain) = if let Some(ref cfg) = crypto {
                let (master_key, key_slots) = create_initial_key_material(cfg, pool_id, 1)?;
                let mut nonce_alloc = EpochNonceAllocator::new(cfg.policy.cipher, 1)?;
                if let Some(ref rec) = cfg.nonce_recorder {
                    nonce_alloc = nonce_alloc.with_recorder(rec.clone());
                }
                let key_slots_bytes = serde_json::to_vec(&key_slots)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                if key_slots_bytes.len() as u64 > CRYPTO_SLOT_MAX_LEN {
                    return Err(FsError::NoSpace);
                }
                let key_slots_crc32c = crc32fast::hash(&key_slots_bytes);
                device.write_at(
                    FILE_IMAGE,
                    CRYPTO_SLOT_0_OFF,
                    &key_slots_bytes,
                    ReserveClass::MetadataReserve,
                )?;
                device.sync_data(FILE_IMAGE)?;
                let has_keychain = cfg
                    .key_providers
                    .iter()
                    .any(|p| p.kind() == KeySlotKind::OsKeychain && p.is_available());
                emit_audit(
                    cfg.audit.as_ref(),
                    AuditAction::KeyUnlock,
                    AuditOutcome::Success,
                    Some(pool_id),
                    "initialized encrypted DualRegionContainer",
                );
                (
                    Some(DualCryptoState {
                        cipher: cfg.policy.cipher,
                        master_key,
                        key_slots,
                        nonce_alloc,
                        audit: cfg.audit.clone(),
                        active_crypto_off: CRYPTO_SLOT_0_OFF,
                        key_slots_len: key_slots_bytes.len() as u64,
                        key_slots_crc32c,
                    }),
                    has_keychain,
                )
            } else {
                (None, false)
            };

            let encrypted = crypto_state.is_some();
            let mut inner = DualInner {
                state,
                slot_gen: 0,
                meta_slot_gen: 0,
                active_sb_off: SB_SLOT_1_OFF,
                active_meta_off: if encrypted {
                    ENC_META_SLOT_1_OFF
                } else {
                    META_SLOT_1_OFF
                },
                blob_tail: DATA_REGION_OFFSET,
                used_blob_bytes: 0,
                crypto: crypto_state,
            };
            let next_blob_id = AtomicU64::new(1);
            Self::persist_meta_locked(
                &mut inner,
                device.as_ref(),
                if encrypted {
                    DurabilityMode::Durable
                } else {
                    durability
                },
                reserves,
                next_blob_id.load(Ordering::Relaxed),
            )?;
            return Ok(Self {
                inner: Mutex::new(inner),
                device,
                durability,
                reserves,
                next_blob_id,
                encrypted,
                supports_keychain,
                _lock: lock,
            });
        }

        if let Some(cfg) = crypto {
            return Self::open_existing_encrypted(device, durability, reserves, lock, cfg);
        }

        // Probe both ping-pong superblock slots (unencrypted path)
        let mut candidates: Vec<(u64, DualSuperblock, DualMetaSnapshotPayload)> = Vec::new();
        for sb_off in [SB_SLOT_0_OFF, SB_SLOT_1_OFF] {
            let raw = match device.read_at(FILE_IMAGE, sb_off, 80) {
                Ok(b) if b.len() == 80 => b,
                _ => continue,
            };
            let sb = match decode_sb(&raw) {
                Ok(s) => s,
                Err(e @ FsError::IncompatibleFormat(_)) => return Err(e),
                Err(_) => continue,
            };
            let mbytes = match device.read_at(FILE_IMAGE, sb.meta_offset, sb.meta_len as usize) {
                Ok(b) if b.len() == sb.meta_len as usize => b,
                _ => continue,
            };
            if crc32fast::hash(&mbytes) != sb.meta_crc32c {
                continue;
            }
            if let Ok(payload) = serde_json::from_slice::<DualMetaSnapshotPayload>(&mbytes) {
                candidates.push((sb_off, sb, payload));
            }
        }

        let (sb_off, sb, payload) = candidates
            .into_iter()
            .max_by_key(|(_, sb, _)| sb.slot_gen)
            .ok_or_else(|| {
                FsError::CorruptionDetected("no valid superblock in DualRegionContainer".into())
            })?;

        let next_blob = AtomicU64::new(payload.next_blob_id.max(1));
        let used_blob_bytes = payload.used_blob_bytes;
        let meta_off = sb.meta_offset;
        let state = Self::hydrate_payload(payload);

        Ok(Self {
            inner: Mutex::new(DualInner {
                state,
                slot_gen: sb.slot_gen,
                meta_slot_gen: sb.slot_gen,
                active_sb_off: sb_off,
                active_meta_off: meta_off,
                blob_tail: sb.blob_tail,
                used_blob_bytes,
                crypto: None,
            }),
            device,
            durability,
            reserves,
            next_blob_id: next_blob,
            encrypted: false,
            supports_keychain: false,
            _lock: lock,
        })
    }

    fn open_existing_encrypted(
        device: Arc<dyn DurabilityDevice>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        lock: Option<PoolLock>,
        cfg: LiveImageCryptoConfig,
    ) -> FsResult<Self> {
        let mut sb_candidates: Vec<(u64, DualEncryptedSuperblock)> = Vec::new();
        let mut last_err: Option<FsError> = None;

        for sb_off in [SB_SLOT_0_OFF, SB_SLOT_1_OFF] {
            let raw = match device.read_at(FILE_IMAGE, sb_off, ENC_SB_LEN) {
                Ok(b) if b.len() >= 80 => b,
                _ => continue,
            };
            match decode_enc_sb(&raw) {
                Ok(sb) => sb_candidates.push((sb_off, sb)),
                Err(e @ FsError::IncompatibleFormat(_)) => {
                    // Reject unencrypted DualRegionContainer opened as encrypted
                    if decode_sb(&raw).is_ok() {
                        return Err(e);
                    }
                    last_err = Some(e);
                }
                Err(e) => last_err = Some(e),
            }
        }

        sb_candidates.sort_by(|a, b| b.1.slot_gen.cmp(&a.1.slot_gen));
        let mut cached_unlock: Option<(u32, Vec<u8>, KeySlotTable, MasterKey)> = None;

        for (sb_off, sb) in sb_candidates {
            let slot_bytes = match device.read_at(
                FILE_IMAGE,
                sb.key_slots_offset,
                sb.key_slots_len as usize,
            ) {
                Ok(b) if b.len() == sb.key_slots_len as usize => b,
                _ => {
                    last_err = Some(FsError::CorruptionDetected(
                        "truncated key slot table in DualRegionContainer".into(),
                    ));
                    continue;
                }
            };
            if crc32fast::hash(&slot_bytes) != sb.key_slots_crc32c {
                last_err = Some(FsError::CorruptionDetected(
                    "key slot table crc mismatch".into(),
                ));
                continue;
            }

            let (key_slots, master_key) = match &cached_unlock {
                Some((crc, cached_bytes, table, mk))
                    if *crc == sb.key_slots_crc32c && *cached_bytes == slot_bytes =>
                {
                    (table.clone(), mk.clone())
                }
                _ => {
                    let table: KeySlotTable = match serde_json::from_slice(&slot_bytes) {
                        Ok(t) => t,
                        Err(e) => {
                            last_err = Some(FsError::CorruptionDetected(format!(
                                "malformed key slot table: {e}"
                            )));
                            continue;
                        }
                    };
                    match unlock_key_material(&cfg, None, &table) {
                        Ok((_, mk)) => {
                            cached_unlock =
                                Some((sb.key_slots_crc32c, slot_bytes, table.clone(), mk.clone()));
                            (table, mk)
                        }
                        Err(e) => {
                            // Authoritative CRC-verified KeySlotTable rejected credentials: fail closed!
                            return Err(e);
                        }
                    }
                }
            };

            let mbytes = match device.read_at(FILE_IMAGE, sb.meta_offset, sb.meta_len as usize) {
                Ok(b) if b.len() == sb.meta_len as usize => b,
                _ => {
                    last_err = Some(FsError::CorruptionDetected(
                        "truncated encrypted metadata snapshot".into(),
                    ));
                    continue;
                }
            };
            if crc32fast::hash(&mbytes) != sb.meta_crc32c {
                last_err = Some(FsError::CorruptionDetected(
                    "encrypted metadata snapshot crc mismatch".into(),
                ));
                continue;
            }

            let nonce_len = nonce_len_for(sb.cipher);
            if mbytes.len() < 16 + nonce_len + AEAD_TAG_LEN {
                last_err = Some(FsError::CorruptionDetected(
                    "encrypted metadata envelope too short".into(),
                ));
                continue;
            }
            let meta_epoch = u64::from_le_bytes(mbytes[0..8].try_into().unwrap());
            let meta_seq = u64::from_le_bytes(mbytes[8..16].try_into().unwrap());
            let nonce = &mbytes[16..16 + nonce_len];
            let ct = &mbytes[16 + nonce_len..];

            let expected_nonce = EpochNonceAllocator::encode_epoch_seq_nonce(
                sb.cipher,
                AAD_LIVE_SUPERBLOCK,
                meta_epoch,
                sb.meta_slot_gen,
                meta_seq,
            )?;
            if nonce != expected_nonce.as_slice() {
                last_err = Some(FsError::DecryptionFailed(
                    "metadata envelope nonce mismatch".into(),
                ));
                continue;
            }
            let subkey = derive_epoch_subkey(&master_key, AAD_LIVE_SUPERBLOCK, meta_epoch);
            let aad = meta_aad(sb.meta_slot_gen, meta_epoch, meta_seq);
            let pt = match AeadCipher::new(sb.cipher).open(&subkey, nonce, &aad, ct) {
                Ok(v) => Zeroizing::new(v),
                Err(e) => {
                    emit_audit(
                        cfg.audit.as_ref(),
                        AuditAction::DecryptionError,
                        AuditOutcome::Failed,
                        None,
                        format!("DualRegionContainer metadata AEAD open failed: {e}"),
                    );
                    last_err = Some(e);
                    continue;
                }
            };
            let payload: DualMetaSnapshotPayload = match serde_json::from_slice(&pt) {
                Ok(p) => p,
                Err(e) => {
                    last_err = Some(FsError::CorruptionDetected(format!(
                        "malformed decrypted metadata payload: {e}"
                    )));
                    continue;
                }
            };

            // Atomic key_epoch bump & fsync BEFORE accepting any new writes (INV-017)
            let new_epoch = sb.key_epoch.checked_add(1).ok_or_else(|| {
                FsError::KeyLocked("key_epoch overflowed u64::MAX".into())
            })?;
            let mut nonce_alloc = EpochNonceAllocator::new(sb.cipher, new_epoch)?;
            if let Some(ref rec) = cfg.nonce_recorder {
                nonce_alloc = nonce_alloc.with_recorder(rec.clone());
            }

            let bumped_sb_off = if sb_off == SB_SLOT_0_OFF {
                SB_SLOT_1_OFF
            } else {
                SB_SLOT_0_OFF
            };
            let bumped_gen = sb.slot_gen + 1;
            let bumped_sb = DualEncryptedSuperblock {
                slot_gen: bumped_gen,
                meta_slot_gen: sb.meta_slot_gen,
                cipher: sb.cipher,
                key_epoch: new_epoch,
                next_nonce_seq: 0,
                meta_offset: sb.meta_offset,
                meta_len: sb.meta_len,
                meta_crc32c: sb.meta_crc32c,
                blob_tail: sb.blob_tail,
                key_slots_offset: sb.key_slots_offset,
                key_slots_len: sb.key_slots_len,
                key_slots_crc32c: sb.key_slots_crc32c,
            };
            device.write_at(
                FILE_IMAGE,
                bumped_sb_off,
                &encode_enc_sb(&bumped_sb),
                ReserveClass::MetadataReserve,
            )?;
            device.sync_data(FILE_IMAGE)?;

            let next_blob = AtomicU64::new(payload.next_blob_id.max(1));
            let used_blob_bytes = payload.used_blob_bytes;
            let state = Self::hydrate_payload(payload);
            let has_keychain = cfg
                .key_providers
                .iter()
                .any(|p| p.kind() == KeySlotKind::OsKeychain && p.is_available());

            return Ok(Self {
                inner: Mutex::new(DualInner {
                    state,
                    slot_gen: bumped_gen,
                    meta_slot_gen: sb.meta_slot_gen,
                    active_sb_off: bumped_sb_off,
                    active_meta_off: sb.meta_offset,
                    blob_tail: sb.blob_tail,
                    used_blob_bytes,
                    crypto: Some(DualCryptoState {
                        cipher: sb.cipher,
                        master_key,
                        key_slots,
                        nonce_alloc,
                        audit: cfg.audit,
                        active_crypto_off: sb.key_slots_offset,
                        key_slots_len: sb.key_slots_len,
                        key_slots_crc32c: sb.key_slots_crc32c,
                    }),
                }),
                device,
                durability,
                reserves,
                next_blob_id: next_blob,
                encrypted: true,
                supports_keychain: has_keychain,
                _lock: lock,
            });
        }

        Err(last_err.unwrap_or_else(|| {
            FsError::CorruptionDetected(
                "no valid encrypted superblock in DualRegionContainer".into(),
            )
        }))
    }

    fn hydrate_payload(p: DualMetaSnapshotPayload) -> MetadataCoreState {
        let mut s = MetadataCoreState::new(p.pool_id);
        s.next_id = p.next_id;
        s.durable_rev = p.durable_rev;
        s.feed_seq = p.feed_seq;
        s.volumes = p.volumes.into_iter().collect();
        for b in p.branches {
            let mut inodes = PersistentBTree::new();
            for (k, v) in b.inodes {
                inodes = inodes.insert(k, v);
            }
            let mut dentries = PersistentBTree::new();
            for (k, v) in b.dentries {
                dentries = dentries.insert(k, v);
            }
            s.branches.insert(
                b.meta.id,
                BranchTreeState {
                    meta: b.meta,
                    inodes,
                    dentries,
                },
            );
        }
        for c in p.commits {
            let mut inodes = PersistentBTree::new();
            for (k, v) in c.inodes {
                inodes = inodes.insert(k, v);
            }
            let mut dentries = PersistentBTree::new();
            for (k, v) in c.dentries {
                dentries = dentries.insert(k, v);
            }
            s.commits.insert(
                c.node.id,
                CommitTreeSnapshot {
                    node: c.node,
                    inodes,
                    dentries,
                },
            );
        }
        for snap in p.snapshots {
            s.snapshots.insert(snap.id, snap);
        }
        for anc in p.sync_anchors {
            s.sync_anchors.insert(anc.anchor_id, anc);
        }
        for obj in p.objects {
            s.objects.insert(obj.blob_id, obj);
        }
        s.feeds = p.feeds.into_iter().collect();
        for (op_id, entry) in p.op_cache {
            s.op_order.push_back(op_id);
            s.op_cache.insert(op_id, entry);
        }
        for sess in p.merge_sessions {
            s.merge_sessions.insert(sess.session_id, sess);
        }
        s
    }

    fn build_payload(
        inner: &DualInner,
        next_blob_id: u64,
    ) -> DualMetaSnapshotPayload {
        let s = &inner.state;
        let branches = s
            .branches
            .values()
            .map(|b| {
                let mut inodes = Vec::new();
                b.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                let mut dentries = Vec::new();
                b.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                DualMetaBranchSer {
                    meta: b.meta.clone(),
                    inodes,
                    dentries,
                }
            })
            .collect();
        let commits = s
            .commits
            .values()
            .map(|c| {
                let mut inodes = Vec::new();
                c.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                let mut dentries = Vec::new();
                c.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                DualMetaCommitSer {
                    node: c.node.clone(),
                    inodes,
                    dentries,
                }
            })
            .collect();
        let op_cache = s
            .op_order
            .iter()
            .filter_map(|id| s.op_cache.get(id).map(|v| (*id, v.clone())))
            .collect();
        DualMetaSnapshotPayload {
            pool_id: s.pool_id,
            next_id: s.next_id,
            durable_rev: s.durable_rev,
            feed_seq: s.feed_seq,
            next_blob_id,
            used_blob_bytes: inner.used_blob_bytes,
            volumes: s.volumes.iter().map(|(&k, &v)| (k, v)).collect(),
            branches,
            commits,
            snapshots: s.snapshots.values().cloned().collect(),
            sync_anchors: s.sync_anchors.values().cloned().collect(),
            objects: s.objects.values().cloned().collect(),
            feeds: s.feeds.iter().map(|(&k, v)| (k, v.clone())).collect(),
            op_cache,
            merge_sessions: s.merge_sessions.values().cloned().collect(),
        }
    }

    fn persist_meta_locked(
        inner: &mut DualInner,
        device: &dyn DurabilityDevice,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        next_blob_id: u64,
    ) -> FsResult<()> {
        let payload = Self::build_payload(inner, next_blob_id);
        let bytes = Zeroizing::new(
            serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?,
        );
        let next_gen = inner.slot_gen + 1;
        let sb_off = if inner.active_sb_off == SB_SLOT_0_OFF {
            SB_SLOT_1_OFF
        } else {
            SB_SLOT_0_OFF
        };

        if inner.crypto.is_some() {
            let (
                cipher,
                key_epoch,
                nonce_seq,
                nonce,
                ct,
                key_slots_offset,
                key_slots_len,
                key_slots_crc32c,
                next_nonce_seq,
            ) = {
                let crypto = inner.crypto.as_mut().unwrap();
                let key_epoch = crypto.nonce_alloc.key_epoch();
                let nonce_seq = crypto.nonce_alloc.next_seq();
                let nonce = crypto
                    .nonce_alloc
                    .next_nonce(AAD_LIVE_SUPERBLOCK, next_gen)?;
                let subkey = derive_epoch_subkey(&crypto.master_key, AAD_LIVE_SUPERBLOCK, key_epoch);
                let aad = meta_aad(next_gen, key_epoch, nonce_seq);
                let ct = AeadCipher::new(crypto.cipher).seal(&subkey, &nonce, &aad, &bytes)?;
                (
                    crypto.cipher,
                    key_epoch,
                    nonce_seq,
                    nonce,
                    ct,
                    crypto.active_crypto_off,
                    crypto.key_slots_len,
                    crypto.key_slots_crc32c,
                    crypto.nonce_alloc.next_seq(),
                )
            };

            let mut envelope = Vec::with_capacity(16 + nonce.len() + ct.len());
            envelope.extend_from_slice(&key_epoch.to_le_bytes());
            envelope.extend_from_slice(&nonce_seq.to_le_bytes());
            envelope.extend_from_slice(&nonce);
            envelope.extend_from_slice(&ct);

            let meta_offset = if envelope.len() as u64 <= ENC_META_SLOT_MAX_LEN {
                if inner.active_meta_off == ENC_META_SLOT_0_OFF {
                    ENC_META_SLOT_1_OFF
                } else {
                    ENC_META_SLOT_0_OFF
                }
            } else {
                let off = inner.blob_tail;
                if inner.used_blob_bytes.saturating_add(envelope.len() as u64)
                    > reserves.limit_for(ReserveClass::MetadataReserve)
                {
                    return Err(FsError::NoSpace);
                }
                inner.blob_tail = off + envelope.len() as u64;
                off
            };

            device.write_at(
                FILE_IMAGE,
                meta_offset,
                &envelope,
                ReserveClass::MetadataReserve,
            )?;
            if durability == DurabilityMode::Durable {
                device.sync_data(FILE_IMAGE)?;
            }

            let sb = DualEncryptedSuperblock {
                slot_gen: next_gen,
                meta_slot_gen: next_gen,
                cipher,
                key_epoch,
                next_nonce_seq,
                meta_offset,
                meta_len: envelope.len() as u64,
                meta_crc32c: crc32fast::hash(&envelope),
                blob_tail: inner.blob_tail,
                key_slots_offset,
                key_slots_len,
                key_slots_crc32c,
            };
            device.write_at(
                FILE_IMAGE,
                sb_off,
                &encode_enc_sb(&sb),
                ReserveClass::MetadataReserve,
            )?;
            if durability == DurabilityMode::Durable {
                device.sync_data(FILE_IMAGE)?;
            }
            inner.slot_gen = next_gen;
            inner.meta_slot_gen = next_gen;
            inner.active_sb_off = sb_off;
            inner.active_meta_off = meta_offset;
            return Ok(());
        }

        let meta_offset = if bytes.len() as u64 <= META_SLOT_MAX_LEN {
            if inner.active_meta_off == META_SLOT_0_OFF {
                META_SLOT_1_OFF
            } else {
                META_SLOT_0_OFF
            }
        } else {
            let off = inner.blob_tail;
            if inner.used_blob_bytes.saturating_add(bytes.len() as u64)
                > reserves.limit_for(ReserveClass::MetadataReserve)
            {
                return Err(FsError::NoSpace);
            }
            inner.blob_tail = off + bytes.len() as u64;
            off
        };

        device.write_at(FILE_IMAGE, meta_offset, &bytes, ReserveClass::MetadataReserve)?;
        if durability == DurabilityMode::Durable {
            device.sync_data(FILE_IMAGE)?;
        }

        let sb = DualSuperblock {
            slot_gen: next_gen,
            meta_offset,
            meta_len: bytes.len() as u64,
            meta_crc32c: crc32fast::hash(&bytes),
            blob_tail: inner.blob_tail,
        };
        device.write_at(
            FILE_IMAGE,
            sb_off,
            &encode_sb(&sb),
            ReserveClass::MetadataReserve,
        )?;
        if durability == DurabilityMode::Durable {
            device.sync_data(FILE_IMAGE)?;
        }
        inner.slot_gen = next_gen;
        inner.meta_slot_gen = next_gen;
        inner.active_sb_off = sb_off;
        inner.active_meta_off = meta_offset;
        Ok(())
    }

    fn maybe_persist(&self, inner: &mut DualInner, force: bool) -> FsResult<()> {
        if force || self.durability == DurabilityMode::Durable {
            Self::persist_meta_locked(
                inner,
                self.device.as_ref(),
                self.durability,
                self.reserves,
                self.next_blob_id.load(Ordering::Relaxed),
            )?;
        }
        Ok(())
    }
}

impl MetadataStore for DualRegionContainer {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_full_encryption: self.encrypted,
            supports_keychain: self.supports_keychain,
            ..Default::default()
        }
    }

    fn pool_id(&self) -> PoolId {
        self.inner.lock().state.pool_id
    }

    fn init_volume(
        &self,
        volume_id: VolumeId,
        root_mode: u32,
        now_ns: u64,
    ) -> FsResult<(BranchId, CommitId)> {
        let mut g = self.inner.lock();
        let res = g.state.init_volume(volume_id, root_mode, now_ns)?;
        self.maybe_persist(&mut g, false)?;
        Ok(res)
    }

    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        let mut g = self.inner.lock();
        if let Some(existing) = g.state.lookup_operation(plan.op_id, plan.payload_digest)? {
            return Ok(existing);
        }
        let durable = plan.durability == DurabilityMode::Durable;
        let outcome = g.state.apply_plan(plan)?;
        if matches!(outcome, CommitOutcome::Committed { .. }) && durable {
            g.state.mark_all_durable();
            self.maybe_persist(&mut g, true)?;
        }
        Ok(outcome)
    }

    fn lookup_operation(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
    ) -> FsResult<Option<CommitOutcome>> {
        self.inner
            .lock()
            .state
            .lookup_operation(op_id, payload_digest)
    }

    fn sync_durable(&self) -> FsResult<u64> {
        let mut g = self.inner.lock();
        self.device.sync_data(FILE_IMAGE)?;
        let rev = g.state.mark_all_durable();
        Self::persist_meta_locked(
            &mut g,
            self.device.as_ref(),
            DurabilityMode::Durable,
            self.reserves,
            self.next_blob_id.load(Ordering::Relaxed),
        )?;
        Ok(rev)
    }

    fn get_inode(&self, branch: BranchId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let g = self.inner.lock();
        let b = g.state.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(b.inodes.get(&inode.0).cloned())
    }

    fn get_inode_at_commit(&self, commit: CommitId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let g = self.inner.lock();
        let c = g.state.commits.get(&commit).ok_or(FsError::NotFound)?;
        Ok(c.inodes.get(&inode.0).cloned())
    }

    fn lookup_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.inner.lock();
        let b = g.state.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(b.dentries.get(&(parent.0, name.to_string())).map(|id| InodeId(*id)))
    }

    fn lookup_dentry_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.inner.lock();
        let c = g.state.commits.get(&commit).ok_or(FsError::NotFound)?;
        Ok(c.dentries.get(&(parent.0, name.to_string())).map(|id| InodeId(*id)))
    }

    fn readdir(
        &self,
        branch: BranchId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.inner.lock().state.readdir(branch, parent, cookie, limit)
    }

    fn readdir_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        self.inner
            .lock()
            .state
            .readdir_at_commit(commit, parent, cookie, limit)
    }

    fn get_branch(&self, branch: BranchId) -> FsResult<Option<BranchMeta>> {
        Ok(self
            .inner
            .lock()
            .state
            .branches
            .get(&branch)
            .map(|b| b.meta.clone()))
    }

    fn list_branches(&self, volume: VolumeId) -> FsResult<Vec<BranchMeta>> {
        Ok(self
            .inner
            .lock()
            .state
            .branches
            .values()
            .filter(|b| b.meta.volume_id == volume)
            .map(|b| b.meta.clone())
            .collect())
    }

    fn get_commit(&self, commit: CommitId) -> FsResult<Option<CommitNode>> {
        Ok(self
            .inner
            .lock()
            .state
            .commits
            .get(&commit)
            .map(|c| c.node.clone()))
    }

    fn get_snapshot(&self, snap: SnapshotId) -> FsResult<Option<SnapshotMeta>> {
        Ok(self.inner.lock().state.snapshots.get(&snap).cloned())
    }

    fn list_snapshots(&self, volume: VolumeId) -> FsResult<Vec<SnapshotMeta>> {
        Ok(self
            .inner
            .lock()
            .state
            .snapshots
            .values()
            .filter(|s| s.volume_id == volume)
            .cloned()
            .collect())
    }

    fn create_snapshot(
        &self,
        volume_id: VolumeId,
        branch_id: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let mut g = self.inner.lock();
        let snap = g
            .state
            .create_snapshot(volume_id, branch_id, name, durable, now_ns)?;
        if durable {
            g.state.mark_all_durable();
        }
        self.maybe_persist(&mut g, durable)?;
        Ok(snap)
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .snapshots
            .remove(&snap)
            .ok_or(FsError::NotFound)?;
        self.maybe_persist(&mut g, false)
    }

    fn create_branch(
        &self,
        volume_id: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g
            .state
            .create_branch(volume_id, name, base_commit, now_ns)?;
        self.maybe_persist(&mut g, false)?;
        Ok(meta)
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.branches.remove(&branch).ok_or(FsError::NotFound)?;
        g.state.feeds.remove(&branch);
        self.maybe_persist(&mut g, false)
    }

    fn rollback_branch(
        &self,
        branch: BranchId,
        target_commit: CommitId,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g.state.rollback_branch(branch, target_commit)?;
        self.maybe_persist(&mut g, self.durability == DurabilityMode::Durable)?;
        Ok(meta)
    }

    fn publish_commit(
        &self,
        branch: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let mut g = self.inner.lock();
        let node = g.state.publish_commit(branch, message, summary, now_ns)?;
        self.maybe_persist(&mut g, false)?;
        Ok(node)
    }

    fn watch_commits(
        &self,
        branch: BranchId,
        from_seq: u64,
        limit: usize,
    ) -> FsResult<Vec<ChangeFeedEntry>> {
        self.inner
            .lock()
            .state
            .watch_commits(branch, from_seq, limit)
    }

    fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.sync_anchors.insert(anchor.anchor_id, anchor);
        self.maybe_persist(&mut g, false)
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .sync_anchors
            .remove(&anchor_id)
            .ok_or(FsError::NotFound)?;
        self.maybe_persist(&mut g, false)
    }

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>> {
        Ok(self.inner.lock().state.objects.get(&blob_id).cloned())
    }

    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> {
        Ok(self.inner.lock().state.objects.values().cloned().collect())
    }

    fn put_object(&self, record: ObjectRecord) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.objects.insert(record.blob_id, record);
        self.maybe_persist(&mut g, false)
    }

    fn transition_object_state(
        &self,
        blob_id: BlobId,
        expected: BlobState,
        next: BlobState,
    ) -> FsResult<ObjectRecord> {
        let mut g = self.inner.lock();
        let rec = g.state.objects.get_mut(&blob_id).ok_or(FsError::NotFound)?;
        if rec.state != expected {
            return Err(FsError::Conflict("blob state mismatch".into()));
        }
        if expected == BlobState::Reclaimable && next != BlobState::Deleted {
            return Err(FsError::Conflict("reclaimable blob cannot resurrect".into()));
        }
        rec.state = next;
        let out = rec.clone();
        self.maybe_persist(&mut g, false)?;
        Ok(out)
    }

    fn update_object_location(
        &self,
        blob_id: BlobId,
        expected_gen: LocationGeneration,
        new_location: PhysicalLocation,
    ) -> FsResult<ObjectRecord> {
        let mut g = self.inner.lock();
        let rec = g.state.objects.get_mut(&blob_id).ok_or(FsError::NotFound)?;
        if rec.location.location_gen != expected_gen {
            return Err(FsError::Conflict("location_gen mismatch".into()));
        }
        rec.location = new_location;
        let out = rec.clone();
        self.maybe_persist(&mut g, true)?;
        Ok(out)
    }

    fn collect_retention_roots(
        &self,
        pinned_inodes: &[InodeId],
        pinned_blobs: &[BlobId],
    ) -> FsResult<RetentionRoots> {
        Ok(self
            .inner
            .lock()
            .state
            .collect_retention_roots(pinned_inodes, pinned_blobs))
    }

    fn capture_active_view(&self, branch: BranchId) -> FsResult<u64> {
        let mut g = self.inner.lock();
        let b = g.state.branches.get(&branch).ok_or(FsError::NotFound)?.clone();
        let id = g.state.next_view_id;
        g.state.next_view_id += 1;
        g.state.ephemeral_views.insert(
            id,
            EphemeralView {
                branch_id: branch,
                active_rev: b.meta.active_rev,
                inodes: b.inodes,
                dentries: b.dentries,
            },
        );
        Ok(id)
    }

    fn restore_active_view(&self, branch: BranchId, view_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        let view = g
            .state
            .ephemeral_views
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if view.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view belongs to different branch".into(),
            ));
        }
        let b = g.state.branches.get_mut(&branch).ok_or(FsError::NotFound)?;
        b.inodes = view.inodes;
        b.dentries = view.dentries;
        b.meta.active_rev += 1;
        Ok(())
    }

    fn drop_active_view(&self, view_id: u64) -> FsResult<()> {
        self.inner.lock().state.ephemeral_views.remove(&view_id);
        Ok(())
    }

    fn promote_active_view(
        &self,
        branch: BranchId,
        view_id: u64,
        name: String,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let mut g = self.inner.lock();
        let view = g
            .state
            .ephemeral_views
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if view.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view belongs to different branch".into(),
            ));
        }
        let vol_id = g
            .state
            .branches
            .get(&branch)
            .ok_or(FsError::NotFound)?
            .meta
            .volume_id;
        let commit_id = CommitId(g.state.alloc_id(1));
        let lineage_id = LogicalLineageId(g.state.alloc_id(1));
        let head = g.state.branches.get(&branch).unwrap().meta.head_commit;
        let commit_node = CommitNode {
            id: commit_id,
            volume_id: vol_id,
            branch_id: branch,
            parents: vec![head],
            lineage_id,
            active_rev: view.active_rev,
            message: Some(format!("promoted:{name}")),
            created_ns: now_ns,
        };
        g.state.commits.insert(
            commit_id,
            CommitTreeSnapshot {
                node: commit_node,
                inodes: view.inodes,
                dentries: view.dentries,
            },
        );
        let snap_id = SnapshotId(g.state.alloc_id(1));
        let snap = SnapshotMeta {
            id: snap_id,
            volume_id: vol_id,
            origin_branch: branch,
            commit_id,
            name,
            durable: true,
            created_ns: now_ns,
        };
        g.state.snapshots.insert(snap_id, snap.clone());
        g.state.mark_all_durable();
        self.maybe_persist(&mut g, true)?;
        Ok(snap)
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        let mut g = self.inner.lock();
        let base = g.state.alloc_id(count);
        Ok(base)
    }

    fn memory_stats(&self) -> MetadataMemoryStats {
        self.inner.lock().state.memory_stats()
    }

    fn durable_revision(&self) -> u64 {
        self.inner.lock().state.durable_rev
    }

    fn active_revision(&self, branch: BranchId) -> FsResult<u64> {
        self.inner
            .lock()
            .state
            .branches
            .get(&branch)
            .map(|b| b.meta.active_rev)
            .ok_or(FsError::NotFound)
    }

    fn verify_integrity(&self) -> FsResult<Vec<String>> {
        self.inner.lock().state.verify_integrity()
    }

    fn list_volumes(&self) -> FsResult<Vec<VolumeId>> {
        Ok(self.inner.lock().state.list_volumes())
    }

    fn list_commits(&self, volume: VolumeId) -> FsResult<Vec<CommitNode>> {
        Ok(self.inner.lock().state.list_commits(volume))
    }

    fn list_sync_anchors(&self, volume: VolumeId) -> FsResult<Vec<SyncAnchor>> {
        Ok(self.inner.lock().state.list_sync_anchors(volume))
    }

    fn publish_restored_commit(
        &self,
        volume: VolumeId,
        branch: BranchId,
        parents: Vec<CommitId>,
        lineage_id: LogicalLineageId,
        message: Option<String>,
        created_ns: u64,
    ) -> FsResult<CommitNode> {
        let mut g = self.inner.lock();
        let b_vol = g
            .state
            .branches
            .get(&branch)
            .ok_or(FsError::NotFound)?
            .meta
            .volume_id;
        if b_vol != volume {
            return Err(FsError::InvalidArgument(
                "branch belongs to different volume".into(),
            ));
        }
        let node = g.state.publish_commit_with_lineage(
            branch,
            Some(parents),
            Some(lineage_id),
            message,
            ChangeSummary::default(),
            created_ns,
        )?;
        self.maybe_persist(&mut g, self.durability == DurabilityMode::Durable)?;
        Ok(node)
    }

    fn publish_merge_commit(
        &self,
        volume: VolumeId,
        branch: BranchId,
        parents: Vec<CommitId>,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let mut g = self.inner.lock();
        let node = g
            .state
            .publish_merge_commit(volume, branch, parents, message, summary, now_ns)?;
        self.maybe_persist(&mut g, self.durability != DurabilityMode::Volatile)?;
        Ok(node)
    }

    fn put_merge_session(&self, session: StagedMergeSession) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.put_merge_session(session);
        self.maybe_persist(&mut g, self.durability != DurabilityMode::Volatile)
    }

    fn get_merge_session(&self, session_id: MergeSessionId) -> FsResult<Option<StagedMergeSession>> {
        Ok(self.inner.lock().state.get_merge_session(session_id))
    }

    fn list_merge_sessions(&self, branch: Option<BranchId>) -> FsResult<Vec<StagedMergeSession>> {
        Ok(self.inner.lock().state.list_merge_sessions(branch))
    }

    fn delete_merge_session(&self, session_id: MergeSessionId) -> FsResult<bool> {
        let mut g = self.inner.lock();
        let existed = g.state.delete_merge_session(session_id);
        if existed {
            self.maybe_persist(&mut g, self.durability != DurabilityMode::Volatile)?;
        }
        Ok(existed)
    }

    fn export_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        self.inner.lock().state.export_commit_tree(commit)
    }

    fn import_commit_snapshot(&self, export: CommitTreeExport) -> FsResult<()> {
        let mut g = self.inner.lock();
        let already = g.state.commits.contains_key(&export.node.id);
        g.state.import_commit_snapshot(export)?;
        if !already {
            self.maybe_persist(&mut g, self.durability != DurabilityMode::Volatile)?;
        }
        Ok(())
    }

    fn advance_branch_head_checked(
        &self,
        branch: BranchId,
        expected_head: CommitId,
        expected_epoch: BranchEpoch,
        new_head: CommitId,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g.state.advance_branch_head_checked(
            branch,
            expected_head,
            expected_epoch,
            new_head,
            summary,
            now_ns,
        )?;
        self.maybe_persist(&mut g, self.durability != DurabilityMode::Volatile)?;
        Ok(meta)
    }
}

impl BlobStore for DualRegionContainer {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_full_encryption: self.encrypted,
            supports_keychain: self.supports_keychain,
            ..Default::default()
        }
    }

    fn allocate_blob_id(&self) -> BlobId {
        BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed))
    }

    fn write_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let mut g = self.inner.lock();
        let projected = g.used_blob_bytes.saturating_add(data.len() as u64);
        if projected > self.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }
        let offset = g.blob_tail;
        let crc = crc32fast::hash(data);
        if let Some(ref mut crypto) = g.crypto {
            let key_epoch = crypto.nonce_alloc.key_epoch();
            let nonce_seq = crypto.nonce_alloc.next_seq();
            let nonce = crypto.nonce_alloc.next_nonce(AAD_LIVE_RECORD, blob_id.0)?;
            let subkey = derive_epoch_subkey(&crypto.master_key, AAD_LIVE_RECORD, key_epoch);
            let aad = blob_aad(blob_id.0, key_epoch, nonce_seq, data.len() as u64);
            let ct = AeadCipher::new(crypto.cipher).seal(&subkey, &nonce, &aad, data)?;
            let mut rec = Vec::with_capacity(BLOB_REC_HDR_LEN + nonce.len() + ct.len());
            rec.extend_from_slice(&BLOB_REC_MAGIC.to_le_bytes());
            rec.extend_from_slice(&blob_id.0.to_le_bytes());
            rec.extend_from_slice(&key_epoch.to_le_bytes());
            rec.extend_from_slice(&nonce_seq.to_le_bytes());
            rec.extend_from_slice(&(data.len() as u64).to_le_bytes());
            rec.extend_from_slice(&nonce);
            rec.extend_from_slice(&ct);
            self.device.write_at(FILE_IMAGE, offset, &rec, reserve)?;
            g.blob_tail = offset + rec.len() as u64;
        } else {
            self.device.write_at(FILE_IMAGE, offset, data, reserve)?;
            g.blob_tail = offset + data.len() as u64;
        }
        g.used_blob_bytes = projected;
        Ok(PhysicalLocation {
            segment_id: 0,
            offset,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc,
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        if self.durability != DurabilityMode::Volatile {
            self.device.sync_data(FILE_IMAGE)?;
        }
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        if self.encrypted {
            let (cipher, master_key, audit, pool_id) = {
                let g = self.inner.lock();
                let crypto = g.crypto.as_ref().ok_or_else(|| {
                    FsError::CapabilityUnsupported("missing encryption context".into())
                })?;
                (
                    crypto.cipher,
                    crypto.master_key.clone(),
                    crypto.audit.clone(),
                    g.state.pool_id,
                )
            };
            let nonce_len = nonce_len_for(cipher);
            let rec_len = BLOB_REC_HDR_LEN + nonce_len + location.len as usize + AEAD_TAG_LEN;
            let buf = self.device.read_at(FILE_IMAGE, location.offset, rec_len)?;
            if buf.len() != rec_len {
                return Err(FsError::CorruptionDetected(
                    "truncated encrypted dual-region blob".into(),
                ));
            }
            let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
            if magic != BLOB_REC_MAGIC {
                return Err(FsError::CorruptionDetected(
                    "encrypted dual-region blob magic mismatch".into(),
                ));
            }
            let blob_id = u64::from_le_bytes(buf[4..12].try_into().unwrap());
            let key_epoch = u64::from_le_bytes(buf[12..20].try_into().unwrap());
            let nonce_seq = u64::from_le_bytes(buf[20..28].try_into().unwrap());
            let plaintext_len = u64::from_le_bytes(buf[28..36].try_into().unwrap());
            if plaintext_len != location.len {
                return Err(FsError::CorruptionDetected(
                    "encrypted dual-region blob length mismatch".into(),
                ));
            }
            let nonce = &buf[36..36 + nonce_len];
            let ct = &buf[36 + nonce_len..];
            let expected_nonce = EpochNonceAllocator::encode_epoch_seq_nonce(
                cipher,
                AAD_LIVE_RECORD,
                key_epoch,
                blob_id,
                nonce_seq,
            )?;
            if nonce != expected_nonce.as_slice() {
                emit_audit(
                    audit.as_ref(),
                    AuditAction::DecryptionError,
                    AuditOutcome::Failed,
                    Some(pool_id),
                    "dual-region blob nonce mismatch",
                );
                return Err(FsError::DecryptionFailed(
                    "dual-region blob nonce mismatch".into(),
                ));
            }
            let subkey = derive_epoch_subkey(&master_key, AAD_LIVE_RECORD, key_epoch);
            let aad = blob_aad(blob_id, key_epoch, nonce_seq, plaintext_len);
            let pt = match AeadCipher::new(cipher).open(&subkey, nonce, &aad, ct) {
                Ok(v) => Zeroizing::new(v),
                Err(e) => {
                    emit_audit(
                        audit.as_ref(),
                        AuditAction::DecryptionError,
                        AuditOutcome::Failed,
                        Some(pool_id),
                        format!("dual-region blob AEAD open failed: {e}"),
                    );
                    return Err(e);
                }
            };
            if crc32fast::hash(&pt) != location.crc32c {
                return Err(FsError::CorruptionDetected(
                    "dual-region blob crc mismatch".into(),
                ));
            }
            return Ok(Bytes::copy_from_slice(&pt));
        }

        let buf = self
            .device
            .read_at(FILE_IMAGE, location.offset, location.len as usize)?;
        if buf.len() != location.len as usize {
            return Err(FsError::CorruptionDetected("truncated dual-region blob".into()));
        }
        if crc32fast::hash(&buf) != location.crc32c {
            return Err(FsError::CorruptionDetected("dual-region blob crc mismatch".into()));
        }
        Ok(Bytes::from(buf))
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        if offset >= location.len {
            return Ok(Bytes::new());
        }
        if self.encrypted {
            let full = self.read_blob(location)?;
            let start = offset as usize;
            let end = (start + len).min(full.len());
            return Ok(full.slice(start..end));
        }
        let avail = (location.len - offset).min(len as u64) as usize;
        let buf = self
            .device
            .read_at(FILE_IMAGE, location.offset + offset, avail)?;
        Ok(Bytes::from(buf))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let _ = self.read_blob(location)?;
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.used_blob_bytes = g.used_blob_bytes.saturating_sub(location.len);
        Ok(())
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let g = self.inner.lock();
        PoolCapacityStats {
            total_capacity_bytes: self.reserves.total_capacity_bytes,
            used_bytes: g.used_blob_bytes,
            metadata_reserve_bytes: self.reserves.metadata_reserve_bytes,
            maintenance_reserve_bytes: self.reserves.maintenance_reserve_bytes,
            emergency_reserve_bytes: self.reserves.emergency_reserve_bytes,
        }
    }
}
