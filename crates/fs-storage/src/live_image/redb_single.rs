use bytes::Bytes;
use fs_core::{
    AuditAction, AuditOutcome, BackendCapabilities, BlobId, BlobState, BlobStore, BranchEpoch,
    BranchId, BranchMeta, ChangeFeedEntry, ChangeSummary, CipherSuite, CommitId, CommitNode,
    CommitOutcome, CommitTreeExport, CURRENT_FORMAT_VERSION, DurabilityDevice, DurabilityMode,
    EncryptionScope, FormatHeader, FsError, FsResult, INLINE_THRESHOLD_DEFAULT,
    INLINE_THRESHOLD_MAX, InodeId, InodeMeta, KeyProvider, KeySlotId, KeySlotKind, KeySlotMeta,
    LocationGeneration, LogicalLineageId, MAGIC_REDB, MergeSessionId, MetadataMemoryStats,
    MetadataStore, MutationPlan, ObjectRecord, OperationId, PhysicalLocation, PoolCapacityStats,
    PoolId, PoolReservesConfig, ReaddirCookie, ReaddirPage, ReserveClass, RetentionRoots,
    SharedAuditSink, SnapshotId, SnapshotMeta, StagedMergeSession, SyncAnchor, VolumeId,
};
use fs_crypto::{
    AeadCipher, EpochNonceAllocator, KeySlotTable, MasterKey, AAD_LIVE_PAGE, AEAD_TAG_LEN,
    build_aad, derive_epoch_subkey,
};
use parking_lot::Mutex;
use redb::{Database, StorageBackend, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use zeroize::Zeroizing;

use crate::live_image::dual_region::SingleFileDevice;
use crate::live_image::{
    FEATURE_LIVE_FULL_ENCRYPTION, LiveImageCryptoConfig, create_initial_key_material, emit_audit,
    now_unix_ns, unlock_key_material, validate_live_crypto_policy,
};
use crate::lock::PoolLock;
use crate::metadata::common::{
    BranchFeedState, BranchTreeState, CommitTreeSnapshot, EphemeralView, MetadataCoreState,
    PersistentBTree,
};

const HEADER_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("st005_header");
const STATE_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("st005_state");
const BLOB_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("st005_blobs");

const FILE_IMAGE: u64 = 1;
const REDB_PAGE_SIZE: usize = 4096;
const REDB_SB_0_OFF: u64 = 0;
const REDB_SB_1_OFF: u64 = 4096;
const REDB_SB_LEN: usize = 100;
const REDB_CRYPTO_0_OFF: u64 = 8192;
const REDB_CRYPTO_1_OFF: u64 = 8192 + 65536;
const REDB_CRYPTO_MAX_LEN: u64 = 65536;
const REDB_DATA_START: u64 = 8192 + 2 * 65536;
const PAGE_HDR_MAGIC: u32 = 0x4852_5047; // "HRPG"
const PAGE_HDR_LEN: usize = 32;
const PAGE_FRAME_LEN: usize = PAGE_HDR_LEN + REDB_PAGE_SIZE + AEAD_TAG_LEN;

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
            "unknown RedbSingleFileStore cipher id {id}"
        ))),
    }
}

#[derive(Debug, Clone)]
struct RedbCryptoSuperblock {
    slot_gen: u64,
    cipher: CipherSuite,
    key_epoch: u64,
    logical_len: u64,
    key_slots_offset: u64,
    key_slots_len: u64,
    key_slots_crc32c: u32,
}

fn encode_redb_sb(sb: &RedbCryptoSuperblock) -> [u8; REDB_SB_LEN] {
    let hdr = FormatHeader::new(
        MAGIC_REDB,
        CURRENT_FORMAT_VERSION,
        0,
        FEATURE_LIVE_FULL_ENCRYPTION,
        0,
    )
    .encode();
    let mut buf = [0u8; REDB_SB_LEN];
    buf[0..40].copy_from_slice(&hdr);
    buf[40..48].copy_from_slice(&sb.slot_gen.to_le_bytes());
    buf[48] = cipher_to_id(sb.cipher);
    buf[56..64].copy_from_slice(&sb.key_epoch.to_le_bytes());
    buf[64..72].copy_from_slice(&sb.logical_len.to_le_bytes());
    buf[72..80].copy_from_slice(&sb.key_slots_offset.to_le_bytes());
    buf[80..88].copy_from_slice(&sb.key_slots_len.to_le_bytes());
    buf[88..92].copy_from_slice(&sb.key_slots_crc32c.to_le_bytes());
    let crc = crc32fast::hash(&buf[40..96]);
    buf[96..100].copy_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_redb_sb(bytes: &[u8]) -> FsResult<RedbCryptoSuperblock> {
    if bytes.len() < REDB_SB_LEN {
        return Err(FsError::CorruptionDetected(
            "encrypted redb superblock short".into(),
        ));
    }
    let hdr = FormatHeader::decode(&bytes[0..40])?;
    hdr.validate(MAGIC_REDB, CURRENT_FORMAT_VERSION, FEATURE_LIVE_FULL_ENCRYPTION)?;
    if (hdr.incompat_features & FEATURE_LIVE_FULL_ENCRYPTION) == 0 {
        return Err(FsError::IncompatibleFormat(
            "RedbSingleFileStore header missing encryption flag".into(),
        ));
    }
    let stored_crc = u32::from_le_bytes(bytes[96..100].try_into().unwrap());
    if crc32fast::hash(&bytes[40..96]) != stored_crc {
        return Err(FsError::CorruptionDetected(
            "encrypted redb superblock crc mismatch".into(),
        ));
    }
    let cipher = id_to_cipher(bytes[48])?;
    Ok(RedbCryptoSuperblock {
        slot_gen: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
        cipher,
        key_epoch: u64::from_le_bytes(bytes[56..64].try_into().unwrap()),
        logical_len: u64::from_le_bytes(bytes[64..72].try_into().unwrap()),
        key_slots_offset: u64::from_le_bytes(bytes[72..80].try_into().unwrap()),
        key_slots_len: u64::from_le_bytes(bytes[80..88].try_into().unwrap()),
        key_slots_crc32c: u32::from_le_bytes(bytes[88..92].try_into().unwrap()),
    })
}

fn page_slot_offset(page_id: u64, slot_is_b: bool) -> u64 {
    let slot_idx = page_id * 2 + u64::from(slot_is_b);
    REDB_DATA_START + slot_idx * (PAGE_FRAME_LEN as u64)
}

fn map_fs_err_io(err: FsError) -> std::io::Error {
    match err {
        FsError::DecryptionFailed(m) | FsError::CorruptionDetected(m) => {
            std::io::Error::new(ErrorKind::InvalidData, m)
        }
        FsError::NoSpace => std::io::Error::new(ErrorKind::StorageFull, "no space left"),
        other => std::io::Error::new(ErrorKind::Other, other.to_string()),
    }
}

struct PageSlotMeta {
    latest_is_b: bool,
    durable_is_b: Option<bool>,
}

enum SlotProbe {
    Empty,
    Valid {
        key_epoch: u64,
        write_seq: u64,
        plaintext: Zeroizing<[u8; REDB_PAGE_SIZE]>,
    },
    Corrupt(String),
}

struct EncryptedRedbState {
    logical_len: u64,
    durable_logical_len: u64,
    slot_gen: u64,
    latest_sb_is_1: bool,
    durable_sb_is_1: bool,
    active_crypto_off: u64,
    key_slots: KeySlotTable,
    key_slots_len: u64,
    key_slots_crc32c: u32,
    nonce_alloc: EpochNonceAllocator,
    pages: HashMap<u64, PageSlotMeta>,
    sb_dirty: bool,
}

struct EncryptedRedbShared {
    device: Arc<dyn DurabilityDevice>,
    cipher: CipherSuite,
    master_key: MasterKey,
    audit: Option<SharedAuditSink>,
    pool_id: PoolId,
    state: Mutex<EncryptedRedbState>,
}

impl std::fmt::Debug for EncryptedRedbShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedRedbShared")
            .field("cipher", &self.cipher)
            .field("pool_id", &self.pool_id)
            .finish()
    }
}

impl EncryptedRedbShared {
    fn write_sb_locked(&self, st: &mut EncryptedRedbState) -> std::io::Result<()> {
        let target_is_1 = !st.durable_sb_is_1;
        let sb_off = if target_is_1 {
            REDB_SB_1_OFF
        } else {
            REDB_SB_0_OFF
        };
        let next_gen = st.slot_gen + 1;
        let sb = RedbCryptoSuperblock {
            slot_gen: next_gen,
            cipher: self.cipher,
            key_epoch: st.nonce_alloc.key_epoch(),
            logical_len: st.logical_len,
            key_slots_offset: st.active_crypto_off,
            key_slots_len: st.key_slots_len,
            key_slots_crc32c: st.key_slots_crc32c,
        };
        self.device
            .write_at(
                FILE_IMAGE,
                sb_off,
                &encode_redb_sb(&sb),
                ReserveClass::MetadataReserve,
            )
            .map_err(map_fs_err_io)?;
        st.slot_gen = next_gen;
        st.latest_sb_is_1 = target_is_1;
        st.sb_dirty = false;
        Ok(())
    }

    fn probe_single_slot(
        &self,
        page_id: u64,
        slot_is_b: bool,
    ) -> std::io::Result<SlotProbe> {
        let off = page_slot_offset(page_id, slot_is_b);
        let buf = self
            .device
            .read_at(FILE_IMAGE, off, PAGE_FRAME_LEN)
            .map_err(map_fs_err_io)?;
        if buf.is_empty() || buf.iter().all(|&b| b == 0) {
            return Ok(SlotProbe::Empty);
        }
        if buf.len() < PAGE_FRAME_LEN {
            return Ok(SlotProbe::Corrupt("truncated encrypted redb page".into()));
        }
        let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let hdr_page_id = u64::from_le_bytes(buf[4..12].try_into().unwrap());
        let key_epoch = u64::from_le_bytes(buf[12..20].try_into().unwrap());
        let write_seq = u64::from_le_bytes(buf[20..28].try_into().unwrap());
        let hdr_crc = u32::from_le_bytes(buf[28..32].try_into().unwrap());
        if magic != PAGE_HDR_MAGIC || hdr_page_id != page_id || crc32fast::hash(&buf[0..28]) != hdr_crc {
            return Ok(SlotProbe::Corrupt("invalid encrypted redb page header".into()));
        }
        let nonce = match EpochNonceAllocator::encode_epoch_seq_nonce(
            self.cipher,
            AAD_LIVE_PAGE,
            key_epoch,
            page_id,
            write_seq,
        ) {
            Ok(n) => n,
            Err(e) => return Ok(SlotProbe::Corrupt(e.to_string())),
        };
        let subkey = derive_epoch_subkey(&self.master_key, AAD_LIVE_PAGE, key_epoch);
        let aad = build_aad(AAD_LIVE_PAGE, &buf[0..28]);
        let pt = match AeadCipher::new(self.cipher).open(
            &subkey,
            &nonce,
            &aad,
            &buf[PAGE_HDR_LEN..PAGE_FRAME_LEN],
        ) {
            Ok(v) if v.len() == REDB_PAGE_SIZE => Zeroizing::new(v),
            Ok(_) => return Ok(SlotProbe::Corrupt("unexpected decrypted page size".into())),
            Err(e) => return Ok(SlotProbe::Corrupt(e.to_string())),
        };
        let mut arr = Zeroizing::new([0u8; REDB_PAGE_SIZE]);
        arr.copy_from_slice(&pt);
        Ok(SlotProbe::Valid {
            key_epoch,
            write_seq,
            plaintext: arr,
        })
    }

    fn read_page_locked(
        &self,
        st: &mut EncryptedRedbState,
        page_id: u64,
    ) -> std::io::Result<Zeroizing<[u8; REDB_PAGE_SIZE]>> {
        if let Some(meta) = st.pages.get(&page_id) {
            match self.probe_single_slot(page_id, meta.latest_is_b)? {
                SlotProbe::Valid { plaintext, .. } => return Ok(plaintext),
                SlotProbe::Empty => return Ok(Zeroizing::new([0u8; REDB_PAGE_SIZE])),
                SlotProbe::Corrupt(msg) => {
                    emit_audit(
                        self.audit.as_ref(),
                        AuditAction::DecryptionError,
                        AuditOutcome::Failed,
                        Some(self.pool_id),
                        format!("redb page {page_id} verification failed: {msg}"),
                    );
                    return Err(std::io::Error::new(ErrorKind::InvalidData, msg));
                }
            }
        }

        let probe_a = self.probe_single_slot(page_id, false)?;
        let probe_b = self.probe_single_slot(page_id, true)?;
        match (probe_a, probe_b) {
            (
                SlotProbe::Valid {
                    key_epoch: ea,
                    write_seq: sa,
                    plaintext: pta,
                },
                SlotProbe::Valid {
                    key_epoch: eb,
                    write_seq: sb,
                    plaintext: ptb,
                },
            ) => {
                let pick_b = (eb, sb) > (ea, sa);
                st.pages.insert(
                    page_id,
                    PageSlotMeta {
                        latest_is_b: pick_b,
                        durable_is_b: Some(pick_b),
                    },
                );
                Ok(if pick_b { ptb } else { pta })
            }
            (SlotProbe::Valid { plaintext, .. }, _) => {
                st.pages.insert(
                    page_id,
                    PageSlotMeta {
                        latest_is_b: false,
                        durable_is_b: Some(false),
                    },
                );
                Ok(plaintext)
            }
            (_, SlotProbe::Valid { plaintext, .. }) => {
                st.pages.insert(
                    page_id,
                    PageSlotMeta {
                        latest_is_b: true,
                        durable_is_b: Some(true),
                    },
                );
                Ok(plaintext)
            }
            (SlotProbe::Empty, SlotProbe::Empty) => Ok(Zeroizing::new([0u8; REDB_PAGE_SIZE])),
            (SlotProbe::Corrupt(m), _) | (_, SlotProbe::Corrupt(m)) => {
                emit_audit(
                    self.audit.as_ref(),
                    AuditAction::DecryptionError,
                    AuditOutcome::Failed,
                    Some(self.pool_id),
                    format!("redb page {page_id} verification failed: {m}"),
                );
                Err(std::io::Error::new(ErrorKind::InvalidData, m))
            }
        }
    }

    fn persist_key_slots(&self) -> FsResult<()> {
        let mut st = self.state.lock();
        let old_crypto_off = st.active_crypto_off;
        let next_crypto_off = if old_crypto_off == REDB_CRYPTO_0_OFF {
            REDB_CRYPTO_1_OFF
        } else {
            REDB_CRYPTO_0_OFF
        };
        let bytes = serde_json::to_vec(&st.key_slots).map_err(|e| FsError::Io(e.to_string()))?;
        if bytes.len() as u64 > REDB_CRYPTO_MAX_LEN {
            return Err(FsError::NoSpace);
        }
        let crc = crc32fast::hash(&bytes);
        self.device.write_at(
            FILE_IMAGE,
            next_crypto_off,
            &bytes,
            ReserveClass::MetadataReserve,
        )?;
        self.device.sync_data(FILE_IMAGE)?;

        st.active_crypto_off = next_crypto_off;
        st.key_slots_len = bytes.len() as u64;
        st.key_slots_crc32c = crc;
        self.write_sb_locked(&mut st)
            .map_err(|e| FsError::Io(e.to_string()))?;
        self.device.sync_data(FILE_IMAGE)?;
        st.durable_sb_is_1 = st.latest_sb_is_1;

        if old_crypto_off != next_crypto_off {
            let zeros = vec![0u8; 4096];
            let _ = self.device.write_at(
                FILE_IMAGE,
                old_crypto_off,
                &zeros,
                ReserveClass::MetadataReserve,
            );
            let _ = self.device.sync_data(FILE_IMAGE);
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct EncryptedRedbBackend {
    shared: Arc<EncryptedRedbShared>,
}

impl StorageBackend for EncryptedRedbBackend {
    fn len(&self) -> std::result::Result<u64, std::io::Error> {
        Ok(self.shared.state.lock().logical_len)
    }

    fn read(&self, offset: u64, len: usize) -> std::result::Result<Vec<u8>, std::io::Error> {
        let mut st = self.shared.state.lock();
        if offset.saturating_add(len as u64) > st.logical_len {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "read past logical_len",
            ));
        }
        if len == 0 {
            return Ok(Vec::new());
        }
        let start_page = offset / REDB_PAGE_SIZE as u64;
        let end_page = (offset + len as u64 - 1) / REDB_PAGE_SIZE as u64;
        let mut out = vec![0u8; len];
        let mut out_pos = 0usize;

        for page_id in start_page..=end_page {
            let p_start = if page_id == start_page {
                (offset % REDB_PAGE_SIZE as u64) as usize
            } else {
                0
            };
            let p_end = if page_id == end_page {
                ((offset + len as u64 - 1) % REDB_PAGE_SIZE as u64) as usize + 1
            } else {
                REDB_PAGE_SIZE
            };
            let page_buf = self.shared.read_page_locked(&mut st, page_id)?;
            let slice_len = p_end - p_start;
            out[out_pos..out_pos + slice_len].copy_from_slice(&page_buf[p_start..p_end]);
            out_pos += slice_len;
        }
        Ok(out)
    }

    fn set_len(&self, len: u64) -> std::result::Result<(), std::io::Error> {
        let mut st = self.shared.state.lock();
        let old_len = st.logical_len;
        if len < old_len {
            let keep_pages = (len + REDB_PAGE_SIZE as u64 - 1) / REDB_PAGE_SIZE as u64;
            st.pages.retain(|&p, _| p < keep_pages);
        }
        st.logical_len = len;
        if len != old_len {
            st.sb_dirty = true;
            self.shared.write_sb_locked(&mut st)?;
        }
        Ok(())
    }

    fn sync_data(&self, _eventual: bool) -> std::result::Result<(), std::io::Error> {
        let mut st = self.shared.state.lock();
        if st.sb_dirty
            || st.logical_len != st.durable_logical_len
            || st.latest_sb_is_1 != st.durable_sb_is_1
        {
            self.shared.write_sb_locked(&mut st)?;
        }
        self.shared
            .device
            .sync_data(FILE_IMAGE)
            .map_err(map_fs_err_io)?;
        st.durable_sb_is_1 = st.latest_sb_is_1;
        st.durable_logical_len = st.logical_len;
        for meta in st.pages.values_mut() {
            meta.durable_is_b = Some(meta.latest_is_b);
        }
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> std::result::Result<(), std::io::Error> {
        if data.is_empty() {
            return Ok(());
        }
        let mut st = self.shared.state.lock();
        let end_off = offset + data.len() as u64;
        if end_off > st.logical_len {
            st.logical_len = end_off;
            st.sb_dirty = true;
        }

        let start_page = offset / REDB_PAGE_SIZE as u64;
        let end_page = (end_off - 1) / REDB_PAGE_SIZE as u64;
        let mut in_pos = 0usize;

        for page_id in start_page..=end_page {
            let p_start = if page_id == start_page {
                (offset % REDB_PAGE_SIZE as u64) as usize
            } else {
                0
            };
            let p_end = if page_id == end_page {
                ((end_off - 1) % REDB_PAGE_SIZE as u64) as usize + 1
            } else {
                REDB_PAGE_SIZE
            };
            let chunk_len = p_end - p_start;

            let mut page_buf = if chunk_len < REDB_PAGE_SIZE {
                self.shared.read_page_locked(&mut st, page_id)?
            } else {
                if !st.pages.contains_key(&page_id) {
                    // Probe existing durable slot so full-page overwrite after reopen never clobbers it
                    let _ = self.shared.read_page_locked(&mut st, page_id);
                }
                Zeroizing::new([0u8; REDB_PAGE_SIZE])
            };
            page_buf[p_start..p_end].copy_from_slice(&data[in_pos..in_pos + chunk_len]);
            in_pos += chunk_len;

            let target_is_b = match st.pages.get(&page_id) {
                Some(meta) => match meta.durable_is_b {
                    Some(dur_b) => !dur_b,
                    None => !meta.latest_is_b,
                },
                None => false,
            };

            let write_seq = st.nonce_alloc.next_seq();
            let key_epoch = st.nonce_alloc.key_epoch();
            let nonce = st
                .nonce_alloc
                .next_nonce(AAD_LIVE_PAGE, page_id)
                .map_err(map_fs_err_io)?;
            let subkey = derive_epoch_subkey(&self.shared.master_key, AAD_LIVE_PAGE, key_epoch);

            let mut frame = vec![0u8; PAGE_FRAME_LEN];
            frame[0..4].copy_from_slice(&PAGE_HDR_MAGIC.to_le_bytes());
            frame[4..12].copy_from_slice(&page_id.to_le_bytes());
            frame[12..20].copy_from_slice(&key_epoch.to_le_bytes());
            frame[20..28].copy_from_slice(&write_seq.to_le_bytes());
            let hdr_crc = crc32fast::hash(&frame[0..28]);
            frame[28..32].copy_from_slice(&hdr_crc.to_le_bytes());

            let aad = build_aad(AAD_LIVE_PAGE, &frame[0..28]);
            let ct = AeadCipher::new(self.shared.cipher)
                .seal(&subkey, &nonce, &aad, page_buf.as_ref())
                .map_err(map_fs_err_io)?;
            frame[PAGE_HDR_LEN..PAGE_FRAME_LEN].copy_from_slice(&ct);

            let slot_off = page_slot_offset(page_id, target_is_b);
            self.shared
                .device
                .write_at(FILE_IMAGE, slot_off, &frame, ReserveClass::MetadataReserve)
                .map_err(map_fs_err_io)?;

            let entry = st.pages.entry(page_id).or_insert(PageSlotMeta {
                latest_is_b: target_is_b,
                durable_is_b: None,
            });
            entry.latest_is_b = target_is_b;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RedbBranchSer {
    meta: BranchMeta,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RedbCommitSer {
    node: CommitNode,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RedbSnapshotPayload {
    pool_id: PoolId,
    next_id: u64,
    durable_rev: u64,
    feed_seq: u64,
    next_blob_id: u64,
    used_blob_bytes: u64,
    inline_threshold: usize,
    volumes: Vec<(VolumeId, CommitId)>,
    branches: Vec<RedbBranchSer>,
    commits: Vec<RedbCommitSer>,
    snapshots: Vec<SnapshotMeta>,
    sync_anchors: Vec<SyncAnchor>,
    objects: Vec<ObjectRecord>,
    feeds: Vec<(BranchId, BranchFeedState)>,
    op_cache: Vec<(OperationId, ([u8; 32], CommitOutcome))>,
    #[serde(default)]
    merge_sessions: Vec<StagedMergeSession>,
}

struct RedbInner {
    state: MetadataCoreState,
    used_blob_bytes: u64,
}

/// `ST-005` `redb` Single-File Live Image (`work.img`) enforcing strict `1 KiB` default / `16 KiB` hard ceiling
/// inline threshold and `Shared Transaction Domain` (ADR-0009, ADR-0012).
pub struct RedbSingleFileStore {
    db: Database,
    inner: Mutex<RedbInner>,
    durability: DurabilityMode,
    inline_threshold: usize,
    reserves: PoolReservesConfig,
    next_blob_id: AtomicU64,
    crypto: Option<Arc<EncryptedRedbShared>>,
    encrypted: bool,
    supports_keychain: bool,
    _lock: Option<PoolLock>,
}

impl RedbSingleFileStore {
    pub fn open_file(
        path: &Path,
        pool_id: PoolId,
        inline_threshold: Option<usize>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
    ) -> FsResult<Self> {
        let threshold = inline_threshold.unwrap_or(INLINE_THRESHOLD_DEFAULT);
        if threshold > INLINE_THRESHOLD_MAX {
            return Err(FsError::InvalidArgument(format!(
                "redb ST-005 inline_threshold {} exceeds hard ceiling {} (ADR-0009)",
                threshold, INLINE_THRESHOLD_MAX
            )));
        }

        let lock_path = path.with_extension("redb.lock");
        let lock = PoolLock::acquire(&lock_path)?;

        if path.exists() {
            let mut f = File::open(path).map_err(|e| FsError::Io(e.to_string()))?;
            let mut hdr_buf = [0u8; 40];
            if f.read_exact(&mut hdr_buf).is_ok() {
                if let Ok(hdr) = FormatHeader::decode(&hdr_buf) {
                    if hdr.magic == MAGIC_REDB
                        && (hdr.incompat_features & FEATURE_LIVE_FULL_ENCRYPTION) != 0
                    {
                        return Err(FsError::IncompatibleFormat(
                            "encrypted RedbSingleFileStore requires open_file_encrypted".into(),
                        ));
                    }
                }
            }
        }

        let existed = path.exists();
        let db = Database::create(path).map_err(|e| FsError::Io(e.to_string()))?;

        if !existed {
            let state = MetadataCoreState::new(pool_id);
            let mut tx = db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
            if durability == DurabilityMode::Durable {
                tx.set_durability(redb::Durability::Immediate);
            } else {
                tx.set_durability(redb::Durability::None);
            }
            {
                let mut htab = tx
                    .open_table(HEADER_TABLE)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                let hdr = FormatHeader::new(MAGIC_REDB, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
                htab.insert("fmt", hdr.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(BLOB_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
            }
            let inner = RedbInner {
                state,
                used_blob_bytes: 0,
            };
            let payload = Self::build_payload(&inner, 1, threshold);
            let bytes = Zeroizing::new(
                serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?,
            );
            {
                let mut stab = tx
                    .open_table(STATE_TABLE)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                stab.insert("state", bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
            tx.commit().map_err(|e| FsError::Io(e.to_string()))?;

            return Ok(Self {
                db,
                inner: Mutex::new(inner),
                durability,
                inline_threshold: threshold,
                reserves,
                next_blob_id: AtomicU64::new(1),
                crypto: None,
                encrypted: false,
                supports_keychain: false,
                _lock: Some(lock),
            });
        }

        let rx = db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let htab = rx
            .open_table(HEADER_TABLE)
            .map_err(|e| FsError::IncompatibleFormat(e.to_string()))?;
        let hraw = htab
            .get("fmt")
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or_else(|| FsError::IncompatibleFormat("missing FMT-001 header".into()))?;
        let hdr = FormatHeader::decode(hraw.value())?;
        hdr.validate(MAGIC_REDB, CURRENT_FORMAT_VERSION, 0)?;

        let stab = rx
            .open_table(STATE_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let sraw = stab
            .get("state")
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        let payload: RedbSnapshotPayload =
            serde_json::from_slice(sraw.value()).map_err(|e| FsError::Io(e.to_string()))?;
        if payload.inline_threshold > INLINE_THRESHOLD_MAX {
            return Err(FsError::InvalidArgument(
                "persisted redb ST-005 inline_threshold exceeds 16 KiB ceiling".into(),
            ));
        }

        let next_blob = AtomicU64::new(payload.next_blob_id.max(1));
        let used_blob_bytes = payload.used_blob_bytes;
        let saved_thresh = payload.inline_threshold;
        let state = Self::hydrate_payload(payload);

        Ok(Self {
            db,
            inner: Mutex::new(RedbInner {
                state,
                used_blob_bytes,
            }),
            durability,
            inline_threshold: inline_threshold.unwrap_or(saved_thresh),
            reserves,
            next_blob_id: next_blob,
            crypto: None,
            encrypted: false,
            supports_keychain: false,
            _lock: Some(lock),
        })
    }

    pub fn open_file_encrypted(
        path: &Path,
        pool_id: PoolId,
        inline_threshold: Option<usize>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        crypto: LiveImageCryptoConfig,
    ) -> FsResult<Self> {
        validate_live_crypto_policy(&crypto)?;
        if crypto.policy.scope == EncryptionScope::None {
            return Self::open_file(path, pool_id, inline_threshold, durability, reserves);
        }
        let threshold = inline_threshold.unwrap_or(INLINE_THRESHOLD_DEFAULT);
        if threshold > INLINE_THRESHOLD_MAX {
            return Err(FsError::InvalidArgument(format!(
                "redb ST-005 inline_threshold {} exceeds hard ceiling {} (ADR-0009)",
                threshold, INLINE_THRESHOLD_MAX
            )));
        }
        let lock_path = path.with_extension("redb.lock");
        let lock = PoolLock::acquire(&lock_path)?;
        let dev = Arc::new(SingleFileDevice::open(path)?);
        Self::open_encrypted_internal(
            pool_id,
            dev,
            inline_threshold,
            durability,
            reserves,
            Some(lock),
            crypto,
        )
    }

    pub fn open_with_device_encrypted(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        inline_threshold: Option<usize>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        crypto: LiveImageCryptoConfig,
    ) -> FsResult<Self> {
        validate_live_crypto_policy(&crypto)?;
        if crypto.policy.scope != EncryptionScope::FullEncryption {
            return Err(FsError::CapabilityUnsupported(
                "open_with_device_encrypted requires FullEncryption".into(),
            ));
        }
        Self::open_encrypted_internal(
            pool_id,
            device,
            inline_threshold,
            durability,
            reserves,
            None,
            crypto,
        )
    }

    fn open_encrypted_internal(
        pool_id: PoolId,
        device: Arc<dyn DurabilityDevice>,
        inline_threshold: Option<usize>,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        lock: Option<PoolLock>,
        crypto: LiveImageCryptoConfig,
    ) -> FsResult<Self> {
        let threshold = inline_threshold.unwrap_or(INLINE_THRESHOLD_DEFAULT);
        if threshold > INLINE_THRESHOLD_MAX {
            return Err(FsError::InvalidArgument(format!(
                "redb ST-005 inline_threshold {} exceeds hard ceiling {} (ADR-0009)",
                threshold, INLINE_THRESHOLD_MAX
            )));
        }
        let has_keychain = crypto
            .key_providers
            .iter()
            .any(|p| p.kind() == KeySlotKind::OsKeychain && p.is_available());

        let len = device.file_len(FILE_IMAGE).unwrap_or(0);
        if len == 0 {
            let (master_key, key_slots) = create_initial_key_material(&crypto, pool_id, 1)?;
            let mut nonce_alloc = EpochNonceAllocator::new(crypto.policy.cipher, 1)?;
            if let Some(ref rec) = crypto.nonce_recorder {
                nonce_alloc = nonce_alloc.with_recorder(rec.clone());
            }

            let key_slots_bytes =
                serde_json::to_vec(&key_slots).map_err(|e| FsError::Io(e.to_string()))?;
            if key_slots_bytes.len() as u64 > REDB_CRYPTO_MAX_LEN {
                return Err(FsError::NoSpace);
            }
            let key_slots_crc32c = crc32fast::hash(&key_slots_bytes);
            device.write_at(
                FILE_IMAGE,
                REDB_CRYPTO_0_OFF,
                &key_slots_bytes,
                ReserveClass::MetadataReserve,
            )?;

            let sb = RedbCryptoSuperblock {
                slot_gen: 1,
                cipher: crypto.policy.cipher,
                key_epoch: 1,
                logical_len: 0,
                key_slots_offset: REDB_CRYPTO_0_OFF,
                key_slots_len: key_slots_bytes.len() as u64,
                key_slots_crc32c,
            };
            device.write_at(
                FILE_IMAGE,
                REDB_SB_0_OFF,
                &encode_redb_sb(&sb),
                ReserveClass::MetadataReserve,
            )?;
            device.sync_data(FILE_IMAGE)?;

            let shared = Arc::new(EncryptedRedbShared {
                device,
                cipher: crypto.policy.cipher,
                master_key,
                audit: crypto.audit.clone(),
                pool_id,
                state: Mutex::new(EncryptedRedbState {
                    logical_len: 0,
                    durable_logical_len: 0,
                    slot_gen: 1,
                    latest_sb_is_1: false,
                    durable_sb_is_1: false,
                    active_crypto_off: REDB_CRYPTO_0_OFF,
                    key_slots,
                    key_slots_len: key_slots_bytes.len() as u64,
                    key_slots_crc32c,
                    nonce_alloc,
                    pages: HashMap::new(),
                    sb_dirty: false,
                }),
            });

            let db = Database::builder()
                .create_with_backend(EncryptedRedbBackend {
                    shared: shared.clone(),
                })
                .map_err(|e| FsError::Io(e.to_string()))?;

            let state = MetadataCoreState::new(pool_id);
            let mut tx = db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
            tx.set_durability(redb::Durability::Immediate);
            {
                let mut htab = tx
                    .open_table(HEADER_TABLE)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                let hdr = FormatHeader::new(
                    MAGIC_REDB,
                    CURRENT_FORMAT_VERSION,
                    0,
                    FEATURE_LIVE_FULL_ENCRYPTION,
                    0,
                )
                .encode();
                htab.insert("fmt", hdr.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(BLOB_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
            }
            let inner = RedbInner {
                state,
                used_blob_bytes: 0,
            };
            let payload = Self::build_payload(&inner, 1, threshold);
            let bytes = Zeroizing::new(
                serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?,
            );
            {
                let mut stab = tx
                    .open_table(STATE_TABLE)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                stab.insert("state", bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
            tx.commit().map_err(|e| FsError::Io(e.to_string()))?;

            emit_audit(
                crypto.audit.as_ref(),
                AuditAction::KeyUnlock,
                AuditOutcome::Success,
                Some(pool_id),
                "initialized encrypted RedbSingleFileStore",
            );

            return Ok(Self {
                db,
                inner: Mutex::new(inner),
                durability,
                inline_threshold: threshold,
                reserves,
                next_blob_id: AtomicU64::new(1),
                crypto: Some(shared),
                encrypted: true,
                supports_keychain: has_keychain,
                _lock: lock,
            });
        }

        // Check for unencrypted redb magic before probing encrypted superblocks
        if let Ok(head) = device.read_at(FILE_IMAGE, 0, 4) {
            if head.as_slice() == b"redb" {
                return Err(FsError::IncompatibleFormat(
                    "existing RedbSingleFileStore is unencrypted; cannot open with FullEncryption"
                        .into(),
                ));
            }
        }

        let mut sb_candidates: Vec<(bool, RedbCryptoSuperblock)> = Vec::new();
        let mut last_err: Option<FsError> = None;
        for (is_1, sb_off) in [(false, REDB_SB_0_OFF), (true, REDB_SB_1_OFF)] {
            let raw = match device.read_at(FILE_IMAGE, sb_off, REDB_SB_LEN) {
                Ok(b) if b.len() >= REDB_SB_LEN => b,
                _ => continue,
            };
            match decode_redb_sb(&raw) {
                Ok(sb) => sb_candidates.push((is_1, sb)),
                Err(e) => last_err = Some(e),
            }
        }
        sb_candidates.sort_by(|a, b| b.1.slot_gen.cmp(&a.1.slot_gen));

        let mut recovered: Option<(bool, RedbCryptoSuperblock, KeySlotTable, MasterKey)> = None;
        for (is_1, sb) in sb_candidates {
            let slot_bytes = match device.read_at(
                FILE_IMAGE,
                sb.key_slots_offset,
                sb.key_slots_len as usize,
            ) {
                Ok(b) if b.len() == sb.key_slots_len as usize => b,
                _ => {
                    last_err = Some(FsError::CorruptionDetected(
                        "truncated key slot table in RedbSingleFileStore".into(),
                    ));
                    continue;
                }
            };
            if crc32fast::hash(&slot_bytes) != sb.key_slots_crc32c {
                last_err = Some(FsError::CorruptionDetected(
                    "redb key slot table crc mismatch".into(),
                ));
                continue;
            }
            let table: KeySlotTable = match serde_json::from_slice(&slot_bytes) {
                Ok(t) => t,
                Err(e) => {
                    last_err = Some(FsError::CorruptionDetected(format!(
                        "malformed redb key slot table: {e}"
                    )));
                    continue;
                }
            };
            match unlock_key_material(&crypto, Some(pool_id), &table) {
                Ok((_, mk)) => {
                    recovered = Some((is_1, sb, table, mk));
                    break;
                }
                Err(e) => {
                    // Authoritative CRC-verified KeySlotTable rejected credentials: fail closed!
                    return Err(e);
                }
            }
        }

        let (sb_is_1, sb, key_slots, master_key) = recovered.ok_or_else(|| {
            last_err.unwrap_or_else(|| {
                FsError::CorruptionDetected(
                    "no valid encrypted superblock in RedbSingleFileStore".into(),
                )
            })
        })?;

        // Atomic key_epoch bump & fsync BEFORE Database::create_with_backend or any new writes (INV-017)
        let new_epoch = sb.key_epoch.checked_add(1).ok_or_else(|| {
            FsError::KeyLocked("key_epoch overflowed u64::MAX".into())
        })?;
        let mut nonce_alloc = EpochNonceAllocator::new(sb.cipher, new_epoch)?;
        if let Some(ref rec) = crypto.nonce_recorder {
            nonce_alloc = nonce_alloc.with_recorder(rec.clone());
        }

        let bumped_is_1 = !sb_is_1;
        let bumped_sb_off = if bumped_is_1 {
            REDB_SB_1_OFF
        } else {
            REDB_SB_0_OFF
        };
        let bumped_gen = sb.slot_gen + 1;
        let bumped_sb = RedbCryptoSuperblock {
            slot_gen: bumped_gen,
            cipher: sb.cipher,
            key_epoch: new_epoch,
            logical_len: sb.logical_len,
            key_slots_offset: sb.key_slots_offset,
            key_slots_len: sb.key_slots_len,
            key_slots_crc32c: sb.key_slots_crc32c,
        };
        device.write_at(
            FILE_IMAGE,
            bumped_sb_off,
            &encode_redb_sb(&bumped_sb),
            ReserveClass::MetadataReserve,
        )?;
        device.sync_data(FILE_IMAGE)?;

        let shared = Arc::new(EncryptedRedbShared {
            device,
            cipher: sb.cipher,
            master_key,
            audit: crypto.audit.clone(),
            pool_id,
            state: Mutex::new(EncryptedRedbState {
                logical_len: sb.logical_len,
                durable_logical_len: sb.logical_len,
                slot_gen: bumped_gen,
                latest_sb_is_1: bumped_is_1,
                durable_sb_is_1: bumped_is_1,
                active_crypto_off: sb.key_slots_offset,
                key_slots,
                key_slots_len: sb.key_slots_len,
                key_slots_crc32c: sb.key_slots_crc32c,
                nonce_alloc,
                pages: HashMap::new(),
                sb_dirty: false,
            }),
        });

        let db = Database::builder()
            .create_with_backend(EncryptedRedbBackend {
                shared: shared.clone(),
            })
            .map_err(|e| FsError::DecryptionFailed(format!("encrypted redb open failed: {e}")))?;

        let rx = db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let htab = rx
            .open_table(HEADER_TABLE)
            .map_err(|e| FsError::IncompatibleFormat(e.to_string()))?;
        let hraw = htab
            .get("fmt")
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or_else(|| FsError::IncompatibleFormat("missing FMT-001 header".into()))?;
        let hdr = FormatHeader::decode(hraw.value())?;
        hdr.validate(MAGIC_REDB, CURRENT_FORMAT_VERSION, FEATURE_LIVE_FULL_ENCRYPTION)?;

        let stab = rx
            .open_table(STATE_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let sraw = stab
            .get("state")
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        let payload: RedbSnapshotPayload =
            serde_json::from_slice(sraw.value()).map_err(|e| FsError::Io(e.to_string()))?;
        if payload.inline_threshold > INLINE_THRESHOLD_MAX {
            return Err(FsError::InvalidArgument(
                "persisted redb ST-005 inline_threshold exceeds 16 KiB ceiling".into(),
            ));
        }

        let next_blob = AtomicU64::new(payload.next_blob_id.max(1));
        let used_blob_bytes = payload.used_blob_bytes;
        let saved_thresh = payload.inline_threshold;
        let state = Self::hydrate_payload(payload);

        Ok(Self {
            db,
            inner: Mutex::new(RedbInner {
                state,
                used_blob_bytes,
            }),
            durability,
            inline_threshold: inline_threshold.unwrap_or(saved_thresh),
            reserves,
            next_blob_id: next_blob,
            crypto: Some(shared),
            encrypted: true,
            supports_keychain: has_keychain,
            _lock: lock,
        })
    }

    pub fn is_encrypted(&self) -> bool {
        self.encrypted
    }

    pub fn key_epoch(&self) -> Option<u64> {
        self.crypto
            .as_ref()
            .map(|c| c.state.lock().nonce_alloc.key_epoch())
    }

    pub fn add_key_slot(
        &self,
        provider: &dyn KeyProvider,
        label: impl Into<String>,
    ) -> FsResult<KeySlotMeta> {
        let shared = self.crypto.as_ref().ok_or_else(|| {
            FsError::CapabilityUnsupported("RedbSingleFileStore is not encrypted".into())
        })?;
        let meta = {
            let mut st = shared.state.lock();
            let epoch = st.nonce_alloc.key_epoch();
            let mk = shared.master_key.clone();
            st.key_slots
                .add_slot(provider, label, epoch, &mk, now_unix_ns())?
        };
        shared.persist_key_slots()?;
        emit_audit(
            shared.audit.as_ref(),
            AuditAction::KeyRotate,
            AuditOutcome::Success,
            Some(shared.pool_id),
            format!("added key slot {}", meta.slot_id),
        );
        Ok(meta)
    }

    pub fn revoke_key_slot(&self, slot_id: KeySlotId) -> FsResult<()> {
        let shared = self.crypto.as_ref().ok_or_else(|| {
            FsError::CapabilityUnsupported("RedbSingleFileStore is not encrypted".into())
        })?;
        {
            let mut st = shared.state.lock();
            if st.key_slots.active_slots().len() <= 1
                && st.key_slots.get(slot_id).is_some_and(|s| !s.revoked)
            {
                return Err(FsError::InvalidArgument(
                    "cannot revoke the last active key slot".into(),
                ));
            }
            st.key_slots.revoke_slot(slot_id)?;
        }
        shared.persist_key_slots()?;
        emit_audit(
            shared.audit.as_ref(),
            AuditAction::KeyRevoke,
            AuditOutcome::Success,
            Some(shared.pool_id),
            format!("revoked key slot {slot_id}"),
        );
        Ok(())
    }

    pub fn rotate_key_slot(
        &self,
        old_slot_id: KeySlotId,
        new_provider: &dyn KeyProvider,
        new_label: impl Into<String>,
    ) -> FsResult<KeySlotMeta> {
        let shared = self.crypto.as_ref().ok_or_else(|| {
            FsError::CapabilityUnsupported("RedbSingleFileStore is not encrypted".into())
        })?;
        let meta = {
            let mut st = shared.state.lock();
            let epoch = st.nonce_alloc.key_epoch();
            let mk = shared.master_key.clone();
            st.key_slots.rotate_slot(
                old_slot_id,
                new_provider,
                new_label,
                epoch,
                &mk,
                now_unix_ns(),
            )?
        };
        shared.persist_key_slots()?;
        emit_audit(
            shared.audit.as_ref(),
            AuditAction::KeyRotate,
            AuditOutcome::Success,
            Some(shared.pool_id),
            format!("rotated key slot {old_slot_id} -> {}", meta.slot_id),
        );
        Ok(meta)
    }

    pub fn inline_threshold(&self) -> usize {
        self.inline_threshold
    }

    fn hydrate_payload(p: RedbSnapshotPayload) -> MetadataCoreState {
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
        inner: &RedbInner,
        next_blob_id: u64,
        inline_threshold: usize,
    ) -> RedbSnapshotPayload {
        let s = &inner.state;
        let branches = s
            .branches
            .values()
            .map(|b| {
                let mut inodes = Vec::new();
                b.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                let mut dentries = Vec::new();
                b.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                RedbBranchSer {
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
                RedbCommitSer {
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
        RedbSnapshotPayload {
            pool_id: s.pool_id,
            next_id: s.next_id,
            durable_rev: s.durable_rev,
            feed_seq: s.feed_seq,
            next_blob_id,
            used_blob_bytes: inner.used_blob_bytes,
            inline_threshold,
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

    fn persist_state(&self, inner: &RedbInner, durable: bool) -> FsResult<()> {
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        if durable && self.durability != DurabilityMode::Volatile {
            tx.set_durability(redb::Durability::Immediate);
        } else {
            tx.set_durability(redb::Durability::None);
        }
        let payload = Self::build_payload(
            inner,
            self.next_blob_id.load(Ordering::Relaxed),
            self.inline_threshold,
        );
        let bytes = Zeroizing::new(
            serde_json::to_vec(&payload).map_err(|e| FsError::Io(e.to_string()))?,
        );
        {
            let mut stab = tx
                .open_table(STATE_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            stab.insert("state", bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))
    }
}

impl MetadataStore for RedbSingleFileStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: true,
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
        self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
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
            self.persist_state(&g, true)?;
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
        let rev = g.state.mark_all_durable();
        self.persist_state(&g, true)?;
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
        self.persist_state(&g, durable)?;
        Ok(snap)
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .snapshots
            .remove(&snap)
            .ok_or(FsError::NotFound)?;
        self.persist_state(&g, false)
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
        self.persist_state(&g, false)?;
        Ok(meta)
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.branches.remove(&branch).ok_or(FsError::NotFound)?;
        g.state.feeds.remove(&branch);
        self.persist_state(&g, false)
    }

    fn rollback_branch(
        &self,
        branch: BranchId,
        target_commit: CommitId,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let mut g = self.inner.lock();
        let meta = g.state.rollback_branch(branch, target_commit)?;
        self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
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
        self.persist_state(&g, false)?;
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
        self.persist_state(&g, false)
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state
            .sync_anchors
            .remove(&anchor_id)
            .ok_or(FsError::NotFound)?;
        self.persist_state(&g, false)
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
        self.persist_state(&g, false)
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
        self.persist_state(&g, false)?;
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
        self.persist_state(&g, true)?;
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
        self.persist_state(&g, true)?;
        Ok(snap)
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        let mut g = self.inner.lock();
        Ok(g.state.alloc_id(count))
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
        self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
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
        self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
        Ok(node)
    }

    fn put_merge_session(&self, session: StagedMergeSession) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.state.put_merge_session(session);
        self.persist_state(&g, self.durability == DurabilityMode::Durable)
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
            self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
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
            self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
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
        self.persist_state(&g, self.durability == DurabilityMode::Durable)?;
        Ok(meta)
    }
}

impl BlobStore for RedbSingleFileStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: true,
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
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        tx.set_durability(redb::Durability::None);
        {
            let mut btab = tx
                .open_table(BLOB_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            btab.insert(blob_id.0, data)
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        g.used_blob_bytes = projected;
        Ok(PhysicalLocation {
            segment_id: 0,
            offset: blob_id.0,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc32fast::hash(data),
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        if self.durability != DurabilityMode::Volatile {
            let g = self.inner.lock();
            self.persist_state(&g, true)?;
        }
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let btab = rx
            .open_table(BLOB_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = btab
            .get(location.offset)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        let data = raw.value();
        if crc32fast::hash(data) != location.crc32c {
            return Err(FsError::CorruptionDetected("redb ST-005 blob crc mismatch".into()));
        }
        Ok(Bytes::copy_from_slice(data))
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
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let btab = rx
            .open_table(BLOB_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = btab
            .get(location.offset)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        let data = raw.value();
        let start = offset as usize;
        if start >= data.len() {
            return Ok(Bytes::new());
        }
        let end = (start + len).min(data.len());
        Ok(Bytes::copy_from_slice(&data[start..end]))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let _ = self.read_blob(location)?;
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let mut g = self.inner.lock();
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        tx.set_durability(redb::Durability::None);
        {
            let mut btab = tx
                .open_table(BLOB_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            btab.remove(location.offset)
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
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
