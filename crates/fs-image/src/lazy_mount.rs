use bytes::Bytes;
use fs_core::{
    AuditAction, AuditOutcome, Dentry, FrozenLower, FsError, FsResult, InodeId, LowerNodeMeta,
    LowerOrigin, MAGIC_PFS_FOOTER, NodeKind, ROOT_INODE_ID, SharedAuditSink, SharedKeyProvider,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::crypto::{
    PfsBlockCrypto, PfsCryptoBootstrap, decrypt_pfs_manifest, decrypt_pfs_metadata, emit_pfs_audit,
    redacted_encrypted_manifest, unlock_pfs_master_key,
};
use crate::format::{
    PFS_BLOCK_SIZE, PFS_ENCRYPTED_BLOCK_STRIDE, PFS_FOOTER_SIZE, PFS_HEADER_SIZE,
    PfsCompressedBlockEntry, PfsEntry, PfsEntryKind, PfsExtentSlice, PfsFooter, PfsHeader,
    PfsManifest, PfsMetadata, PfsTree, decompress_pfs_block, validate_pfs_metadata,
};
use crate::merkle::MerkleTree;
use crate::source::{DiskBlockCache, LocalFileSource, PfsByteSource, RangeReadStats};

pub const DEFAULT_LAZY_CACHE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LazyMountTelemetry {
    pub data_bytes_read: u64,
    pub block_verifications: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

#[derive(Debug, Clone)]
struct IndexedNode {
    meta: LowerNodeMeta,
    extents: Vec<PfsExtentSlice>,
    children: BTreeMap<String, InodeId>,
    xattrs: BTreeMap<String, Vec<u8>>,
}

struct BlockCache {
    max_bytes: usize,
    cached_bytes: usize,
    order: VecDeque<usize>,
    blocks: HashMap<usize, Bytes>,
}

impl BlockCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            cached_bytes: 0,
            order: VecDeque::new(),
            blocks: HashMap::new(),
        }
    }

    fn get(&mut self, blk_idx: usize) -> Option<Bytes> {
        let val = self.blocks.get(&blk_idx)?.clone();
        if let Some(pos) = self.order.iter().position(|&id| id == blk_idx) {
            self.order.remove(pos);
            self.order.push_back(blk_idx);
        }
        Some(val)
    }

    fn insert(&mut self, blk_idx: usize, data: Bytes) {
        if self.max_bytes == 0 || data.len() > self.max_bytes {
            return;
        }
        if let Some(existing) = self.blocks.get_mut(&blk_idx) {
            self.cached_bytes = self.cached_bytes.saturating_sub(existing.len());
            self.cached_bytes += data.len();
            *existing = data;
            if let Some(pos) = self.order.iter().position(|&id| id == blk_idx) {
                self.order.remove(pos);
            }
            self.order.push_back(blk_idx);
        } else {
            self.cached_bytes += data.len();
            self.blocks.insert(blk_idx, data);
            self.order.push_back(blk_idx);
        }
        while self.cached_bytes > self.max_bytes {
            let Some(evict_idx) = self.order.pop_front() else {
                break;
            };
            if let Some(evicted) = self.blocks.remove(&evict_idx) {
                self.cached_bytes = self.cached_bytes.saturating_sub(evicted.len());
            }
        }
    }

    fn clear(&mut self) {
        self.blocks.clear();
        self.order.clear();
        self.cached_bytes = 0;
    }
}

/// Read-only `FrozenLower` backed by a `.pfs` v1 portable image (`ADR-0006`, `ADR-0013`, `INV-026`, `INV-031`).
/// Opens ONLY header, footer, manifest, metadata, and Merkle index at mount time (`data_bytes_read == 0`),
/// verifying touched `64 KiB` blocks on demand in $O(\log N)$ against `header.root_hash`
/// (and AEAD-decrypting per block when `FEATURE_P1_ENCRYPTED` is enabled).
pub struct PortableImageLower {
    source: Arc<dyn PfsByteSource>,
    disk_cache: Option<Arc<DiskBlockCache>>,
    header: PfsHeader,
    manifest: PfsManifest,
    selected_tree: PfsTree,
    merkle: MerkleTree,
    block_crypto: Option<PfsBlockCrypto>,
    audit: Option<SharedAuditSink>,
    image_digest: [u8; 32],
    origin: LowerOrigin,
    nodes: HashMap<InodeId, IndexedNode>,
    cache: Mutex<BlockCache>,
    data_bytes_read: AtomicU64,
    block_verifications: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
}

impl Drop for PortableImageLower {
    fn drop(&mut self) {
        self.cache.lock().clear();
    }
}

impl PortableImageLower {
    pub fn open(pfs_path: &Path, selector: ImageViewSelector) -> FsResult<Self> {
        Self::open_with_keys(pfs_path, selector, DEFAULT_LAZY_CACHE_BYTES, &[], None)
    }

    pub fn open_with_cache_bytes(
        pfs_path: &Path,
        selector: ImageViewSelector,
        max_cache_bytes: usize,
    ) -> FsResult<Self> {
        Self::open_with_keys(pfs_path, selector, max_cache_bytes, &[], None)
    }

    pub fn open_encrypted(
        pfs_path: &Path,
        selector: ImageViewSelector,
        key_providers: Vec<SharedKeyProvider>,
        audit: Option<SharedAuditSink>,
    ) -> FsResult<Self> {
        Self::open_with_keys(
            pfs_path,
            selector,
            DEFAULT_LAZY_CACHE_BYTES,
            &key_providers,
            audit,
        )
    }

    pub fn open_with_keys(
        pfs_path: &Path,
        selector: ImageViewSelector,
        max_cache_bytes: usize,
        key_providers: &[SharedKeyProvider],
        audit: Option<SharedAuditSink>,
    ) -> FsResult<Self> {
        let source: Arc<dyn PfsByteSource> = Arc::new(LocalFileSource::open(pfs_path)?);
        Self::open_source(
            source,
            selector,
            max_cache_bytes,
            None,
            key_providers,
            audit,
        )
    }

    /// Lazily mounts any `.pfs` image (`LocalFileSource`, `HttpRangeSource`, `OpenDalRangeSource`)
    /// with `data_bytes_read == 0` at mount time (`IMG-014`, `INV-026`, `INV-031`).
    pub fn open_source(
        source: Arc<dyn PfsByteSource>,
        selector: ImageViewSelector,
        max_cache_bytes: usize,
        disk_cache: Option<Arc<DiskBlockCache>>,
        key_providers: &[SharedKeyProvider],
        audit: Option<SharedAuditSink>,
    ) -> FsResult<Self> {
        let env = open_and_validate_envelope_from_source(
            source,
            key_providers,
            audit.as_ref(),
            false,
            "pfs-lazy-mount",
        )?;
        let source = env.source;
        let header = env.header;
        let manifest = env.manifest;
        let metadata = env.metadata;
        let merkle = env.merkle;
        let block_crypto = env.block_crypto;

        let selected_tree = resolve_selected_tree(&metadata, &selector)?;
        let nodes = build_inode_index(&selected_tree, manifest.created_ns)?;

        let mut digest_hasher = blake3::Hasher::new();
        digest_hasher.update(&header.root_hash);
        digest_hasher.update(&header.metadata_hash);
        digest_hasher.update(&selected_tree.tree_id.to_le_bytes());
        let image_digest = *digest_hasher.finalize().as_bytes();

        Ok(Self {
            source,
            disk_cache,
            header,
            manifest,
            selected_tree,
            merkle,
            block_crypto,
            audit,
            image_digest,
            origin: LowerOrigin::PortableImage { image_digest },
            nodes,
            cache: Mutex::new(BlockCache::new(max_cache_bytes)),
            data_bytes_read: AtomicU64::new(0),
            block_verifications: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
        })
    }

    pub fn is_encrypted(&self) -> bool {
        self.header.is_encrypted()
    }

    pub fn is_compressed(&self) -> bool {
        self.header.is_compressed()
    }

    pub fn range_stats(&self) -> RangeReadStats {
        self.source.range_stats()
    }

    pub fn source_id(&self) -> String {
        self.source.source_id()
    }

    pub fn image_digest(&self) -> [u8; 32] {
        self.image_digest
    }

    pub fn header(&self) -> &PfsHeader {
        &self.header
    }

    pub fn manifest(&self) -> &PfsManifest {
        &self.manifest
    }

    pub fn selected_tree(&self) -> &PfsTree {
        &self.selected_tree
    }

    pub fn telemetry(&self) -> LazyMountTelemetry {
        LazyMountTelemetry {
            data_bytes_read: self.data_bytes_read.load(Ordering::Relaxed),
            block_verifications: self.block_verifications.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
        }
    }

    fn read_and_verify_block(&self, blk_idx: usize) -> FsResult<Bytes> {
        {
            let mut cache = self.cache.lock();
            if let Some(cached) = cache.get(blk_idx) {
                self.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(cached);
            }
        }
        self.cache_misses.fetch_add(1, Ordering::Relaxed);

        let comp_entry: Option<PfsCompressedBlockEntry> = if self.header.is_compressed() {
            let e = *self
                .manifest
                .compressed_blocks
                .get(blk_idx)
                .ok_or_else(|| {
                    FsError::CorruptionDetected(format!(
                        "missing compressed_blocks entry for block {blk_idx}"
                    ))
                })?;
            Some(e)
        } else {
            None
        };

        let (blk_off, read_len) = if let Some(entry) = comp_entry {
            let end = entry
                .offset_in_data
                .checked_add(entry.stored_len as u64)
                .ok_or_else(|| FsError::CorruptionDetected("compressed block overflow".into()))?;
            if end > self.header.data_len {
                return Err(FsError::CorruptionDetected(format!(
                    "compressed block {blk_idx} range {end} exceeds data_len {}",
                    self.header.data_len
                )));
            }
            (entry.offset_in_data, entry.stored_len as usize)
        } else {
            let block_stride = if self.block_crypto.is_some() {
                PFS_ENCRYPTED_BLOCK_STRIDE as u64
            } else {
                PFS_BLOCK_SIZE as u64
            };
            let blk_off = (blk_idx as u64)
                .checked_mul(block_stride)
                .ok_or_else(|| FsError::CorruptionDetected("block offset overflow".into()))?;
            if blk_off >= self.header.data_len {
                return Err(FsError::InvalidArgument(format!(
                    "block index {blk_idx} past data_len {}",
                    self.header.data_len
                )));
            }
            let read_len = block_stride.min(self.header.data_len - blk_off) as usize;
            (blk_off, read_len)
        };

        let abs_offset = self
            .header
            .data_offset
            .checked_add(blk_off)
            .ok_or_else(|| FsError::CorruptionDetected("data read offset overflow".into()))?;

        let (raw_buf, from_disk_cache) = match self
            .disk_cache
            .as_ref()
            .and_then(|dc| dc.get(&self.header.root_hash, blk_idx))
        {
            Some(cached) => (cached, true),
            None => {
                let fetched = self.source.read_exact_at(abs_offset, read_len)?;
                self.data_bytes_read
                    .fetch_add(read_len as u64, Ordering::Relaxed);
                (fetched, false)
            }
        };
        self.block_verifications.fetch_add(1, Ordering::Relaxed);

        let proof = self.merkle.proof_for_block(blk_idx)?;
        if let Err(e) = MerkleTree::verify_block(&raw_buf, &proof, &self.header.root_hash) {
            emit_pfs_audit(
                self.audit.as_ref(),
                AuditAction::IntegrityTamper,
                AuditOutcome::Failed,
                "pfs-lazy-mount",
                format!("merkle verification failed at block {blk_idx}: {e}"),
            );
            return Err(e);
        }

        if !from_disk_cache {
            if let Some(ref dc) = self.disk_cache {
                let _ = dc.put_verified(&self.header.root_hash, blk_idx, &raw_buf);
            }
        }

        let decrypted_buf = if let Some(ref crypto) = self.block_crypto {
            match crypto.decrypt_block(&self.header, blk_idx, &raw_buf) {
                Ok(pt) => pt,
                Err(e) => {
                    emit_pfs_audit(
                        self.audit.as_ref(),
                        AuditAction::DecryptionError,
                        AuditOutcome::Failed,
                        "pfs-lazy-mount",
                        format!("block {blk_idx} AEAD decryption failed: {e}"),
                    );
                    return Err(e);
                }
            }
        } else {
            raw_buf
        };

        let plain_buf = if let Some(mut entry) = comp_entry {
            entry.stored_len = decrypted_buf.len() as u32;
            decompress_pfs_block(&entry, &decrypted_buf)?
        } else {
            decrypted_buf
        };

        let bytes = Bytes::from(plain_buf);
        self.cache.lock().insert(blk_idx, bytes.clone());
        Ok(bytes)
    }
}

impl FrozenLower for PortableImageLower {
    fn origin(&self) -> &LowerOrigin {
        &self.origin
    }

    fn root_inode(&self) -> InodeId {
        ROOT_INODE_ID
    }

    fn stat(&self, lower_ino: InodeId) -> FsResult<LowerNodeMeta> {
        self.nodes
            .get(&lower_ino)
            .map(|n| n.meta.clone())
            .ok_or(FsError::NotFound)
    }

    fn lookup(&self, parent_ino: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        let dir = self.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
        if dir.meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok(dir.children.get(name).copied())
    }

    fn readdir(&self, parent_ino: InodeId) -> FsResult<Vec<Dentry>> {
        let dir = self.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
        if dir.meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok(dir
            .children
            .iter()
            .map(|(name, &inode_id)| Dentry {
                name: name.clone(),
                inode_id,
            })
            .collect())
    }

    fn read_range(&self, lower_ino: InodeId, offset: u64, len: usize) -> FsResult<Bytes> {
        let node = self.nodes.get(&lower_ino).ok_or(FsError::NotFound)?;
        if node.meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        if len == 0 || offset >= node.meta.size {
            return Ok(Bytes::new());
        }

        let avail = (node.meta.size - offset).min(len as u64) as usize;
        let req_start = offset;
        let req_end = offset + avail as u64;
        let mut out = vec![0u8; avail];

        for ext in &node.extents {
            if ext.len == 0 {
                continue;
            }
            let ext_log_start = ext.logical_offset;
            let ext_log_end = ext.logical_offset + ext.len;
            let ov_start = req_start.max(ext_log_start);
            let ov_end = req_end.min(ext_log_end);
            if ov_start >= ov_end {
                continue;
            }

            let delta_in_ext = ov_start - ext_log_start;
            let data_start = ext.data_offset + delta_in_ext;
            let copy_len = ov_end - ov_start;
            let data_end = data_start + copy_len;

            let start_blk = (data_start / PFS_BLOCK_SIZE as u64) as usize;
            let end_blk = ((data_end - 1) / PFS_BLOCK_SIZE as u64) as usize;

            for blk_idx in start_blk..=end_blk {
                let blk_bytes = self.read_and_verify_block(blk_idx)?;
                let blk_data_start = (blk_idx as u64) * (PFS_BLOCK_SIZE as u64);
                let blk_data_end = blk_data_start + blk_bytes.len() as u64;
                let seg_lo = data_start.max(blk_data_start);
                let seg_hi = data_end.min(blk_data_end);
                if seg_lo < seg_hi {
                    let in_blk_lo = (seg_lo - blk_data_start) as usize;
                    let in_blk_hi = (seg_hi - blk_data_start) as usize;
                    let out_lo = (ov_start + (seg_lo - data_start) - req_start) as usize;
                    let out_hi = out_lo + (in_blk_hi - in_blk_lo);
                    out[out_lo..out_hi].copy_from_slice(&blk_bytes[in_blk_lo..in_blk_hi]);
                }
            }
        }

        Ok(Bytes::from(out))
    }

    fn getxattr(&self, lower_ino: InodeId, name: &str) -> FsResult<Vec<u8>> {
        let node = self.nodes.get(&lower_ino).ok_or(FsError::NotFound)?;
        node.xattrs.get(name).cloned().ok_or(FsError::NotFound)
    }

    fn listxattr(&self, lower_ino: InodeId) -> FsResult<Vec<String>> {
        let node = self.nodes.get(&lower_ino).ok_or(FsError::NotFound)?;
        Ok(node.xattrs.keys().cloned().collect())
    }
}

pub use crate::format::ImageViewSelector;

pub(crate) struct PfsEnvelope {
    pub source: Arc<dyn PfsByteSource>,
    pub header: PfsHeader,
    pub bootstrap: Option<PfsCryptoBootstrap>,
    pub manifest: PfsManifest,
    pub metadata: PfsMetadata,
    pub merkle: MerkleTree,
    pub block_crypto: Option<PfsBlockCrypto>,
    pub unlocked: bool,
}

fn validate_compressed_index(
    header: &PfsHeader,
    manifest: &PfsManifest,
    expected_blocks: usize,
) -> FsResult<()> {
    if !header.is_compressed() {
        return Ok(());
    }
    if manifest.compressed_blocks.len() != expected_blocks {
        return Err(FsError::CorruptionDetected(format!(
            "compressed_blocks count {} != expected {}",
            manifest.compressed_blocks.len(),
            expected_blocks
        )));
    }
    let mut cursor = 0u64;
    let mut raw_sum = 0u64;
    for (idx, e) in manifest.compressed_blocks.iter().enumerate() {
        if e.offset_in_data != cursor {
            return Err(FsError::CorruptionDetected(format!(
                "compressed block {idx} offset {} != expected {cursor}",
                e.offset_in_data
            )));
        }
        cursor = cursor
            .checked_add(e.stored_len as u64)
            .ok_or_else(|| FsError::CorruptionDetected("compressed offset overflow".into()))?;
        raw_sum = raw_sum
            .checked_add(e.raw_len as u64)
            .ok_or_else(|| FsError::CorruptionDetected("compressed raw_len overflow".into()))?;
    }
    if cursor != header.data_len {
        return Err(FsError::CorruptionDetected(format!(
            "compressed blocks stored total {} != header.data_len {}",
            cursor, header.data_len
        )));
    }
    if raw_sum != manifest.total_unique_data_bytes {
        return Err(FsError::CorruptionDetected(format!(
            "compressed blocks raw_sum {} != total_unique_data_bytes {}",
            raw_sum, manifest.total_unique_data_bytes
        )));
    }
    Ok(())
}

/// Opens and validates ONLY Header, Footer, CryptoBootstrap, Manifest, Metadata, and Merkle tree
/// structure from a local `.pfs` path without touching any data-segment payload bytes (`INV-026`).
pub(crate) fn open_and_validate_envelope_with_options(
    pfs_path: &Path,
    key_providers: &[SharedKeyProvider],
    audit: Option<&SharedAuditSink>,
    allow_locked_encrypted: bool,
    actor: &str,
) -> FsResult<PfsEnvelope> {
    let source: Arc<dyn PfsByteSource> = Arc::new(LocalFileSource::open(pfs_path)?);
    open_and_validate_envelope_from_source(
        source,
        key_providers,
        audit,
        allow_locked_encrypted,
        actor,
    )
}

/// Opens and validates ONLY Header, Footer, CryptoBootstrap, Manifest, Metadata, and Merkle tree
/// structure from any `PfsByteSource` without touching any data-segment payload bytes (`INV-026`).
pub(crate) fn open_and_validate_envelope_from_source(
    source: Arc<dyn PfsByteSource>,
    key_providers: &[SharedKeyProvider],
    audit: Option<&SharedAuditSink>,
    allow_locked_encrypted: bool,
    actor: &str,
) -> FsResult<PfsEnvelope> {
    let file_len = source.len()?;

    if file_len < (PFS_HEADER_SIZE + PFS_FOOTER_SIZE) as u64 {
        return Err(FsError::CorruptionDetected(
            "pfs file smaller than minimum header + footer size".into(),
        ));
    }

    let hdr_buf = source.read_exact_at(0, PFS_HEADER_SIZE)?;
    let header = PfsHeader::from_bytes(&hdr_buf).inspect_err(|e| {
        emit_pfs_audit(
            audit,
            AuditAction::IntegrityTamper,
            AuditOutcome::Failed,
            actor,
            format!("header CRC/parse error: {e}"),
        );
    })?;
    header.validate(file_len)?;

    let footer_offset = header.footer_offset()?;
    let footer_bytes = source.read_exact_at(footer_offset, PFS_FOOTER_SIZE)?;
    let footer = PfsFooter::from_bytes(&footer_bytes)?;
    if footer.magic != MAGIC_PFS_FOOTER {
        emit_pfs_audit(
            audit,
            AuditAction::IntegrityTamper,
            AuditOutcome::Failed,
            actor,
            "pfs footer magic mismatch",
        );
        return Err(FsError::CorruptionDetected("pfs footer magic mismatch".into()));
    }
    if footer.root_hash != header.root_hash {
        emit_pfs_audit(
            audit,
            AuditAction::IntegrityTamper,
            AuditOutcome::Failed,
            actor,
            "pfs footer root_hash mismatch",
        );
        return Err(FsError::CorruptionDetected(
            "pfs footer root_hash mismatch".into(),
        ));
    }
    if footer.metadata_hash != header.metadata_hash {
        emit_pfs_audit(
            audit,
            AuditAction::IntegrityTamper,
            AuditOutcome::Failed,
            actor,
            "pfs footer metadata_hash mismatch",
        );
        return Err(FsError::CorruptionDetected(
            "pfs footer metadata_hash mismatch".into(),
        ));
    }

    let merkle_len = usize::try_from(header.merkle_len)
        .map_err(|_| FsError::CorruptionDetected("merkle_len overflow".into()))?;
    let merkle_bytes = source.read_exact_at(header.merkle_offset, merkle_len)?;
    let merkle: MerkleTree = serde_json::from_slice(&merkle_bytes)
        .map_err(|e| FsError::CorruptionDetected(format!("invalid pfs merkle tree: {e}")))?;

    let metadata_len = usize::try_from(header.metadata_len)
        .map_err(|_| FsError::CorruptionDetected("metadata_len overflow".into()))?;
    let raw_metadata_bytes = source.read_exact_at(header.metadata_offset, metadata_len)?;
    if *blake3::hash(&raw_metadata_bytes).as_bytes() != header.metadata_hash {
        emit_pfs_audit(
            audit,
            AuditAction::IntegrityTamper,
            AuditOutcome::Failed,
            actor,
            "pfs metadata_hash mismatch before decryption",
        );
        return Err(FsError::CorruptionDetected(
            "pfs metadata hash mismatch".into(),
        ));
    }

    if !header.is_encrypted() {
        let manifest_len = usize::try_from(header.manifest_len)
            .map_err(|_| FsError::CorruptionDetected("manifest_len overflow".into()))?;
        let manifest_bytes = source.read_exact_at(header.manifest_offset, manifest_len)?;
        let manifest: PfsManifest = serde_json::from_slice(&manifest_bytes)
            .map_err(|e| FsError::CorruptionDetected(format!("invalid pfs manifest: {e}")))?;
        let expected_blocks = if header.is_compressed() {
            header.expected_block_count_with_plaintext(Some(manifest.total_unique_data_bytes))
        } else {
            header.expected_block_count()
        };
        if let Err(e) = merkle.validate_structure(expected_blocks, &header.root_hash) {
            emit_pfs_audit(
                audit,
                AuditAction::IntegrityTamper,
                AuditOutcome::Failed,
                actor,
                format!("merkle tree structure validation failed: {e}"),
            );
            return Err(e);
        }
        validate_compressed_index(&header, &manifest, expected_blocks)?;
        let metadata: PfsMetadata = serde_json::from_slice(&raw_metadata_bytes)
            .map_err(|e| FsError::CorruptionDetected(format!("invalid pfs metadata: {e}")))?;
        let logical_data_len = if header.is_compressed() {
            manifest.total_unique_data_bytes
        } else {
            header.data_len
        };
        validate_pfs_metadata(&metadata, logical_data_len)?;

        return Ok(PfsEnvelope {
            source,
            header,
            bootstrap: None,
            manifest,
            metadata,
            merkle,
            block_crypto: None,
            unlocked: true,
        });
    }

    let bootstrap_len = usize::try_from(header.manifest_offset - PFS_HEADER_SIZE as u64)
        .map_err(|_| FsError::CorruptionDetected("bootstrap_len overflow".into()))?;
    let boot_buf = source.read_exact_at(PFS_HEADER_SIZE as u64, bootstrap_len)?;
    let bootstrap = PfsCryptoBootstrap::decode(&boot_buf, &header)?;

    let expected_blocks =
        header.expected_block_count_with_plaintext(Some(bootstrap.plaintext_data_len));
    if let Err(e) = merkle.validate_structure(expected_blocks, &header.root_hash) {
        emit_pfs_audit(
            audit,
            AuditAction::IntegrityTamper,
            AuditOutcome::Failed,
            actor,
            format!("merkle tree structure validation failed: {e}"),
        );
        return Err(e);
    }

    if allow_locked_encrypted && key_providers.is_empty() {
        let redacted = redacted_encrypted_manifest(&header, bootstrap.plaintext_data_len);
        return Ok(PfsEnvelope {
            source,
            header,
            bootstrap: Some(bootstrap),
            manifest: redacted,
            metadata: PfsMetadata {
                trees: Vec::new(),
                volumes: Vec::new(),
            },
            merkle,
            block_crypto: None,
            unlocked: false,
        });
    }

    let (_slot_id, master_key) =
        unlock_pfs_master_key(&bootstrap, key_providers, audit, actor)?;
    let manifest_len = usize::try_from(header.manifest_len)
        .map_err(|_| FsError::CorruptionDetected("manifest_len overflow".into()))?;
    let enc_manifest_bytes = source.read_exact_at(header.manifest_offset, manifest_len)?;
    let manifest = decrypt_pfs_manifest(
        &header,
        &bootstrap,
        &master_key,
        &enc_manifest_bytes,
        audit,
        actor,
    )?;
    validate_compressed_index(&header, &manifest, expected_blocks)?;
    let metadata = decrypt_pfs_metadata(
        &header,
        &bootstrap,
        &master_key,
        &raw_metadata_bytes,
        audit,
        actor,
    )?;
    validate_pfs_metadata(&metadata, bootstrap.plaintext_data_len)?;
    let block_crypto = PfsBlockCrypto::from_master_key(&bootstrap, &master_key);

    Ok(PfsEnvelope {
        source,
        header,
        bootstrap: Some(bootstrap),
        manifest,
        metadata,
        merkle,
        block_crypto: Some(block_crypto),
        unlocked: true,
    })
}

fn find_tree_by_id(meta: &PfsMetadata, tree_id: u64) -> FsResult<PfsTree> {
    meta.trees
        .iter()
        .find(|t| t.tree_id == tree_id)
        .cloned()
        .ok_or(FsError::NotFound)
}

pub(crate) fn resolve_selected_tree(
    meta: &PfsMetadata,
    selector: &ImageViewSelector,
) -> FsResult<PfsTree> {
    match selector {
        ImageViewSelector::Default => {
            if meta.trees.is_empty() {
                return Err(FsError::NotFound);
            }
            if meta.trees.len() == 1 {
                return Ok(meta.trees[0].clone());
            }
            if meta.volumes.len() == 1 {
                let vol = &meta.volumes[0];
                let branch = vol
                    .branches
                    .iter()
                    .find(|b| b.meta.name == "main")
                    .or_else(|| {
                        if vol.branches.len() == 1 {
                            vol.branches.first()
                        } else {
                            None
                        }
                    });
                if let Some(b) = branch {
                    return find_tree_by_id(meta, b.head_tree_id);
                }
            }
            Err(FsError::InvalidArgument(
                "ambiguous multi-tree image: specify ImageViewSelector".into(),
            ))
        }
        ImageViewSelector::TreeIndex { index } => {
            meta.trees.get(*index).cloned().ok_or(FsError::NotFound)
        }
        ImageViewSelector::VolumeBranch { volume_id, branch } => {
            if let Some(vol) = meta.volumes.iter().find(|v| v.volume_id == *volume_id) {
                if let Some(br) = vol.branches.iter().find(|b| b.meta.name == *branch) {
                    return find_tree_by_id(meta, br.head_tree_id);
                }
            }
            meta.trees
                .iter()
                .find(|t| {
                    t.volume_id == Some(*volume_id)
                        && t.branch_name.as_deref() == Some(branch.as_str())
                })
                .cloned()
                .ok_or(FsError::NotFound)
        }
        ImageViewSelector::VolumeSnapshot {
            volume_id,
            snapshot,
        } => {
            if let Some(vol) = meta.volumes.iter().find(|v| v.volume_id == *volume_id) {
                if let Some(sn) = vol.snapshots.iter().find(|s| s.meta.name == *snapshot) {
                    return find_tree_by_id(meta, sn.tree_id);
                }
            }
            meta.trees
                .iter()
                .find(|t| {
                    t.volume_id == Some(*volume_id)
                        && t.snapshot_name.as_deref() == Some(snapshot.as_str())
                })
                .cloned()
                .ok_or(FsError::NotFound)
        }
        ImageViewSelector::VolumeCommit {
            volume_id,
            commit_id,
        } => {
            if let Some(vol) = meta.volumes.iter().find(|v| v.volume_id == *volume_id) {
                if let Some(cm) = vol.commits.iter().find(|c| c.node.id == *commit_id) {
                    return find_tree_by_id(meta, cm.tree_id);
                }
            }
            meta.trees
                .iter()
                .find(|t| t.volume_id == Some(*volume_id) && t.commit_id == Some(*commit_id))
                .cloned()
                .ok_or(FsError::NotFound)
        }
    }
}

fn build_inode_index(
    tree: &PfsTree,
    default_ts_ns: u64,
) -> FsResult<HashMap<InodeId, IndexedNode>> {
    let mut path_map: BTreeMap<String, Option<&PfsEntry>> = BTreeMap::new();
    for entry in &tree.entries {
        if let Some(prev) = path_map.insert(entry.path.clone(), Some(entry)) {
            if prev.is_some() {
                return Err(FsError::CorruptionDetected(format!(
                    "duplicate entry path {:?} in tree {}",
                    entry.path, tree.tree_id
                )));
            }
        }
    }

    let entry_paths: Vec<String> = tree.entries.iter().map(|e| e.path.clone()).collect();
    for path in entry_paths {
        let mut idx = 0;
        while let Some(slash) = path[idx..].find('/') {
            let ancestor = &path[..idx + slash];
            match path_map.get(ancestor) {
                Some(Some(existing)) if existing.kind != PfsEntryKind::Dir => {
                    return Err(FsError::CorruptionDetected(format!(
                        "non-directory ancestor {:?} for {:?}",
                        ancestor, path
                    )));
                }
                Some(_) => {}
                None => {
                    path_map.insert(ancestor.to_string(), None);
                }
            }
            idx += slash + 1;
        }
    }

    let mut nodes = HashMap::with_capacity(path_map.len() + 1);
    let mut path_to_ino: HashMap<String, InodeId> = HashMap::with_capacity(path_map.len());
    nodes.insert(
        ROOT_INODE_ID,
        IndexedNode {
            meta: LowerNodeMeta {
                lower_ino: ROOT_INODE_ID,
                kind: NodeKind::Dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                size: 0,
                atime_ns: default_ts_ns,
                mtime_ns: default_ts_ns,
                ctime_ns: default_ts_ns,
                symlink_target: None,
            },
            extents: Vec::new(),
            children: BTreeMap::new(),
            xattrs: BTreeMap::new(),
        },
    );

    let mut next_ino = ROOT_INODE_ID.0 + 1;
    let mut cid_to_ino: HashMap<u64, InodeId> = HashMap::new();
    for (path, opt_entry) in path_map {

        let (parent_ino, name) = match path.rsplit_once('/') {
            Some((parent_path, leaf)) => {
                let p_ino = *path_to_ino.get(parent_path).ok_or_else(|| {
                    FsError::CorruptionDetected(format!(
                        "missing parent directory {:?} for {:?}",
                        parent_path, path
                    ))
                })?;
                (p_ino, leaf.to_string())
            }
            None => (ROOT_INODE_ID, path.clone()),
        };

        let cid_to_record = if let Some(e) = &opt_entry {
            if e.kind != PfsEntryKind::Dir {
                if let Some(cid) = e.canonical_inode_id {
                    if let Some(&existing_ino) = cid_to_ino.get(&cid) {
                        path_to_ino.insert(path, existing_ino);
                        if let Some(parent_node) = nodes.get_mut(&parent_ino) {
                            parent_node.children.insert(name, existing_ino);
                        }
                        continue;
                    }
                    Some(cid)
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        let ino = InodeId(next_ino);
        next_ino += 1;
        let node = match opt_entry {
            Some(e) => {
                let kind = match e.kind {
                    PfsEntryKind::File => NodeKind::File,
                    PfsEntryKind::Dir => NodeKind::Dir,
                    PfsEntryKind::Symlink => NodeKind::Symlink,
                };
                let size = match kind {
                    NodeKind::File => e.size,
                    NodeKind::Dir => 0,
                    NodeKind::Symlink => {
                        if e.size > 0 {
                            e.size
                        } else {
                            e.symlink_target
                                .as_ref()
                                .map(|s| s.len() as u64)
                                .unwrap_or(0)
                        }
                    }
                };
                let mut extents = e.extents.clone();
                extents.sort_by_key(|ex| ex.logical_offset);
                IndexedNode {
                    meta: LowerNodeMeta {
                        lower_ino: ino,
                        kind,
                        mode: e.mode,
                        uid: e.uid,
                        gid: e.gid,
                        size,
                        atime_ns: e.atime_ns,
                        mtime_ns: e.mtime_ns,
                        ctime_ns: e.ctime_ns,
                        symlink_target: e.symlink_target.clone(),
                    },
                    extents,
                    xattrs: e.xattrs.clone(),
                    children: BTreeMap::new(),
                }
            }
            None => IndexedNode {
                meta: LowerNodeMeta {
                    lower_ino: ino,
                    kind: NodeKind::Dir,
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                    size: 0,
                    atime_ns: default_ts_ns,
                    mtime_ns: default_ts_ns,
                    ctime_ns: default_ts_ns,
                    symlink_target: None,
                },
                extents: Vec::new(),
                xattrs: BTreeMap::new(),
                children: BTreeMap::new(),
            },
        };

        nodes.insert(ino, node);
        if let Some(cid) = cid_to_record {
            cid_to_ino.insert(cid, ino);
        }
        path_to_ino.insert(path, ino);
        if let Some(parent_node) = nodes.get_mut(&parent_ino) {
            parent_node.children.insert(name, ino);
        }
    }

    Ok(nodes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{
        GitWorkspaceReport, ImageScope, ImageViewSummary, PfsBranchRecord, PfsCommitRecord,
        PfsSnapshotRecord, PfsVolumeRecord, write_pfs_atomic,
    };
    use fs_core::{
        BatchOp, BranchEpoch, BranchId, BranchMeta, CapabilitySet, CommitId, CommitNode, CoreConfig,
        DurabilityMode, FilesystemProfile, FilesystemProvider, HoopaCore, LogicalLineageId,
        OpenFlags, OverlayCopyUpMode, PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig,
        SessionId, SetAttr, SnapshotId, SnapshotMeta, VolumeId, WorkspaceId,
    };
    use fs_storage::{PackConfig, PackSegmentStore, RouteDMetadataStore};
    use std::fs::{self, OpenOptions};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;
    use tempfile::tempdir;

    fn make_entry_file(path: &str, data_offset: u64, size: u64, mode: u32) -> PfsEntry {
        PfsEntry {
            path: path.into(),
            kind: PfsEntryKind::File,
            mode,
            uid: 1000,
            gid: 1000,
            size,
            atime_ns: 10,
            mtime_ns: 20,
            ctime_ns: 30,
            extents: if size == 0 {
                Vec::new()
            } else {
                vec![PfsExtentSlice {
                    logical_offset: 0,
                    data_offset,
                    len: size,
                }]
            },
            symlink_target: None,
            nlink: 1,
            canonical_inode_id: None,
            xattrs: BTreeMap::new(),
        }
    }

    fn make_entry_dir(path: &str, mode: u32, mtime_ns: u64) -> PfsEntry {
        PfsEntry {
            path: path.into(),
            kind: PfsEntryKind::Dir,
            mode,
            uid: 1000,
            gid: 1000,
            size: 0,
            atime_ns: mtime_ns,
            mtime_ns,
            ctime_ns: mtime_ns,
            extents: Vec::new(),
            symlink_target: None,
            nlink: 1,
            canonical_inode_id: None,
            xattrs: BTreeMap::new(),
        }
    }

    fn make_manifest(views: Vec<ImageViewSummary>, total_bytes: u64) -> PfsManifest {
        PfsManifest {
            scope: ImageScope::Directory {
                source_label: "test".into(),
            },
            portability: PortabilityProfile::Portable,
            created_ns: 12345,
            total_logical_bytes: total_bytes,
            total_unique_data_bytes: total_bytes,
            views,
            portability_diagnostics: Vec::new(),
            git_report: GitWorkspaceReport::default(),
            compressed_blocks: Vec::new(),
        }
    }

    fn make_core(dir: &Path) -> HoopaCore {
        let meta = Arc::new(
            RouteDMetadataStore::open_dir(
                &dir.join("meta"),
                PoolId(1),
                DurabilityMode::Durable,
                100,
            )
            .unwrap(),
        );
        let pack = Arc::new(
            PackSegmentStore::open_dir(
                &dir.join("pack"),
                PackConfig {
                    durability: DurabilityMode::Durable,
                    reserves: PoolReservesConfig::default(),
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        HoopaCore::new(
            meta,
            pack,
            CoreConfig {
                profile: FilesystemProfile::DurableStorage,
                durability: DurabilityMode::Durable,
                ..Default::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn cold_open_index_and_sparse_reads() {
        let dir = tempdir().unwrap();
        let pfs_path = dir.path().join("cold.pfs");

        // Data buffer: "hello" (5B) + "world!" (6B)
        let mut data_buf = Vec::new();
        data_buf.extend_from_slice(b"hello");
        data_buf.extend_from_slice(b"world!");

        // Tree omits "sub" explicitly, includes "explicit_dir" explicitly, and has sparse file.
        let sparse_entry = PfsEntry {
            path: "sparse.bin".into(),
            kind: PfsEntryKind::File,
            mode: 0o644,
            uid: 0,
            gid: 0,
            size: 16,
            atime_ns: 1,
            mtime_ns: 2,
            ctime_ns: 3,
            extents: vec![
                PfsExtentSlice {
                    logical_offset: 2,
                    data_offset: 0,
                    len: 5,
                },
                PfsExtentSlice {
                    logical_offset: 10,
                    data_offset: 5,
                    len: 6,
                },
            ],
            symlink_target: None,
            nlink: 1,
            canonical_inode_id: None,
            xattrs: BTreeMap::new(),
        };

        let tree = PfsTree {
            tree_id: 1,
            volume_id: None,
            branch_id: None,
            branch_name: None,
            snapshot_id: None,
            snapshot_name: None,
            commit_id: None,
            entries: vec![
                make_entry_file("sub/b.txt", 5, 6, 0o640),
                make_entry_dir("explicit_dir", 0o700, 999),
                make_entry_file("sub/a.txt", 0, 5, 0o644),
                sparse_entry,
            ],
        };
        let manifest = make_manifest(Vec::new(), data_buf.len() as u64);
        let metadata = PfsMetadata {
            trees: vec![tree],
            volumes: Vec::new(),
        };
        write_pfs_atomic(&pfs_path, &manifest, &metadata, &data_buf).unwrap();

        let lower = PortableImageLower::open(&pfs_path, ImageViewSelector::Default).unwrap();
        let t0 = lower.telemetry();
        assert_eq!(t0.data_bytes_read, 0);
        assert_eq!(t0.block_verifications, 0);
        assert_eq!(t0.cache_hits, 0);
        assert_eq!(t0.cache_misses, 0);

        assert_eq!(lower.root_inode(), ROOT_INODE_ID);
        assert_eq!(
            lower.origin(),
            &LowerOrigin::PortableImage {
                image_digest: lower.image_digest()
            }
        );

        // Root readdir sorted by name: "explicit_dir", "sparse.bin", "sub"
        let root_entries = lower.readdir(ROOT_INODE_ID).unwrap();
        let root_names: Vec<&str> = root_entries.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(root_names, vec!["explicit_dir", "sparse.bin", "sub"]);

        // Deterministic IDs assigned in sorted path order:
        // explicit_dir -> 2, sparse.bin -> 3, sub -> 4, sub/a.txt -> 5, sub/b.txt -> 6
        let exp_ino = lower.lookup(ROOT_INODE_ID, "explicit_dir").unwrap().unwrap();
        let sparse_ino = lower.lookup(ROOT_INODE_ID, "sparse.bin").unwrap().unwrap();
        let sub_ino = lower.lookup(ROOT_INODE_ID, "sub").unwrap().unwrap();
        let a_ino = lower.lookup(sub_ino, "a.txt").unwrap().unwrap();
        let b_ino = lower.lookup(sub_ino, "b.txt").unwrap().unwrap();
        assert_eq!(exp_ino, InodeId(2));
        assert_eq!(sparse_ino, InodeId(3));
        assert_eq!(sub_ino, InodeId(4));
        assert_eq!(a_ino, InodeId(5));
        assert_eq!(b_ino, InodeId(6));

        // Explicit dir preserves metadata; synthesized dir gets default 0o755
        let exp_meta = lower.stat(exp_ino).unwrap();
        assert_eq!(exp_meta.mode, 0o700);
        assert_eq!(exp_meta.mtime_ns, 999);
        let sub_meta = lower.stat(sub_ino).unwrap();
        assert_eq!(sub_meta.mode, 0o755);

        // Reading a directory returns IsADirectory
        assert_eq!(lower.read_range(sub_ino, 0, 10).unwrap_err(), FsError::IsADirectory);
        // Offset past EOF or len == 0 returns empty Bytes
        assert!(lower.read_range(sparse_ino, 16, 10).unwrap().is_empty());
        assert!(lower.read_range(sparse_ino, 0, 0).unwrap().is_empty());

        // Sparse range resolves gaps to zero
        let sparse_bytes = lower.read_range(sparse_ino, 0, 32).unwrap();
        assert_eq!(sparse_bytes.as_ref(), b"\0\0hello\0\0\0world!");
    }

    #[test]
    fn multiblock_random_reads_and_bounded_cache_eviction() {
        let dir = tempdir().unwrap();
        let pfs_path = dir.path().join("multiblock.pfs");

        // 4 blocks (3 full 64 KiB + 1 partial 4096 B) = 200,704 bytes
        let total_size = 3 * PFS_BLOCK_SIZE + 4096;
        let mut data_buf = vec![0u8; total_size];
        for (i, b) in data_buf.iter_mut().enumerate() {
            *b = ((i * 31 + i / PFS_BLOCK_SIZE) & 0xFF) as u8;
        }

        let tree = PfsTree {
            tree_id: 1,
            volume_id: None,
            branch_id: None,
            branch_name: None,
            snapshot_id: None,
            snapshot_name: None,
            commit_id: None,
            entries: vec![make_entry_file("big.bin", 0, total_size as u64, 0o644)],
        };
        let manifest = make_manifest(Vec::new(), total_size as u64);
        let metadata = PfsMetadata {
            trees: vec![tree],
            volumes: Vec::new(),
        };
        write_pfs_atomic(&pfs_path, &manifest, &metadata, &data_buf).unwrap();

        // Bound cache to 2 blocks (128 KiB)
        let lower = PortableImageLower::open_with_cache_bytes(
            &pfs_path,
            ImageViewSelector::Default,
            2 * PFS_BLOCK_SIZE,
        )
        .unwrap();
        let big_ino = lower.lookup(ROOT_INODE_ID, "big.bin").unwrap().unwrap();

        // Read crossing block 0 -> block 1 boundary
        let off1 = (PFS_BLOCK_SIZE - 128) as u64;
        let slice1 = lower.read_range(big_ino, off1, 256).unwrap();
        assert_eq!(slice1.as_ref(), &data_buf[off1 as usize..off1 as usize + 256]);
        let t1 = lower.telemetry();
        assert_eq!(t1.cache_misses, 2);
        assert_eq!(t1.cache_hits, 0);
        assert_eq!(t1.block_verifications, 2);
        assert_eq!(t1.data_bytes_read, (2 * PFS_BLOCK_SIZE) as u64);

        // Read inside block 0 again -> cache hit, zero extra disk reads or verifications
        let slice0 = lower.read_range(big_ino, 1024, 512).unwrap();
        assert_eq!(slice0.as_ref(), &data_buf[1024..1536]);
        let t2 = lower.telemetry();
        assert_eq!(t2.cache_hits, 1);
        assert_eq!(t2.cache_misses, 2);
        assert_eq!(t2.block_verifications, 2);
        assert_eq!(t2.data_bytes_read, (2 * PFS_BLOCK_SIZE) as u64);

        // Read across block 2 -> block 3 boundary -> evicts blocks 1 & 0 from 2-block LRU cache
        let off2 = (3 * PFS_BLOCK_SIZE - 64) as u64;
        let slice2 = lower.read_range(big_ino, off2, 200).unwrap();
        assert_eq!(slice2.as_ref(), &data_buf[off2 as usize..off2 as usize + 200]);
        let t3 = lower.telemetry();
        assert_eq!(t3.cache_misses, 4);
        assert_eq!(t3.block_verifications, 4);
        assert_eq!(t3.data_bytes_read, total_size as u64);

        // Block 0 was evicted (since block 0 was touched before block 2 & 3, and block 1 was LRU before block 0,
        // wait: block 0 was refreshed by slice0, so order was [1, 0], then 2 evicted 1, then 3 evicted 0!)
        let slice0_again = lower.read_range(big_ino, 77, 33).unwrap();
        assert_eq!(slice0_again.as_ref(), &data_buf[77..110]);
        let t4 = lower.telemetry();
        assert_eq!(t4.cache_misses, 5);
        assert_eq!(t4.block_verifications, 5);
    }

    #[test]
    fn multiview_volume_selector_resolution_and_ambiguity() {
        let dir = tempdir().unwrap();
        let pfs_path = dir.path().join("multiview.pfs");

        let mut data_buf = Vec::new();
        data_buf.extend_from_slice(b"main-v1");
        data_buf.extend_from_slice(b"feat-v1");
        data_buf.extend_from_slice(b"snap-v1");
        data_buf.extend_from_slice(b"comm-v1");

        let vol_id = VolumeId(7);
        let br_main = BranchId(10);
        let br_feat = BranchId(11);
        let c_root = CommitId(100);
        let c_main = CommitId(101);
        let c_feat = CommitId(102);
        let c_snap = CommitId(103);
        let snap_id = SnapshotId(201);

        let tree_main = PfsTree {
            tree_id: 1,
            volume_id: Some(vol_id),
            branch_id: Some(br_main),
            branch_name: Some("main".into()),
            snapshot_id: None,
            snapshot_name: None,
            commit_id: Some(c_main),
            entries: vec![make_entry_file("view.txt", 0, 7, 0o644)],
        };
        let tree_feat = PfsTree {
            tree_id: 2,
            volume_id: Some(vol_id),
            branch_id: Some(br_feat),
            branch_name: Some("feature".into()),
            snapshot_id: None,
            snapshot_name: None,
            commit_id: Some(c_feat),
            entries: vec![make_entry_file("view.txt", 7, 7, 0o644)],
        };
        let tree_snap = PfsTree {
            tree_id: 3,
            volume_id: Some(vol_id),
            branch_id: None,
            branch_name: None,
            snapshot_id: Some(snap_id),
            snapshot_name: Some("release-1".into()),
            commit_id: Some(c_snap),
            entries: vec![make_entry_file("view.txt", 14, 7, 0o644)],
        };
        let tree_commit = PfsTree {
            tree_id: 4,
            volume_id: Some(vol_id),
            branch_id: None,
            branch_name: None,
            snapshot_id: None,
            snapshot_name: None,
            commit_id: Some(c_root),
            entries: vec![make_entry_file("view.txt", 21, 7, 0o644)],
        };

        let vol = PfsVolumeRecord {
            volume_id: vol_id,
            root_commit: c_root,
            branches: vec![
                PfsBranchRecord {
                    meta: BranchMeta {
                        id: br_main,
                        volume_id: vol_id,
                        name: "main".into(),
                        head_commit: c_main,
                        base_commit: Some(c_root),
                        epoch: BranchEpoch(1),
                        active_rev: 1,
                        durable_rev: 1,
                        created_ns: 1,
                    },
                    head_tree_id: 1,
                },
                PfsBranchRecord {
                    meta: BranchMeta {
                        id: br_feat,
                        volume_id: vol_id,
                        name: "feature".into(),
                        head_commit: c_feat,
                        base_commit: Some(c_root),
                        epoch: BranchEpoch(1),
                        active_rev: 1,
                        durable_rev: 1,
                        created_ns: 2,
                    },
                    head_tree_id: 2,
                },
            ],
            snapshots: vec![PfsSnapshotRecord {
                meta: SnapshotMeta {
                    id: snap_id,
                    volume_id: vol_id,
                    origin_branch: br_main,
                    commit_id: c_snap,
                    name: "release-1".into(),
                    durable: true,
                    created_ns: 3,
                },
                tree_id: 3,
            }],
            commits: vec![PfsCommitRecord {
                node: CommitNode {
                    id: c_root,
                    volume_id: vol_id,
                    branch_id: br_main,
                    parents: Vec::new(),
                    lineage_id: LogicalLineageId(1),
                    active_rev: 1,
                    message: Some("root".into()),
                    created_ns: 1,
                },
                tree_id: 4,
            }],
            sync_anchors: Vec::new(),
        };

        let manifest = make_manifest(Vec::new(), data_buf.len() as u64);
        let metadata = PfsMetadata {
            trees: vec![tree_main.clone(), tree_feat.clone(), tree_snap, tree_commit],
            volumes: vec![vol],
        };
        write_pfs_atomic(&pfs_path, &manifest, &metadata, &data_buf).unwrap();

        let read_view = |sel: ImageViewSelector| -> FsResult<Vec<u8>> {
            let l = PortableImageLower::open(&pfs_path, sel)?;
            let ino = l.lookup(ROOT_INODE_ID, "view.txt")?.unwrap();
            Ok(l.read_range(ino, 0, 64)?.to_vec())
        };

        assert_eq!(read_view(ImageViewSelector::Default).unwrap(), b"main-v1");
        assert_eq!(
            read_view(ImageViewSelector::TreeIndex { index: 1 }).unwrap(),
            b"feat-v1"
        );
        assert_eq!(
            read_view(ImageViewSelector::VolumeBranch {
                volume_id: vol_id,
                branch: "feature".into()
            })
            .unwrap(),
            b"feat-v1"
        );
        assert_eq!(
            read_view(ImageViewSelector::VolumeSnapshot {
                volume_id: vol_id,
                snapshot: "release-1".into()
            })
            .unwrap(),
            b"snap-v1"
        );
        assert_eq!(
            read_view(ImageViewSelector::VolumeCommit {
                volume_id: vol_id,
                commit_id: c_root
            })
            .unwrap(),
            b"comm-v1"
        );
        assert_eq!(
            read_view(ImageViewSelector::VolumeBranch {
                volume_id: vol_id,
                branch: "missing".into()
            })
            .unwrap_err(),
            FsError::NotFound
        );
        assert_eq!(
            read_view(ImageViewSelector::TreeIndex { index: 99 }).unwrap_err(),
            FsError::NotFound
        );

        // Ambiguous multi-tree image without "main" or single branch rejects Default
        let ambig_path = dir.path().join("ambiguous.pfs");
        let ambig_meta = PfsMetadata {
            trees: vec![tree_main, tree_feat],
            volumes: Vec::new(),
        };
        write_pfs_atomic(&ambig_path, &manifest, &ambig_meta, &data_buf).unwrap();
        let err = PortableImageLower::open(&ambig_path, ImageViewSelector::Default)
            .err()
            .unwrap();
        assert!(matches!(err, FsError::InvalidArgument(_)));
    }

    #[test]
    fn tamper_detection_data_merkle_header_footer() {
        let dir = tempdir().unwrap();
        let pfs_path = dir.path().join("integrity.pfs");

        // 2 blocks so Merkle tree has 2 levels and multiple blocks
        let mut data_buf = vec![0x11u8; PFS_BLOCK_SIZE + 1024];
        data_buf[PFS_BLOCK_SIZE..].fill(0x22);

        let tree = PfsTree {
            tree_id: 1,
            volume_id: None,
            branch_id: None,
            branch_name: None,
            snapshot_id: None,
            snapshot_name: None,
            commit_id: None,
            entries: vec![
                make_entry_file("blk0.bin", 0, PFS_BLOCK_SIZE as u64, 0o644),
                make_entry_file("blk1.bin", PFS_BLOCK_SIZE as u64, 1024, 0o644),
            ],
        };
        let manifest = make_manifest(Vec::new(), data_buf.len() as u64);
        let metadata = PfsMetadata {
            trees: vec![tree],
            volumes: Vec::new(),
        };
        let hdr = write_pfs_atomic(&pfs_path, &manifest, &metadata, &data_buf).unwrap();

        // 1. 1-byte tamper in block 1 (`INV-031`)
        let data_tamper_path = dir.path().join("data_tamper.pfs");
        fs::copy(&pfs_path, &data_tamper_path).unwrap();
        {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&data_tamper_path)
                .unwrap();
            f.seek(SeekFrom::Start(hdr.data_offset + PFS_BLOCK_SIZE as u64 + 17))
                .unwrap();
            f.write_all(&[0x99]).unwrap();
        }
        // Cold open succeeds without scanning Data Segments, untouched block 0 passes, tampered block 1 fails!
        let lower = PortableImageLower::open(&data_tamper_path, ImageViewSelector::Default).unwrap();
        let ino0 = lower.lookup(ROOT_INODE_ID, "blk0.bin").unwrap().unwrap();
        let ino1 = lower.lookup(ROOT_INODE_ID, "blk1.bin").unwrap().unwrap();
        assert_eq!(lower.read_range(ino0, 0, 16).unwrap().as_ref(), &[0x11u8; 16]);
        assert!(matches!(
            lower.read_range(ino1, 0, 16),
            Err(FsError::CorruptionDetected(_))
        ));

        // 2. Corrupted Merkle internal node (`INV-026`)
        let merkle_tamper_path = dir.path().join("merkle_tamper.pfs");
        {
            let raw = fs::read(&pfs_path).unwrap();
            let mk_start = hdr.merkle_offset as usize;
            let mk_end = mk_start + hdr.merkle_len as usize;
            let mut mk: MerkleTree = serde_json::from_slice(&raw[mk_start..mk_end]).unwrap();
            mk.levels[0][0][0] ^= 0xFF;
            let bad_mk_bytes = serde_json::to_vec(&mk).unwrap();

            let mut new_hdr = hdr;
            new_hdr.merkle_len = bad_mk_bytes.len() as u64;
            new_hdr.header_crc32c = new_hdr.compute_crc();
            let mut rebuilt = Vec::new();
            rebuilt.extend_from_slice(&new_hdr.to_bytes());
            rebuilt.extend_from_slice(&raw[PFS_HEADER_SIZE..mk_start]);
            rebuilt.extend_from_slice(&bad_mk_bytes);
            rebuilt.extend_from_slice(&raw[mk_end..]);
            fs::write(&merkle_tamper_path, rebuilt).unwrap();
        }
        assert!(matches!(
            PortableImageLower::open(&merkle_tamper_path, ImageViewSelector::Default),
            Err(FsError::CorruptionDetected(_))
        ));

        // 3. Corrupted header CRC
        let bad_hdr_path = dir.path().join("bad_hdr.pfs");
        {
            let mut raw = fs::read(&pfs_path).unwrap();
            raw[16] ^= 0x01;
            fs::write(&bad_hdr_path, raw).unwrap();
        }
        assert!(matches!(
            PortableImageLower::open(&bad_hdr_path, ImageViewSelector::Default),
            Err(FsError::CorruptionDetected(_))
        ));

        // 4. Unsupported magic in header (valid CRC)
        let bad_magic_path = dir.path().join("bad_magic.pfs");
        {
            let mut raw = fs::read(&pfs_path).unwrap();
            let mut bad_hdr = hdr;
            bad_hdr.magic = *b"BADMAGIC";
            raw[..PFS_HEADER_SIZE].copy_from_slice(&bad_hdr.to_bytes());
            fs::write(&bad_magic_path, raw).unwrap();
        }
        assert!(matches!(
            PortableImageLower::open(&bad_magic_path, ImageViewSelector::Default),
            Err(FsError::IncompatibleFormat(_))
        ));

        // 5. Corrupted footer root_hash
        let bad_ftr_path = dir.path().join("bad_ftr.pfs");
        {
            let mut raw = fs::read(&pfs_path).unwrap();
            let idx = raw.len() - PFS_FOOTER_SIZE + 12;
            raw[idx] ^= 0x55;
            fs::write(&bad_ftr_path, raw).unwrap();
        }
        assert!(matches!(
            PortableImageLower::open(&bad_ftr_path, ImageViewSelector::Default),
            Err(FsError::CorruptionDetected(_))
        ));

        // 6. Corrupted footer magic and footer metadata_hash
        for offset_in_footer in [0usize, 44usize] {
            let bad_ftr2 = dir.path().join(format!("bad_ftr_{offset_in_footer}.pfs"));
            let mut raw = fs::read(&pfs_path).unwrap();
            let idx = raw.len() - PFS_FOOTER_SIZE + offset_in_footer;
            raw[idx] ^= 0x33;
            fs::write(&bad_ftr2, raw).unwrap();
            assert!(matches!(
                PortableImageLower::open(&bad_ftr2, ImageViewSelector::Default),
                Err(FsError::CorruptionDetected(_))
            ));
        }

        // 7. Corrupted metadata bytes (`blake3(metadata) != header.metadata_hash`)
        let bad_meta_path = dir.path().join("bad_meta.pfs");
        {
            let mut raw = fs::read(&pfs_path).unwrap();
            let idx = hdr.metadata_offset as usize + 2;
            raw[idx] ^= 0x20;
            fs::write(&bad_meta_path, raw).unwrap();
        }
        assert!(matches!(
            PortableImageLower::open(&bad_meta_path, ImageViewSelector::Default),
            Err(FsError::CorruptionDetected(_))
        ));
    }

    #[test]
    fn overlay_provider_over_portable_image_lower_and_read_only_caps() {
        let dir = tempdir().unwrap();
        let pfs_path = dir.path().join("overlay_base.pfs");

        let big_data = vec![0x11u8; 2 * 1024 * 1024];
        let mut data_buf = Vec::new();
        let hello_off = data_buf.len() as u64;
        data_buf.extend_from_slice(b"lower-hello");
        let remove_off = data_buf.len() as u64;
        data_buf.extend_from_slice(b"gone");
        let inner_off = data_buf.len() as u64;
        data_buf.extend_from_slice(b"stale");
        let big_off = data_buf.len() as u64;
        data_buf.extend_from_slice(&big_data);

        let tree = PfsTree {
            tree_id: 1,
            volume_id: None,
            branch_id: None,
            branch_name: None,
            snapshot_id: None,
            snapshot_name: None,
            commit_id: None,
            entries: vec![
                make_entry_file("sub/hello.txt", hello_off, 11, 0o644),
                make_entry_file("sub/remove_me.txt", remove_off, 4, 0o644),
                make_entry_file("old_dir/inner.txt", inner_off, 5, 0o644),
                make_entry_file("big.bin", big_off, big_data.len() as u64, 0o644),
            ],
        };
        let manifest = make_manifest(Vec::new(), data_buf.len() as u64);
        let metadata = PfsMetadata {
            trees: vec![tree],
            volumes: Vec::new(),
        };
        write_pfs_atomic(&pfs_path, &manifest, &metadata, &data_buf).unwrap();

        let lower = Arc::new(PortableImageLower::open(&pfs_path, ImageViewSelector::Default).unwrap());
        // Cold open touched zero data bytes
        assert_eq!(lower.telemetry().data_bytes_read, 0);

        let core = make_core(&dir.path().join("core"));
        let (upper_br, base_commit) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let overlay = core.open_overlay_provider(upper_br, lower.clone(), OverlayCopyUpMode::ExtentCopyUp);

        // CapabilitySet::read_only() allows reads and rejects every mutating method
        let ro_ws = core.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            upper_br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_only(),
            QuotaConfig::default(),
            false,
        );
        let ro_sess = core.new_session(SessionId(1), ro_ws.id, "ro-sess");
        assert_eq!(
            overlay.read_file(&ro_ws, &ro_sess, "/sub/hello.txt").unwrap().as_ref(),
            b"lower-hello"
        );
        assert!(matches!(
            overlay.mkdir(&ro_ws, &ro_sess, "/ro_dir", 0o755, 1),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.create_file(&ro_ws, &ro_sess, "/ro_file.txt", 0o644, 1),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.symlink(&ro_ws, &ro_sess, "/ro_link", "/sub/hello.txt", 1),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.unlink(&ro_ws, &ro_sess, "/sub/hello.txt"),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.rmdir(&ro_ws, &ro_sess, "/old_dir"),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.rename(&ro_ws, &ro_sess, "/sub/hello.txt", "/sub/moved.txt"),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.truncate(&ro_ws, &ro_sess, "/sub/hello.txt", 2, 1),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.set_attr(
                &ro_ws,
                &ro_sess,
                "/sub/hello.txt",
                SetAttr {
                    mode: Some(0o600),
                    ..Default::default()
                },
                1
            ),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.write_file(&ro_ws, &ro_sess, "/sub/hello.txt", b"nope", 1),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.open(&ro_ws, &ro_sess, "/sub/hello.txt", OpenFlags::read_write(), 0o644, 1),
            Err(FsError::PermissionDenied(_))
        ));
        assert!(matches!(
            overlay.apply_batch(
                &ro_ws,
                &ro_sess,
                vec![BatchOp::WriteFile {
                    path: "/ro_batch.txt".into(),
                    data: b"x".to_vec(),
                }],
                1
            ),
            Err(FsError::PermissionDenied(_))
        ));

        // Read-write workspace over PortableImageLower
        let ws = core.open_workspace(
            WorkspaceId(2),
            VolumeId(1),
            upper_br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(2), ws.id, "rw-sess");

        // 1. Metadata Copy-up (chmod): zero new blobs staged
        let blobs_before_meta = core.meta().list_objects().unwrap().len();
        let st_meta = overlay
            .set_attr(
                &ws,
                &sess,
                "/sub/hello.txt",
                SetAttr {
                    mode: Some(0o600),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        assert_eq!(st_meta.mode, 0o600);
        assert_eq!(core.meta().list_objects().unwrap().len(), blobs_before_meta);
        assert_eq!(
            overlay.read_file(&ws, &sess, "/sub/hello.txt").unwrap().as_ref(),
            b"lower-hello"
        );

        // 2. Whiteout & OpaqueDir
        overlay.unlink(&ws, &sess, "/sub/remove_me.txt").unwrap();
        assert_eq!(
            overlay.stat(&ws, &sess, "/sub/remove_me.txt").unwrap_err(),
            FsError::NotFound
        );
        overlay.unlink(&ws, &sess, "/old_dir/inner.txt").unwrap();
        overlay.rmdir(&ws, &sess, "/old_dir").unwrap();
        overlay.mkdir(&ws, &sess, "/old_dir", 0o755, 11).unwrap();
        assert!(
            overlay
                .readdir(&ws, &sess, "/old_dir", None, 100)
                .unwrap()
                .entries
                .is_empty()
        );

        // 3. Extent Copy-up on 2 MiB lower file (only 1 new 4 KiB blob staged, stable inode preserved)
        let big_ino_before = overlay.lookup(&ws, &sess, "/big.bin").unwrap();
        let objects_before = core.meta().list_objects().unwrap().len();
        let h = overlay
            .open(&ws, &sess, "/big.bin", OpenFlags::read_write(), 0o644, 12)
            .unwrap();
        assert_eq!(h.inode_id, big_ino_before);
        let patch = vec![0xABu8; 4096];
        overlay
            .fast_path()
            .write_at_scoped(ws.id, sess.id, h.id, 4096, &patch)
            .unwrap();
        overlay
            .fast_path()
            .flush_scoped(ws.id, sess.id, h.id, 13)
            .unwrap();
        assert_eq!(overlay.lookup(&ws, &sess, "/big.bin").unwrap(), big_ino_before);
        assert_eq!(core.meta().list_objects().unwrap().len() - objects_before, 1);

        let head = overlay
            .fast_path()
            .read_at_scoped(ws.id, sess.id, h.id, 0, 8192)
            .unwrap();
        assert_eq!(&head[..4096], &vec![0x11u8; 4096][..]);
        assert_eq!(&head[4096..8192], &patch[..]);
        let tail = overlay
            .fast_path()
            .read_at_scoped(ws.id, sess.id, h.id, 2 * 1024 * 1024 - 64, 64)
            .unwrap();
        assert_eq!(tail.as_ref(), &vec![0x11u8; 64][..]);
        assert!(core.quota().usage(ws.id).exclusive_write_bytes <= 8192);

        // 4. Atomic apply_batch (INV-030)
        let err = overlay
            .apply_batch(
                &ws,
                &sess,
                vec![
                    BatchOp::CreateDir {
                        path: "/batch_dir".into(),
                        mode: 0o755,
                    },
                    BatchOp::WriteFile {
                        path: "/batch_dir/ok.txt".into(),
                        data: b"atomic".to_vec(),
                    },
                    BatchOp::Unlink {
                        path: "/nonexistent.txt".into(),
                    },
                ],
                14,
            )
            .unwrap_err();
        assert_eq!(err, FsError::NotFound);
        assert_eq!(
            overlay.stat(&ws, &sess, "/batch_dir").unwrap_err(),
            FsError::NotFound
        );

        overlay
            .apply_batch(
                &ws,
                &sess,
                vec![
                    BatchOp::CreateDir {
                        path: "/batch_dir".into(),
                        mode: 0o755,
                    },
                    BatchOp::WriteFile {
                        path: "/batch_dir/ok.txt".into(),
                        data: b"atomic".to_vec(),
                    },
                ],
                15,
            )
            .unwrap();
        assert_eq!(
            overlay.read_file(&ws, &sess, "/batch_dir/ok.txt").unwrap().as_ref(),
            b"atomic"
        );

        // 5. BranchEpoch ESTALE rollback (INV-029)
        core.ver().rollback(upper_br, base_commit, 16).unwrap();
        assert_eq!(
            overlay
                .fast_path()
                .read_at_scoped(ws.id, sess.id, h.id, 0, 16)
                .unwrap_err(),
            FsError::StaleEpoch
        );
        overlay.close_scoped(&ws, &sess, h.id, 17).unwrap();
        assert_eq!(
            overlay.read_file(&ws, &sess, "/sub/remove_me.txt").unwrap().as_ref(),
            b"gone"
        );
    }
}
