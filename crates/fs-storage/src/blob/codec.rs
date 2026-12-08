use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, CipherSuite, CompressionAlgorithm, CompressionPolicy,
    EncryptionPolicy, FsError, FsResult, PhysicalLocation, PoolCapacityStats, ReserveClass,
    SegmentInfo,
};
use fs_crypto::aead::AeadCipher;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub const COMPRESSED_ENVELOPE_MAGIC: [u8; 4] = *b"HFSZ";
pub const COMPRESSED_ENVELOPE_HEADER_LEN: usize = 13; // magic(4) + tag(1) + raw_len(8)

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompressionTelemetry {
    pub logical_bytes_in: u64,
    pub physical_bytes_out: u64,
    pub compressed_blobs: u64,
    pub skipped_incompressible: u64,
    pub decompressed_reads: u64,
}

impl CompressionTelemetry {
    pub fn compression_ratio(&self) -> f64 {
        if self.physical_bytes_out == 0 {
            1.0
        } else {
            self.logical_bytes_in as f64 / self.physical_bytes_out as f64
        }
    }

    pub fn space_savings_pct(&self) -> f64 {
        if self.logical_bytes_in == 0 {
            0.0
        } else {
            let saved = self
                .logical_bytes_in
                .saturating_sub(self.physical_bytes_out) as f64;
            (saved / self.logical_bytes_in as f64) * 100.0
        }
    }
}

fn algo_to_tag(algo: CompressionAlgorithm) -> u8 {
    match algo {
        CompressionAlgorithm::None => 0,
        CompressionAlgorithm::Lz4 => 1,
        CompressionAlgorithm::Zstd => 2,
    }
}

fn tag_to_algo(tag: u8) -> FsResult<CompressionAlgorithm> {
    match tag {
        0 => Ok(CompressionAlgorithm::None),
        1 => Ok(CompressionAlgorithm::Lz4),
        2 => Ok(CompressionAlgorithm::Zstd),
        other => Err(FsError::IncompatibleFormat(format!(
            "unknown compression codec tag {}",
            other
        ))),
    }
}

/// Compresses `raw` using `policy` (`LZ4` / `Zstd`), skipping incompressible payloads automatically.
/// Returns `(encoded_bytes, effective_algorithm, skipped_as_incompressible)`.
pub fn compress_with_policy(
    raw: &[u8],
    policy: &CompressionPolicy,
) -> FsResult<(Vec<u8>, CompressionAlgorithm, bool)> {
    policy.validate()?;
    if !policy.is_enabled() || raw.len() < policy.min_compress_bytes {
        return Ok((raw.to_vec(), CompressionAlgorithm::None, false));
    }

    let compressed = match policy.algorithm {
        CompressionAlgorithm::None => return Ok((raw.to_vec(), CompressionAlgorithm::None, false)),
        CompressionAlgorithm::Lz4 => lz4_flex::compress_prepend_size(raw),
        CompressionAlgorithm::Zstd => zstd::stream::encode_all(raw, policy.zstd_level)
            .map_err(|e| FsError::Io(format!("zstd compress failed: {}", e)))?,
    };

    let stored_len = COMPRESSED_ENVELOPE_HEADER_LEN + compressed.len();
    if stored_len * 100 >= raw.len() * (policy.incompressible_ratio_pct as usize) {
        return Ok((raw.to_vec(), CompressionAlgorithm::None, true));
    }

    let mut out = Vec::with_capacity(stored_len);
    out.extend_from_slice(&COMPRESSED_ENVELOPE_MAGIC);
    out.push(algo_to_tag(policy.algorithm));
    out.extend_from_slice(&(raw.len() as u64).to_le_bytes());
    out.extend_from_slice(&compressed);
    Ok((out, policy.algorithm, false))
}

/// Decompresses an `HFSZ`-enveloped payload or returns raw bytes unchanged for uncompressed/skipped payloads.
pub fn decompress_if_enveloped(stored: &[u8]) -> FsResult<Bytes> {
    if stored.len() < COMPRESSED_ENVELOPE_HEADER_LEN || stored[..4] != COMPRESSED_ENVELOPE_MAGIC {
        return Ok(Bytes::copy_from_slice(stored));
    }
    let algo = tag_to_algo(stored[4])?;
    let raw_len = u64::from_le_bytes(stored[5..13].try_into().unwrap()) as usize;
    let payload = &stored[13..];
    match algo {
        CompressionAlgorithm::None => Ok(Bytes::copy_from_slice(payload)),
        CompressionAlgorithm::Lz4 => {
            let dec = lz4_flex::decompress_size_prepended(payload).map_err(|e| {
                FsError::CorruptionDetected(format!("lz4 decompress failed: {}", e))
            })?;
            if dec.len() != raw_len {
                return Err(FsError::CorruptionDetected(format!(
                    "lz4 decompressed len {} != expected {}",
                    dec.len(),
                    raw_len
                )));
            }
            Ok(Bytes::from(dec))
        }
        CompressionAlgorithm::Zstd => {
            let mut dec = Vec::with_capacity(raw_len);
            let mut decoder = zstd::stream::Decoder::new(payload).map_err(|e| {
                FsError::CorruptionDetected(format!("zstd decoder init failed: {}", e))
            })?;
            decoder.read_to_end(&mut dec).map_err(|e| {
                FsError::CorruptionDetected(format!("zstd decompress failed: {}", e))
            })?;
            if dec.len() != raw_len {
                return Err(FsError::CorruptionDetected(format!(
                    "zstd decompressed len {} != expected {}",
                    dec.len(),
                    raw_len
                )));
            }
            Ok(Bytes::from(dec))
        }
    }
}

/// Executes strict `Compress-then-Encrypt` (`ADR-0017`).
pub fn compress_then_encrypt(
    raw: &[u8],
    comp: &CompressionPolicy,
    enc: &EncryptionPolicy,
    master_key: &[u8; 32],
    nonce: &[u8],
    aad: &[u8],
) -> FsResult<(Vec<u8>, CompressionAlgorithm, bool)> {
    let (prepared, algo, skipped) = compress_with_policy(raw, comp)?;
    if !enc.is_encrypted() {
        return Ok((prepared, algo, skipped));
    }
    let ct = AeadCipher::new(enc.cipher).seal_raw(master_key, nonce, aad, &prepared)?;
    Ok((ct, algo, skipped))
}

/// Executes `Decrypt-then-Decompress` matching `compress_then_encrypt`.
pub fn decrypt_then_decompress(
    stored: &[u8],
    cipher: Option<CipherSuite>,
    master_key: Option<&[u8; 32]>,
    nonce: &[u8],
    aad: &[u8],
) -> FsResult<Bytes> {
    match (cipher, master_key) {
        (Some(c), Some(k)) => {
            let pt = AeadCipher::new(c).open_raw(k, nonce, aad, stored)?;
            decompress_if_enveloped(&pt)
        }
        _ => decompress_if_enveloped(stored),
    }
}

/// Transparent compression wrapper around any `BlobStore` (`PackSegmentStore`, `OpenDalBlobStore`, etc.).
pub struct CompressedBlobStore<B: BlobStore + ?Sized> {
    inner: Arc<B>,
    policy: CompressionPolicy,
    logical_bytes_in: AtomicU64,
    physical_bytes_out: AtomicU64,
    compressed_blobs: AtomicU64,
    skipped_incompressible: AtomicU64,
    decompressed_reads: AtomicU64,
    logical_lengths: Mutex<HashMap<(u64, u64, u64), u64>>,
}

impl<B: BlobStore + ?Sized> CompressedBlobStore<B> {
    pub fn new(inner: Arc<B>, policy: CompressionPolicy) -> FsResult<Self> {
        policy.validate()?;
        Ok(Self {
            inner,
            policy,
            logical_bytes_in: AtomicU64::new(0),
            physical_bytes_out: AtomicU64::new(0),
            compressed_blobs: AtomicU64::new(0),
            skipped_incompressible: AtomicU64::new(0),
            decompressed_reads: AtomicU64::new(0),
            logical_lengths: Mutex::new(HashMap::new()),
        })
    }

    pub fn inner(&self) -> &Arc<B> {
        &self.inner
    }

    pub fn policy(&self) -> &CompressionPolicy {
        &self.policy
    }

    pub fn telemetry(&self) -> CompressionTelemetry {
        CompressionTelemetry {
            logical_bytes_in: self.logical_bytes_in.load(Ordering::Relaxed),
            physical_bytes_out: self.physical_bytes_out.load(Ordering::Relaxed),
            compressed_blobs: self.compressed_blobs.load(Ordering::Relaxed),
            skipped_incompressible: self.skipped_incompressible.load(Ordering::Relaxed),
            decompressed_reads: self.decompressed_reads.load(Ordering::Relaxed),
        }
    }
}

impl<B: BlobStore + ?Sized> BlobStore for CompressedBlobStore<B> {
    fn capabilities(&self) -> BackendCapabilities {
        let mut caps = self.inner.capabilities();
        caps.supports_compression = true;
        caps
    }

    fn allocate_blob_id(&self) -> BlobId {
        self.inner.allocate_blob_id()
    }

    fn write_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let (encoded, algo, skipped) = compress_with_policy(data, &self.policy)?;
        let loc = self.inner.write_blob(blob_id, &encoded, reserve)?;
        self.logical_bytes_in
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        self.physical_bytes_out
            .fetch_add(encoded.len() as u64, Ordering::Relaxed);
        if algo != CompressionAlgorithm::None {
            self.compressed_blobs.fetch_add(1, Ordering::Relaxed);
        } else if skipped {
            self.skipped_incompressible.fetch_add(1, Ordering::Relaxed);
        }
        self.logical_lengths
            .lock()
            .insert((loc.segment_id, loc.offset, loc.location_gen.0), data.len() as u64);
        Ok(loc)
    }

    fn sync_staged(&self) -> FsResult<()> {
        self.inner.sync_staged()
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let raw = self.inner.read_blob(location)?;
        if raw.len() >= COMPRESSED_ENVELOPE_HEADER_LEN && raw[..4] == COMPRESSED_ENVELOPE_MAGIC {
            self.decompressed_reads.fetch_add(1, Ordering::Relaxed);
        }
        decompress_if_enveloped(&raw)
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        let full = self.read_blob(location)?;
        if offset >= full.len() as u64 || len == 0 {
            return Ok(Bytes::new());
        }
        let start = offset as usize;
        let end = start.saturating_add(len).min(full.len());
        Ok(full.slice(start..end))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        self.inner.verify_blob(location)?;
        let _ = self.read_blob(location)?;
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        self.logical_lengths
            .lock()
            .remove(&(location.segment_id, location.offset, location.location_gen.0));
        self.inner.delete_blob(location)
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        self.inner.capacity_stats()
    }

    fn list_segments(&self) -> FsResult<Vec<SegmentInfo>> {
        self.inner.list_segments()
    }

    fn remove_segment(&self, segment_id: u64) -> FsResult<()> {
        self.inner.remove_segment(segment_id)
    }
}
