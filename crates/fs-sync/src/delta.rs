use std::collections::HashMap;

use fs_core::{FsError, FsResult};
use serde::{Deserialize, Serialize};

/// Default minimum FastCDC chunk size (16 KiB, `SYN-012`).
pub const FASTCDC_MIN_SIZE_DEFAULT: usize = 16 * 1024;
/// Default average FastCDC chunk size (64 KiB, `SYN-012`).
pub const FASTCDC_AVG_SIZE_DEFAULT: usize = 64 * 1024;
/// Default maximum FastCDC chunk size (256 KiB, `SYN-012`).
pub const FASTCDC_MAX_SIZE_DEFAULT: usize = 256 * 1024;

/// Minimum standard rsync rolling block size (4 KiB, `SYN-008`).
pub const RSYNC_MIN_BLOCK_SIZE: usize = 4 * 1024;
/// Default rsync rolling block size (16 KiB, `SYN-008`).
pub const RSYNC_DEFAULT_BLOCK_SIZE: usize = 16 * 1024;
/// Maximum standard rsync rolling block size (64 KiB, `SYN-008`).
pub const RSYNC_MAX_BLOCK_SIZE: usize = 64 * 1024;
/// Default maximum literal delta frame payload (256 KiB, `SYN-008`).
pub const RSYNC_DEFAULT_MAX_FRAME_BYTES: usize = 256 * 1024;

/// Deterministic 256-entry Gear hash table generated via splitmix64.
const fn build_gear_table() -> [u64; 256] {
    let mut table = [0u64; 256];
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut i = 0;
    while i < 256 {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        table[i] = z;
        i += 1;
    }
    table
}

const GEAR_TABLE: [u64; 256] = build_gear_table();

/// Configuration for Gear-based FastCDC content-defined chunking (`SYN-012`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FastCdcConfig {
    pub min_size: usize,
    pub avg_size: usize,
    pub max_size: usize,
}

impl Default for FastCdcConfig {
    fn default() -> Self {
        Self {
            min_size: FASTCDC_MIN_SIZE_DEFAULT,
            avg_size: FASTCDC_AVG_SIZE_DEFAULT,
            max_size: FASTCDC_MAX_SIZE_DEFAULT,
        }
    }
}

impl FastCdcConfig {
    pub fn new(min_size: usize, avg_size: usize, max_size: usize) -> FsResult<Self> {
        let cfg = Self {
            min_size,
            avg_size,
            max_size,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> FsResult<()> {
        if self.min_size == 0 {
            return Err(FsError::InvalidArgument(
                "FastCDC min_size must be > 0".into(),
            ));
        }
        if self.min_size > self.avg_size || self.avg_size > self.max_size {
            return Err(FsError::InvalidArgument(
                "FastCDC requires 0 < min_size <= avg_size <= max_size".into(),
            ));
        }
        Ok(())
    }
}

/// Content-defined chunk metadata emitted by [`FastCdcChunker`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FastCdcChunk {
    pub offset: u64,
    pub length: usize,
    pub hash: [u8; 32],
}

/// Deterministic Gear-rolling-hash FastCDC chunker (`SYN-012`).
#[derive(Debug, Clone)]
pub struct FastCdcChunker {
    config: FastCdcConfig,
    mask_s: u64,
    mask_l: u64,
}

impl FastCdcChunker {
    pub fn new(config: FastCdcConfig) -> FsResult<Self> {
        config.validate()?;
        let bits = (usize::BITS - config.avg_size.leading_zeros())
            .saturating_sub(1)
            .clamp(4, 30);
        // Shift mask into upper-middle bits so cut decisions depend on ~32+ trailing bytes.
        let s_bits = (bits + 1).min(31);
        let l_bits = bits.saturating_sub(1).max(2);
        let mask_s = ((1u64 << s_bits) - 1) << 24;
        let mask_l = ((1u64 << l_bits) - 1) << 24;
        Ok(Self {
            config,
            mask_s,
            mask_l,
        })
    }

    pub fn config(&self) -> &FastCdcConfig {
        &self.config
    }

    /// Splits `data` deterministically into content-defined `(offset, length, blake3_hash)` chunks.
    pub fn chunk(&self, data: &[u8]) -> Vec<FastCdcChunk> {
        let mut chunks = Vec::new();
        if data.is_empty() {
            return chunks;
        }

        let total = data.len();
        let mut start = 0usize;
        while start < total {
            let remaining = total - start;
            if remaining <= self.config.min_size {
                let slice = &data[start..total];
                chunks.push(FastCdcChunk {
                    offset: start as u64,
                    length: slice.len(),
                    hash: *blake3::hash(slice).as_bytes(),
                });
                break;
            }

            let max_end = remaining.min(self.config.max_size);
            let center = self.config.avg_size.min(max_end);
            let mut pos = self.config.min_size.min(max_end);

            // Warm up rolling fingerprint across up to 48 bytes before `pos` so cut points
            // depend only on local context around the boundary.
            let warmup_start = pos.saturating_sub(48);
            let mut fp: u64 = 0;
            for &b in &data[start + warmup_start..start + pos] {
                fp = (fp << 1).wrapping_add(GEAR_TABLE[b as usize]);
            }

            let mut cut = max_end;
            while pos < center {
                fp = (fp << 1).wrapping_add(GEAR_TABLE[data[start + pos] as usize]);
                pos += 1;
                if (fp & self.mask_s) == 0 {
                    cut = pos;
                    break;
                }
            }
            if cut == max_end {
                while pos < max_end {
                    fp = (fp << 1).wrapping_add(GEAR_TABLE[data[start + pos] as usize]);
                    pos += 1;
                    if (fp & self.mask_l) == 0 {
                        cut = pos;
                        break;
                    }
                }
            }

            let end = start + cut;
            let slice = &data[start..end];
            chunks.push(FastCdcChunk {
                offset: start as u64,
                length: slice.len(),
                hash: *blake3::hash(slice).as_bytes(),
            });
            start = end;
        }

        chunks
    }
}

/// Operation in a FastCDC delta stream (`SYN-012`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FastCdcDeltaOp {
    CopyChunk {
        base_offset: u64,
        length: usize,
        hash: [u8; 32],
    },
    LiteralChunk {
        hash: [u8; 32],
        data: Vec<u8>,
    },
}

/// FastCDC delta payload reconstructing `target` from `base` chunks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FastCdcDelta {
    pub target_size: u64,
    pub ops: Vec<FastCdcDeltaOp>,
    pub reused_bytes: u64,
    pub literal_bytes: u64,
}

impl FastCdcDelta {
    pub fn wire_payload_bytes(&self) -> u64 {
        self.literal_bytes
    }
}

/// Computes a FastCDC delta between `base` and `target` bytes (`SYN-012`).
pub fn compute_fastcdc_delta(
    base: &[u8],
    target: &[u8],
    config: &FastCdcConfig,
) -> FsResult<FastCdcDelta> {
    let chunker = FastCdcChunker::new(*config)?;
    let base_chunks = chunker.chunk(base);
    compute_fastcdc_delta_from_chunks(&base_chunks, target, config)
}

/// Computes a FastCDC delta against precomputed `base_chunks` without needing `base` bytes locally.
pub fn compute_fastcdc_delta_from_chunks(
    base_chunks: &[FastCdcChunk],
    target: &[u8],
    config: &FastCdcConfig,
) -> FsResult<FastCdcDelta> {
    let chunker = FastCdcChunker::new(*config)?;
    let mut base_by_hash: HashMap<[u8; 32], &FastCdcChunk> =
        HashMap::with_capacity(base_chunks.len());
    for c in base_chunks {
        base_by_hash.entry(c.hash).or_insert(c);
    }

    let target_chunks = chunker.chunk(target);
    let mut ops = Vec::with_capacity(target_chunks.len());
    let mut reused_bytes = 0u64;
    let mut literal_bytes = 0u64;

    for tc in target_chunks {
        if let Some(bc) = base_by_hash.get(&tc.hash) {
            if bc.length == tc.length {
                reused_bytes = reused_bytes.saturating_add(tc.length as u64);
                ops.push(FastCdcDeltaOp::CopyChunk {
                    base_offset: bc.offset,
                    length: bc.length,
                    hash: tc.hash,
                });
                continue;
            }
        }
        let start = tc.offset as usize;
        let end = start + tc.length;
        literal_bytes = literal_bytes.saturating_add(tc.length as u64);
        ops.push(FastCdcDeltaOp::LiteralChunk {
            hash: tc.hash,
            data: target[start..end].to_vec(),
        });
    }

    Ok(FastCdcDelta {
        target_size: target.len() as u64,
        ops,
        reused_bytes,
        literal_bytes,
    })
}

/// Reconstructs target bytes from `base` and `delta`, verifying every chunk's BLAKE3 hash (`SYN-012`).
pub fn apply_fastcdc_delta(base: &[u8], delta: &FastCdcDelta) -> FsResult<Vec<u8>> {
    let expected_size = usize::try_from(delta.target_size).map_err(|_| {
        FsError::InvalidArgument("FastCDC target_size exceeds addressable usize".into())
    })?;
    let mut out = Vec::with_capacity(expected_size);

    for op in &delta.ops {
        match op {
            FastCdcDeltaOp::CopyChunk {
                base_offset,
                length,
                hash,
            } => {
                let start = usize::try_from(*base_offset).map_err(|_| {
                    FsError::InvalidArgument("FastCDC copy offset overflows usize".into())
                })?;
                let end = start.checked_add(*length).ok_or_else(|| {
                    FsError::InvalidArgument("FastCDC copy range overflows usize".into())
                })?;
                if end > base.len() {
                    return Err(FsError::CorruptionDetected(format!(
                        "FastCDC copy range {start}..{end} out of bounds for base len {}",
                        base.len()
                    )));
                }
                let slice = &base[start..end];
                if blake3::hash(slice).as_bytes() != hash {
                    return Err(FsError::CorruptionDetected(
                        "FastCDC base chunk BLAKE3 digest mismatch".into(),
                    ));
                }
                out.extend_from_slice(slice);
            }
            FastCdcDeltaOp::LiteralChunk { hash, data } => {
                if blake3::hash(data).as_bytes() != hash {
                    return Err(FsError::CorruptionDetected(
                        "FastCDC literal chunk BLAKE3 digest mismatch".into(),
                    ));
                }
                out.extend_from_slice(data);
            }
        }
    }

    if out.len() as u64 != delta.target_size {
        return Err(FsError::CorruptionDetected(format!(
            "FastCDC reconstructed size {} != expected {}",
            out.len(),
            delta.target_size
        )));
    }
    Ok(out)
}

/// Configuration for rsync-like rolling-checksum delta transfer (`SYN-008`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RsyncDeltaConfig {
    pub block_size: usize,
    pub max_frame_bytes: usize,
}

impl Default for RsyncDeltaConfig {
    fn default() -> Self {
        Self {
            block_size: RSYNC_DEFAULT_BLOCK_SIZE,
            max_frame_bytes: RSYNC_DEFAULT_MAX_FRAME_BYTES,
        }
    }
}

impl RsyncDeltaConfig {
    pub fn new(block_size: usize, max_frame_bytes: usize) -> FsResult<Self> {
        let cfg = Self {
            block_size,
            max_frame_bytes,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> FsResult<()> {
        if !(RSYNC_MIN_BLOCK_SIZE..=RSYNC_MAX_BLOCK_SIZE).contains(&self.block_size) {
            return Err(FsError::InvalidArgument(format!(
                "rsync block_size {} must be within {}..={}",
                self.block_size, RSYNC_MIN_BLOCK_SIZE, RSYNC_MAX_BLOCK_SIZE
            )));
        }
        if self.max_frame_bytes < self.block_size {
            return Err(FsError::InvalidArgument(
                "rsync max_frame_bytes must be >= block_size".into(),
            ));
        }
        Ok(())
    }
}

/// Block signature for a single block of the target's base file (`SYN-008`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RsyncBlockSignature {
    pub index: u64,
    pub offset: u64,
    pub len: usize,
    pub weak: u32,
    pub strong: [u8; 32],
}

/// Operation in an rsync-style delta stream (`SYN-008`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeltaOp {
    CopyBlock {
        offset: u64,
        len: usize,
        strong: [u8; 32],
    },
    Literal(Vec<u8>),
}

/// Adler32-style (`mod 65536`) rolling weak checksum for O(1) sliding window updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RsyncWeakChecksum {
    s1: u16,
    s2: u16,
    window_len: u16,
}

impl RsyncWeakChecksum {
    pub fn compute(window: &[u8]) -> Self {
        let mut s1: u16 = 0;
        let mut s2: u16 = 0;
        for &b in window {
            s1 = s1.wrapping_add(b as u16);
            s2 = s2.wrapping_add(s1);
        }
        Self {
            s1,
            s2,
            window_len: window.len() as u16,
        }
    }

    #[inline]
    pub fn roll(&mut self, out_byte: u8, in_byte: u8) {
        let out_u16 = out_byte as u16;
        let in_u16 = in_byte as u16;
        self.s1 = self.s1.wrapping_sub(out_u16).wrapping_add(in_u16);
        self.s2 = self
            .s2
            .wrapping_sub(self.window_len.wrapping_mul(out_u16))
            .wrapping_add(self.s1);
    }

    #[inline]
    pub fn digest(&self) -> u32 {
        ((self.s2 as u32) << 16) | (self.s1 as u32)
    }
}

/// Rsync-like rolling-checksum + BLAKE3 strong signature delta engine (`SYN-008`).
pub struct RsyncRollingDelta;

impl RsyncRollingDelta {
    /// Computes weak + BLAKE3 strong block signatures for `base` (`SYN-008`).
    pub fn compute_signatures(
        base: &[u8],
        config: &RsyncDeltaConfig,
    ) -> FsResult<Vec<RsyncBlockSignature>> {
        config.validate()?;
        let mut sigs = Vec::new();
        if base.is_empty() {
            return Ok(sigs);
        }

        for (idx, chunk) in base.chunks(config.block_size).enumerate() {
            let offset = (idx * config.block_size) as u64;
            let weak = RsyncWeakChecksum::compute(chunk).digest();
            let strong = *blake3::hash(chunk).as_bytes();
            sigs.push(RsyncBlockSignature {
                index: idx as u64,
                offset,
                len: chunk.len(),
                weak,
                strong,
            });
        }
        Ok(sigs)
    }

    /// Computes a bounded `Vec<DeltaOp>` transforming `base` (via `base_sigs`) into `target`.
    pub fn compute_delta(
        base_sigs: &[RsyncBlockSignature],
        target: &[u8],
        config: &RsyncDeltaConfig,
    ) -> FsResult<Vec<DeltaOp>> {
        config.validate()?;
        if target.is_empty() {
            return Ok(Vec::new());
        }

        let mut full_map: HashMap<u32, Vec<&RsyncBlockSignature>> = HashMap::new();
        let mut partial_map: HashMap<(u32, usize), Vec<&RsyncBlockSignature>> = HashMap::new();
        for sig in base_sigs {
            if sig.len == config.block_size {
                full_map.entry(sig.weak).or_default().push(sig);
            } else if sig.len > 0 {
                partial_map
                    .entry((sig.weak, sig.len))
                    .or_default()
                    .push(sig);
            }
        }

        let mut ops = Vec::new();
        let mut literal_buf = Vec::new();
        let mut pos = 0usize;
        let mut rolling: Option<RsyncWeakChecksum> = None;

        while pos < target.len() {
            let remaining = target.len() - pos;
            if remaining >= config.block_size {
                let ck = match rolling {
                    Some(c) => c,
                    None => RsyncWeakChecksum::compute(&target[pos..pos + config.block_size]),
                };
                let weak = ck.digest();
                if let Some(cands) = full_map.get(&weak) {
                    let window = &target[pos..pos + config.block_size];
                    let strong = *blake3::hash(window).as_bytes();
                    if let Some(matched) = cands.iter().find(|s| s.strong == strong) {
                        flush_literal(&mut literal_buf, config.max_frame_bytes, &mut ops);
                        ops.push(DeltaOp::CopyBlock {
                            offset: matched.offset,
                            len: matched.len,
                            strong: matched.strong,
                        });
                        pos += config.block_size;
                        rolling = None;
                        continue;
                    }
                }

                // No match at `pos`; emit literal byte and slide rolling checksum by 1 byte.
                literal_buf.push(target[pos]);
                if literal_buf.len() >= config.max_frame_bytes {
                    flush_literal(&mut literal_buf, config.max_frame_bytes, &mut ops);
                }
                if pos + config.block_size < target.len() {
                    let mut next = ck;
                    next.roll(target[pos], target[pos + config.block_size]);
                    rolling = Some(next);
                } else {
                    rolling = None;
                }
                pos += 1;
            } else {
                // Check trailing partial block match (e.g., matching unmodified file tail).
                if !partial_map.is_empty() {
                    let tail_weak = RsyncWeakChecksum::compute(&target[pos..]).digest();
                    if let Some(cands) = partial_map.get(&(tail_weak, remaining)) {
                        let strong = *blake3::hash(&target[pos..]).as_bytes();
                        if let Some(matched) = cands.iter().find(|s| s.strong == strong) {
                            flush_literal(&mut literal_buf, config.max_frame_bytes, &mut ops);
                            ops.push(DeltaOp::CopyBlock {
                                offset: matched.offset,
                                len: matched.len,
                                strong: matched.strong,
                            });
                            break;
                        }
                    }
                }
                literal_buf.extend_from_slice(&target[pos..]);
                break;
            }
        }

        flush_literal(&mut literal_buf, config.max_frame_bytes, &mut ops);
        Ok(ops)
    }

    /// Convenience helper computing signatures on `base` and delta to `target`.
    pub fn compute_delta_from_bytes(
        base: &[u8],
        target: &[u8],
        config: &RsyncDeltaConfig,
    ) -> FsResult<Vec<DeltaOp>> {
        let sigs = Self::compute_signatures(base, config)?;
        Self::compute_delta(&sigs, target, config)
    }
}

fn flush_literal(buf: &mut Vec<u8>, max_frame_bytes: usize, ops: &mut Vec<DeltaOp>) {
    if buf.is_empty() {
        return;
    }
    for chunk in buf.chunks(max_frame_bytes) {
        ops.push(DeltaOp::Literal(chunk.to_vec()));
    }
    buf.clear();
}

/// Counts literal payload bytes inside a `DeltaOp` sequence.
pub fn delta_ops_literal_bytes(ops: &[DeltaOp]) -> u64 {
    ops.iter()
        .map(|op| match op {
            DeltaOp::Literal(v) => v.len() as u64,
            DeltaOp::CopyBlock { .. } => 0,
        })
        .sum()
}

/// Counts copied bytes inside a `DeltaOp` sequence.
pub fn delta_ops_copied_bytes(ops: &[DeltaOp]) -> u64 {
    ops.iter()
        .map(|op| match op {
            DeltaOp::CopyBlock { len, .. } => *len as u64,
            DeltaOp::Literal(_) => 0,
        })
        .sum()
}

/// Reconstructs target bytes from `base` and `ops`, enforcing `max_frame_bytes` and verifying
/// BLAKE3 strong block hashes (`SYN-008`).
pub fn apply_delta_ops(
    base: &[u8],
    ops: &[DeltaOp],
    max_frame_bytes: usize,
) -> FsResult<Vec<u8>> {
    let mut out = Vec::new();
    for op in ops {
        match op {
            DeltaOp::CopyBlock {
                offset,
                len,
                strong,
            } => {
                let start = usize::try_from(*offset).map_err(|_| {
                    FsError::InvalidArgument("delta copy offset overflows usize".into())
                })?;
                let end = start.checked_add(*len).ok_or_else(|| {
                    FsError::InvalidArgument("delta copy range overflows usize".into())
                })?;
                if end > base.len() {
                    return Err(FsError::CorruptionDetected(format!(
                        "delta copy range {start}..{end} out of bounds for base len {}",
                        base.len()
                    )));
                }
                let slice = &base[start..end];
                if blake3::hash(slice).as_bytes() != strong {
                    return Err(FsError::CorruptionDetected(
                        "rsync CopyBlock strong BLAKE3 digest mismatch".into(),
                    ));
                }
                out.extend_from_slice(slice);
            }
            DeltaOp::Literal(bytes) => {
                if bytes.len() > max_frame_bytes {
                    return Err(FsError::InvalidArgument(format!(
                        "rsync literal frame {} exceeds max_frame_bytes {}",
                        bytes.len(),
                        max_frame_bytes
                    )));
                }
                out.extend_from_slice(bytes);
            }
        }
    }
    Ok(out)
}
