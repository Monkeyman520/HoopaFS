use proto_common::{FsError, FsResult};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub const IMAGE_MAGIC: [u8; 8] = *b"HPFS0001";
pub const FOOTER_MAGIC: [u8; 8] = *b"HPFEND01";
pub const BLOCK_SIZE: usize = 64 * 1024;
pub const FEATURE_MERKLE_BLAKE3: u64 = 1 << 0;
pub const KNOWN_REQUIRED_FEATURES: u64 = FEATURE_MERKLE_BLAKE3;
pub const MAX_MANIFEST_BYTES: u64 = 32 * 1024 * 1024;
pub const MAX_MERKLE_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_ENTRIES: usize = 1_000_000;
/// 8 + 4 + 8 + 8 + 4 + 6*8 + 32 + 4 = 116 bytes
pub const HEADER_SIZE: usize = 116;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageHeader {
    pub magic: [u8; 8],
    pub format_version: u32,
    pub required_features: u64,
    pub optional_features: u64,
    pub block_size: u32,
    pub manifest_offset: u64,
    pub manifest_len: u64,
    pub data_offset: u64,
    pub data_len: u64,
    pub merkle_offset: u64,
    pub merkle_len: u64,
    pub root_hash: [u8; 32],
    pub header_crc32c: u32,
}

impl ImageHeader {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(HEADER_SIZE);
        buf.extend_from_slice(&self.magic);
        buf.extend_from_slice(&self.format_version.to_le_bytes());
        buf.extend_from_slice(&self.required_features.to_le_bytes());
        buf.extend_from_slice(&self.optional_features.to_le_bytes());
        buf.extend_from_slice(&self.block_size.to_le_bytes());
        buf.extend_from_slice(&self.manifest_offset.to_le_bytes());
        buf.extend_from_slice(&self.manifest_len.to_le_bytes());
        buf.extend_from_slice(&self.data_offset.to_le_bytes());
        buf.extend_from_slice(&self.data_len.to_le_bytes());
        buf.extend_from_slice(&self.merkle_offset.to_le_bytes());
        buf.extend_from_slice(&self.merkle_len.to_le_bytes());
        buf.extend_from_slice(&self.root_hash);
        let crc = crc32fast::hash(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        debug_assert_eq!(buf.len(), HEADER_SIZE);
        buf
    }

    pub fn from_bytes(buf: &[u8], file_len: u64) -> FsResult<Self> {
        if buf.len() < HEADER_SIZE {
            return Err(FsError::CorruptionDetected("truncated image header".into()));
        }
        let expected_crc = u32::from_le_bytes(buf[112..116].try_into().unwrap());
        if crc32fast::hash(&buf[..112]) != expected_crc {
            return Err(FsError::CorruptionDetected("header CRC32C mismatch".into()));
        }
        let magic: [u8; 8] = buf[0..8].try_into().unwrap();
        if magic != IMAGE_MAGIC {
            return Err(FsError::CorruptionDetected("invalid image magic".into()));
        }
        let format_version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
        if format_version != 1 {
            return Err(FsError::CapabilityUnsupported(format!(
                "unsupported image format_version {format_version}"
            )));
        }
        let required_features = u64::from_le_bytes(buf[12..20].try_into().unwrap());
        let unknown_req = required_features & !KNOWN_REQUIRED_FEATURES;
        if unknown_req != 0 {
            return Err(FsError::CapabilityUnsupported(format!(
                "unknown required feature flags: {unknown_req:#x}"
            )));
        }
        let optional_features = u64::from_le_bytes(buf[20..28].try_into().unwrap());
        let block_size = u32::from_le_bytes(buf[28..32].try_into().unwrap());
        if block_size as usize != BLOCK_SIZE {
            return Err(FsError::InvalidArgument(format!(
                "unsupported block_size {block_size}"
            )));
        }

        let manifest_offset = u64::from_le_bytes(buf[32..40].try_into().unwrap());
        let manifest_len = u64::from_le_bytes(buf[40..48].try_into().unwrap());
        let data_offset = u64::from_le_bytes(buf[48..56].try_into().unwrap());
        let data_len = u64::from_le_bytes(buf[56..64].try_into().unwrap());
        let merkle_offset = u64::from_le_bytes(buf[64..72].try_into().unwrap());
        let merkle_len = u64::from_le_bytes(buf[72..80].try_into().unwrap());
        let root_hash: [u8; 32] = buf[80..112].try_into().unwrap();

        // Bounds & integer-overflow validation against resource bombs (`INV-026`)
        if manifest_len > MAX_MANIFEST_BYTES || merkle_len > MAX_MERKLE_BYTES {
            return Err(FsError::InvalidArgument("image metadata exceeds resource bomb limit".into()));
        }
        for (off, len, label) in [
            (manifest_offset, manifest_len, "manifest"),
            (data_offset, data_len, "data"),
            (merkle_offset, merkle_len, "merkle"),
        ] {
            let end = off
                .checked_add(len)
                .ok_or_else(|| FsError::InvalidArgument(format!("{label} integer overflow")))?;
            if off < HEADER_SIZE as u64 || end > file_len {
                return Err(FsError::CorruptionDetected(format!(
                    "{label} range [{off}..{end}) out of file bounds ({file_len})"
                )));
            }
        }

        Ok(Self {
            magic,
            format_version,
            required_features,
            optional_features,
            block_size,
            manifest_offset,
            manifest_len,
            data_offset,
            data_len,
            merkle_offset,
            merkle_len,
            root_hash,
            header_crc32c: expected_crc,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImageEntryKind {
    File,
    Dir,
    Symlink,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageFileEntry {
    pub path: String,
    pub kind: ImageEntryKind,
    pub mode: u32,
    pub size: u64,
    pub data_offset: u64,
    pub symlink_target: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageDiagnostic {
    pub code: String,
    pub path: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageManifest {
    pub entries: Vec<ImageFileEntry>,
    pub diagnostics: Vec<ImageDiagnostic>,
}

impl ImageManifest {
    pub fn validate(&self, data_len: u64) -> FsResult<()> {
        if self.entries.len() > MAX_ENTRIES {
            return Err(FsError::InvalidArgument("too many manifest entries".into()));
        }
        let mut seen_paths = HashSet::with_capacity(self.entries.len());
        for ent in &self.entries {
            validate_portable_path(&ent.path)?;
            if !seen_paths.insert(&ent.path) {
                return Err(FsError::CorruptionDetected(format!(
                    "duplicate manifest path {}",
                    ent.path
                )));
            }
            if ent.kind == ImageEntryKind::File {
                let end = ent
                    .data_offset
                    .checked_add(ent.size)
                    .ok_or_else(|| FsError::InvalidArgument("entry data_offset overflow".into()))?;
                if end > data_len {
                    return Err(FsError::CorruptionDetected(format!(
                        "entry {} exceeds image data_len",
                        ent.path
                    )));
                }
            }
            if let Some(ref tgt) = ent.symlink_target {
                if tgt == &ent.path {
                    return Err(FsError::InvalidArgument(format!(
                        "self-referential symlink cycle on {}",
                        ent.path
                    )));
                }
            }
        }
        Ok(())
    }
}

pub fn validate_portable_path(path: &str) -> FsResult<()> {
    if path.is_empty()
        || path.starts_with('/')
        || path.starts_with('\\')
        || path.contains('\0')
        || path.contains(':')
    {
        return Err(FsError::InvalidArgument(format!(
            "invalid/escaping portable path: {path}"
        )));
    }
    for seg in path.split(['/', '\\']) {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(FsError::InvalidArgument(format!(
                "path traversal component rejected: {path}"
            )));
        }
    }
    Ok(())
}
