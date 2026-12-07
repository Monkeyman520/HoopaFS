use serde::{Deserialize, Serialize};

use crate::error::{FsError, FsResult};

pub const FORMAT_HEADER_LEN: usize = 40;

pub const MAGIC_WAL: [u8; 8] = *b"HFSWAL01";
pub const MAGIC_CKPT: [u8; 8] = *b"HFSCKP01";
pub const MAGIC_PACK: [u8; 8] = *b"HFSPCK01";
pub const MAGIC_DUAL: [u8; 8] = *b"HFSDUA01";
pub const MAGIC_DIR: [u8; 8] = *b"HFSDIR01";
pub const MAGIC_REDB: [u8; 8] = *b"HFSRDB01";
pub const MAGIC_PFS: [u8; 8] = *b"HPFS0001";
pub const MAGIC_PFS_FOOTER: [u8; 8] = *b"HPFEND01";
pub const MAGIC_BACKUP: [u8; 8] = *b"HFSBAK01";
pub const PFS_BLOCK_SIZE: usize = 64 * 1024;

pub const CURRENT_FORMAT_VERSION: u32 = 1;

/// Unified FMT-001 versioned header with feature masks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormatHeader {
    pub magic: [u8; 8],
    pub format_version: u32,
    pub compat_features: u64,
    pub incompat_features: u64,
    pub ro_compat_features: u64,
    pub header_crc32c: u32,
}

impl FormatHeader {
    pub fn new(
        magic: [u8; 8],
        format_version: u32,
        compat_features: u64,
        incompat_features: u64,
        ro_compat_features: u64,
    ) -> Self {
        let mut h = Self {
            magic,
            format_version,
            compat_features,
            incompat_features,
            ro_compat_features,
            header_crc32c: 0,
        };
        h.header_crc32c = h.compute_crc();
        h
    }

    pub fn compute_crc(&self) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&self.magic);
        hasher.update(&self.format_version.to_le_bytes());
        hasher.update(&self.compat_features.to_le_bytes());
        hasher.update(&self.incompat_features.to_le_bytes());
        hasher.update(&self.ro_compat_features.to_le_bytes());
        hasher.finalize()
    }

    pub fn encode(&self) -> [u8; FORMAT_HEADER_LEN] {
        let mut buf = [0u8; FORMAT_HEADER_LEN];
        buf[0..8].copy_from_slice(&self.magic);
        buf[8..12].copy_from_slice(&self.format_version.to_le_bytes());
        buf[12..20].copy_from_slice(&self.compat_features.to_le_bytes());
        buf[20..28].copy_from_slice(&self.incompat_features.to_le_bytes());
        buf[28..36].copy_from_slice(&self.ro_compat_features.to_le_bytes());
        let crc = self.compute_crc();
        buf[36..40].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(bytes: &[u8]) -> FsResult<Self> {
        if bytes.len() < FORMAT_HEADER_LEN {
            return Err(FsError::IncompatibleFormat(format!(
                "header too short: {} < {}",
                bytes.len(),
                FORMAT_HEADER_LEN
            )));
        }
        let mut magic = [0u8; 8];
        magic.copy_from_slice(&bytes[0..8]);
        let format_version = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        let compat_features = u64::from_le_bytes(bytes[12..20].try_into().unwrap());
        let incompat_features = u64::from_le_bytes(bytes[20..28].try_into().unwrap());
        let ro_compat_features = u64::from_le_bytes(bytes[28..36].try_into().unwrap());
        let stored_crc = u32::from_le_bytes(bytes[36..40].try_into().unwrap());

        let header = Self {
            magic,
            format_version,
            compat_features,
            incompat_features,
            ro_compat_features,
            header_crc32c: stored_crc,
        };
        if header.compute_crc() != stored_crc {
            return Err(FsError::CorruptionDetected(
                "format header crc32c mismatch".into(),
            ));
        }
        Ok(header)
    }

    pub fn validate(
        &self,
        expected_magic: [u8; 8],
        supported_version: u32,
        known_incompat_mask: u64,
    ) -> FsResult<()> {
        if self.magic != expected_magic {
            return Err(FsError::IncompatibleFormat(format!(
                "unexpected magic {:?}, expected {:?}",
                self.magic, expected_magic
            )));
        }
        if self.format_version == 0 || self.format_version > supported_version {
            return Err(FsError::IncompatibleFormat(format!(
                "unsupported format version {} (max supported {})",
                self.format_version, supported_version
            )));
        }
        let unknown_incompat = self.incompat_features & !known_incompat_mask;
        if unknown_incompat != 0 {
            return Err(FsError::IncompatibleFormat(format!(
                "unsupported incompat_features bitmask: 0x{:016x}",
                unknown_incompat
            )));
        }
        Ok(())
    }
}
