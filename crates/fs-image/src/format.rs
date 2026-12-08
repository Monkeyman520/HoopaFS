use fs_core::{
    BranchId, BranchMeta, CommitId, CommitNode, CompressionAlgorithm, CompressionPolicy, FsError,
    FsResult, MAGIC_PFS, MAGIC_PFS_FOOTER, PFS_BLOCK_SIZE as CORE_PFS_BLOCK_SIZE, PoolId,
    PortabilityProfile, SnapshotId, SnapshotMeta, SyncAnchor, VolumeId, WorkspaceId, XattrLimits,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

use crate::merkle::MerkleTree;

pub const PFS_HEADER_SIZE: usize = 176;
pub const PFS_FOOTER_SIZE: usize = 72;
pub const PFS_BLOCK_SIZE: usize = CORE_PFS_BLOCK_SIZE;
pub const PFS_FORMAT_VERSION: u32 = 1;

pub const FEATURE_COMPAT_HARDLINK_XATTR: u64 = 1 << 0;
pub const FEATURE_MERKLE_BLAKE3: u64 = 1 << 0;
/// Reserved P1 incompat/ro_compat feature flags (must remain unset in P0).
pub const FEATURE_P1_COMPRESSED: u64 = 1 << 1;
pub const FEATURE_P1_ENCRYPTED: u64 = 1 << 2;
pub const FEATURE_P1_INCREMENTAL: u64 = 1 << 3;

pub const KNOWN_INCOMPAT_FEATURES: u64 =
    FEATURE_MERKLE_BLAKE3 | FEATURE_P1_COMPRESSED | FEATURE_P1_ENCRYPTED;
pub const KNOWN_RO_COMPAT_FEATURES: u64 = 0;

pub const CRYPTO_FLAG_NONE: u32 = 0;
pub const CRYPTO_FLAG_FULL_ENCRYPTION: u32 = 1 << 0;
pub const KNOWN_CRYPTO_BOOTSTRAP_FLAGS: u32 = CRYPTO_FLAG_FULL_ENCRYPTION;
pub const PFS_CRYPTO_BOOTSTRAP_VERSION: u32 = 1;
pub const PFS_CRYPTO_BOOTSTRAP_MAGIC: [u8; 4] = *b"PFSC";
pub const PFS_CRYPTO_BOOTSTRAP_HEADER_LEN: usize = 8;
pub const MAX_CRYPTO_BOOTSTRAP_LEN: usize = 16 * 1024 * 1024;
pub const PFS_AEAD_TAG_LEN: usize = fs_crypto::AEAD_TAG_LEN;
pub const PFS_ENCRYPTED_BLOCK_STRIDE: usize = PFS_BLOCK_SIZE + PFS_AEAD_TAG_LEN;

pub const MAX_MANIFEST_LEN: u64 = 64 * 1024 * 1024;
pub const MAX_METADATA_LEN: u64 = 256 * 1024 * 1024;
pub const MAX_MERKLE_LEN: u64 = 64 * 1024 * 1024;

/// Fixed 176-byte versioned `.pfs` header (`FMT-001`, `ADR-0006`, `ADR-0014`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsHeader {
    pub magic: [u8; 8],
    pub format_version: u32,
    pub compat_features: u64,
    pub incompat_features: u64,
    pub ro_compat_features: u64,
    pub block_size: u32,
    pub crypto_bootstrap_flags: u32,
    pub manifest_offset: u64,
    pub manifest_len: u64,
    pub metadata_offset: u64,
    pub metadata_len: u64,
    pub data_offset: u64,
    pub data_len: u64,
    pub merkle_offset: u64,
    pub merkle_len: u64,
    pub root_hash: [u8; 32],
    pub metadata_hash: [u8; 32],
    pub header_crc32c: u32,
}

impl PfsHeader {
    pub fn compute_crc(&self) -> u32 {
        let raw = self.encode_without_crc();
        crc32fast::hash(&raw[..PFS_HEADER_SIZE - 4])
    }

    fn encode_without_crc(&self) -> [u8; PFS_HEADER_SIZE] {
        let mut buf = [0u8; PFS_HEADER_SIZE];
        buf[0..8].copy_from_slice(&self.magic);
        buf[8..12].copy_from_slice(&self.format_version.to_le_bytes());
        buf[12..20].copy_from_slice(&self.compat_features.to_le_bytes());
        buf[20..28].copy_from_slice(&self.incompat_features.to_le_bytes());
        buf[28..36].copy_from_slice(&self.ro_compat_features.to_le_bytes());
        buf[36..40].copy_from_slice(&self.block_size.to_le_bytes());
        buf[40..44].copy_from_slice(&self.crypto_bootstrap_flags.to_le_bytes());
        buf[44..52].copy_from_slice(&self.manifest_offset.to_le_bytes());
        buf[52..60].copy_from_slice(&self.manifest_len.to_le_bytes());
        buf[60..68].copy_from_slice(&self.metadata_offset.to_le_bytes());
        buf[68..76].copy_from_slice(&self.metadata_len.to_le_bytes());
        buf[76..84].copy_from_slice(&self.data_offset.to_le_bytes());
        buf[84..92].copy_from_slice(&self.data_len.to_le_bytes());
        buf[92..100].copy_from_slice(&self.merkle_offset.to_le_bytes());
        buf[100..108].copy_from_slice(&self.merkle_len.to_le_bytes());
        buf[108..140].copy_from_slice(&self.root_hash);
        buf[140..172].copy_from_slice(&self.metadata_hash);
        buf
    }

    pub fn to_bytes(&self) -> [u8; PFS_HEADER_SIZE] {
        let mut buf = self.encode_without_crc();
        let crc = crc32fast::hash(&buf[..PFS_HEADER_SIZE - 4]);
        buf[172..176].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn from_bytes(bytes: &[u8]) -> FsResult<Self> {
        if bytes.len() < PFS_HEADER_SIZE {
            return Err(FsError::IncompatibleFormat(format!(
                "pfs header truncated: {} < {}",
                bytes.len(),
                PFS_HEADER_SIZE
            )));
        }
        let mut magic = [0u8; 8];
        magic.copy_from_slice(&bytes[0..8]);
        let stored_crc = u32::from_le_bytes(bytes[172..176].try_into().unwrap());
        let computed_crc = crc32fast::hash(&bytes[..PFS_HEADER_SIZE - 4]);
        if stored_crc != computed_crc {
            return Err(FsError::CorruptionDetected(
                "pfs header crc32c mismatch".into(),
            ));
        }
        let mut root_hash = [0u8; 32];
        root_hash.copy_from_slice(&bytes[108..140]);
        let mut metadata_hash = [0u8; 32];
        metadata_hash.copy_from_slice(&bytes[140..172]);

        Ok(Self {
            magic,
            format_version: u32::from_le_bytes(bytes[8..12].try_into().unwrap()),
            compat_features: u64::from_le_bytes(bytes[12..20].try_into().unwrap()),
            incompat_features: u64::from_le_bytes(bytes[20..28].try_into().unwrap()),
            ro_compat_features: u64::from_le_bytes(bytes[28..36].try_into().unwrap()),
            block_size: u32::from_le_bytes(bytes[36..40].try_into().unwrap()),
            crypto_bootstrap_flags: u32::from_le_bytes(bytes[40..44].try_into().unwrap()),
            manifest_offset: u64::from_le_bytes(bytes[44..52].try_into().unwrap()),
            manifest_len: u64::from_le_bytes(bytes[52..60].try_into().unwrap()),
            metadata_offset: u64::from_le_bytes(bytes[60..68].try_into().unwrap()),
            metadata_len: u64::from_le_bytes(bytes[68..76].try_into().unwrap()),
            data_offset: u64::from_le_bytes(bytes[76..84].try_into().unwrap()),
            data_len: u64::from_le_bytes(bytes[84..92].try_into().unwrap()),
            merkle_offset: u64::from_le_bytes(bytes[92..100].try_into().unwrap()),
            merkle_len: u64::from_le_bytes(bytes[100..108].try_into().unwrap()),
            root_hash,
            metadata_hash,
            header_crc32c: stored_crc,
        })
    }

    pub fn validate(&self, file_len: u64) -> FsResult<()> {
        if self.magic != MAGIC_PFS {
            return Err(FsError::IncompatibleFormat(format!(
                "invalid pfs magic: {:?}",
                self.magic
            )));
        }
        if self.format_version == 0 || self.format_version > PFS_FORMAT_VERSION {
            return Err(FsError::IncompatibleFormat(format!(
                "unsupported pfs format_version {}",
                self.format_version
            )));
        }
        let unknown_incompat = self.incompat_features & !KNOWN_INCOMPAT_FEATURES;
        if unknown_incompat != 0 {
            return Err(FsError::IncompatibleFormat(format!(
                "unsupported pfs incompat_features 0x{unknown_incompat:016x}"
            )));
        }
        if (self.incompat_features & FEATURE_MERKLE_BLAKE3) == 0 {
            return Err(FsError::IncompatibleFormat(
                "missing required FEATURE_MERKLE_BLAKE3 flag".into(),
            ));
        }
        if self.is_encrypted() {
            let unknown_crypto = self.crypto_bootstrap_flags & !KNOWN_CRYPTO_BOOTSTRAP_FLAGS;
            if unknown_crypto != 0 || (self.crypto_bootstrap_flags & CRYPTO_FLAG_FULL_ENCRYPTION) == 0
            {
                return Err(FsError::IncompatibleFormat(format!(
                    "unsupported crypto_bootstrap_flags 0x{:08x}",
                    self.crypto_bootstrap_flags
                )));
            }
            let min_manifest_off = (PFS_HEADER_SIZE + PFS_CRYPTO_BOOTSTRAP_HEADER_LEN) as u64;
            if self.manifest_offset < min_manifest_off {
                return Err(FsError::CorruptionDetected(
                    "encrypted pfs missing crypto bootstrap region".into(),
                ));
            }
            if self.is_compressed() {
                if self.data_len < PFS_AEAD_TAG_LEN as u64 {
                    return Err(FsError::CorruptionDetected(
                        "compressed+encrypted data_len smaller than AEAD tag".into(),
                    ));
                }
            } else {
                infer_plaintext_data_len(self.data_len)?;
            }
        } else if self.crypto_bootstrap_flags != 0 {
            return Err(FsError::IncompatibleFormat(format!(
                "unsupported crypto_bootstrap_flags {}",
                self.crypto_bootstrap_flags
            )));
        }
        if self.block_size as usize != PFS_BLOCK_SIZE {
            return Err(FsError::IncompatibleFormat(format!(
                "unsupported pfs block_size {}",
                self.block_size
            )));
        }
        if self.manifest_len == 0 || self.manifest_len > MAX_MANIFEST_LEN {
            return Err(FsError::CorruptionDetected(format!(
                "manifest_len {} out of bounds",
                self.manifest_len
            )));
        }
        if self.metadata_len == 0 || self.metadata_len > MAX_METADATA_LEN {
            return Err(FsError::CorruptionDetected(format!(
                "metadata_len {} out of bounds",
                self.metadata_len
            )));
        }
        if self.merkle_len == 0 || self.merkle_len > MAX_MERKLE_LEN {
            return Err(FsError::CorruptionDetected(format!(
                "merkle_len {} out of bounds",
                self.merkle_len
            )));
        }

        let manifest_end = self
            .manifest_offset
            .checked_add(self.manifest_len)
            .ok_or_else(|| FsError::CorruptionDetected("manifest offset overflow".into()))?;
        let metadata_end = self
            .metadata_offset
            .checked_add(self.metadata_len)
            .ok_or_else(|| FsError::CorruptionDetected("metadata offset overflow".into()))?;
        let data_end = self
            .data_offset
            .checked_add(self.data_len)
            .ok_or_else(|| FsError::CorruptionDetected("data offset overflow".into()))?;
        let merkle_end = self
            .merkle_offset
            .checked_add(self.merkle_len)
            .ok_or_else(|| FsError::CorruptionDetected("merkle offset overflow".into()))?;
        let footer_end = merkle_end
            .checked_add(PFS_FOOTER_SIZE as u64)
            .ok_or_else(|| FsError::CorruptionDetected("footer offset overflow".into()))?;

        if self.manifest_offset < PFS_HEADER_SIZE as u64
            || self.metadata_offset < manifest_end
            || self.data_offset < metadata_end
            || self.merkle_offset < data_end
            || footer_end > file_len
        {
            return Err(FsError::CorruptionDetected(
                "pfs section offsets overlap or exceed file length".into(),
            ));
        }
        Ok(())
    }

    pub fn footer_offset(&self) -> FsResult<u64> {
        self.merkle_offset
            .checked_add(self.merkle_len)
            .ok_or_else(|| FsError::CorruptionDetected("footer offset overflow".into()))
    }

    pub fn is_encrypted(&self) -> bool {
        (self.incompat_features & FEATURE_P1_ENCRYPTED) != 0
    }

    pub fn is_compressed(&self) -> bool {
        (self.incompat_features & FEATURE_P1_COMPRESSED) != 0
    }

    pub fn expected_block_count_with_plaintext(&self, plaintext_data_len: Option<u64>) -> usize {
        if self.is_compressed() {
            let p = plaintext_data_len.unwrap_or(self.data_len);
            if p == 0 {
                1
            } else {
                p.div_ceil(PFS_BLOCK_SIZE as u64) as usize
            }
        } else {
            self.expected_block_count()
        }
    }

    pub fn expected_block_count(&self) -> usize {
        if self.is_encrypted() {
            if self.data_len <= PFS_AEAD_TAG_LEN as u64 {
                1
            } else {
                self.data_len.div_ceil(PFS_ENCRYPTED_BLOCK_STRIDE as u64) as usize
            }
        } else if self.data_len == 0 {
            1
        } else {
            self.data_len.div_ceil(PFS_BLOCK_SIZE as u64) as usize
        }
    }
}

/// Computes the exact on-disk ciphertext `data_len` corresponding to `plaintext_len`.
pub fn expected_encrypted_data_len(plaintext_len: u64) -> FsResult<u64> {
    if plaintext_len == 0 {
        return Ok(PFS_AEAD_TAG_LEN as u64);
    }
    let blocks = plaintext_len.div_ceil(PFS_BLOCK_SIZE as u64);
    let tag_bytes = blocks
        .checked_mul(PFS_AEAD_TAG_LEN as u64)
        .ok_or_else(|| FsError::CorruptionDetected("encrypted data length overflow".into()))?;
    plaintext_len
        .checked_add(tag_bytes)
        .ok_or_else(|| FsError::CorruptionDetected("encrypted data length overflow".into()))
}

/// Validates an encrypted `.pfs` `data_len` and returns the corresponding `plaintext_data_len`.
pub fn infer_plaintext_data_len(encrypted_data_len: u64) -> FsResult<u64> {
    if encrypted_data_len < PFS_AEAD_TAG_LEN as u64 {
        return Err(FsError::CorruptionDetected(format!(
            "encrypted data_len {} smaller than AEAD tag ({})",
            encrypted_data_len, PFS_AEAD_TAG_LEN
        )));
    }
    if encrypted_data_len == PFS_AEAD_TAG_LEN as u64 {
        return Ok(0);
    }
    let stride = PFS_ENCRYPTED_BLOCK_STRIDE as u64;
    let full_blocks = encrypted_data_len / stride;
    let rem = encrypted_data_len % stride;
    if rem != 0 && rem <= PFS_AEAD_TAG_LEN as u64 {
        return Err(FsError::CorruptionDetected(format!(
            "invalid encrypted data_len {} block remainder {}",
            encrypted_data_len, rem
        )));
    }
    let num_blocks = if rem == 0 {
        full_blocks
    } else {
        full_blocks + 1
    };
    let tag_bytes = num_blocks
        .checked_mul(PFS_AEAD_TAG_LEN as u64)
        .ok_or_else(|| FsError::CorruptionDetected("encrypted tag length overflow".into()))?;
    encrypted_data_len
        .checked_sub(tag_bytes)
        .ok_or_else(|| FsError::CorruptionDetected("encrypted data_len underflow".into()))
}

/// Fixed 72-byte `.pfs` integrity footer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PfsFooter {
    pub magic: [u8; 8],
    pub root_hash: [u8; 32],
    pub metadata_hash: [u8; 32],
}

impl PfsFooter {
    pub fn to_bytes(&self) -> [u8; PFS_FOOTER_SIZE] {
        let mut out = [0u8; PFS_FOOTER_SIZE];
        out[0..8].copy_from_slice(&self.magic);
        out[8..40].copy_from_slice(&self.root_hash);
        out[40..72].copy_from_slice(&self.metadata_hash);
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> FsResult<Self> {
        if bytes.len() < PFS_FOOTER_SIZE {
            return Err(FsError::CorruptionDetected("pfs footer truncated".into()));
        }
        let mut magic = [0u8; 8];
        magic.copy_from_slice(&bytes[0..8]);
        if magic != MAGIC_PFS_FOOTER {
            return Err(FsError::CorruptionDetected("pfs footer magic mismatch".into()));
        }
        let mut root_hash = [0u8; 32];
        root_hash.copy_from_slice(&bytes[8..40]);
        let mut metadata_hash = [0u8; 32];
        metadata_hash.copy_from_slice(&bytes[40..72]);
        Ok(Self {
            magic,
            root_hash,
            metadata_hash,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum ImageScope {
    Snapshot {
        volume_id: VolumeId,
        snapshot_id: SnapshotId,
    },
    Branch {
        volume_id: VolumeId,
        branch_id: BranchId,
    },
    Volume {
        volume_id: VolumeId,
    },
    Pool {
        pool_id: PoolId,
    },
    Workspace {
        workspace_id: WorkspaceId,
        volume_id: VolumeId,
        branch_id: BranchId,
    },
    Directory {
        source_label: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ImageViewSelector {
    #[default]
    Default,
    TreeIndex {
        index: usize,
    },
    VolumeBranch {
        volume_id: VolumeId,
        branch: String,
    },
    VolumeSnapshot {
        volume_id: VolumeId,
        snapshot: String,
    },
    VolumeCommit {
        volume_id: VolumeId,
        commit_id: CommitId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageViewSummary {
    pub tree_id: u64,
    pub volume_id: Option<VolumeId>,
    pub branch_id: Option<BranchId>,
    pub branch_name: Option<String>,
    pub snapshot_id: Option<SnapshotId>,
    pub snapshot_name: Option<String>,
    pub commit_id: Option<CommitId>,
    pub entry_count: usize,
    pub total_logical_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PortabilityViolationKind {
    CaseCollision,
    UnicodeNormalizationCollision,
    WindowsReservedName,
    ForbiddenChar,
    TrailingDotOrSpace,
    ControlChar,
    UnsupportedSymlink,
    InvalidPath,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PortabilityDiagnostic {
    pub path: String,
    pub kind: PortabilityViolationKind,
    pub target_platform: String,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitDependencyKind {
    WorktreePointer,
    AlternatesFile,
    LfsPointer,
    LfsFilterAttribute,
    ExternalSubmodule,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitDiagnostic {
    pub repo_root: String,
    pub path: String,
    pub kind: GitDependencyKind,
    pub detail: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitWorkspaceReport {
    pub repositories: Vec<String>,
    pub diagnostics: Vec<GitDiagnostic>,
}

impl GitWorkspaceReport {
    pub fn has_external_dependencies(&self) -> bool {
        !self.diagnostics.is_empty()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PfsEntryKind {
    File,
    Dir,
    Symlink,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsExtentSlice {
    pub logical_offset: u64,
    pub data_offset: u64,
    pub len: u64,
}

fn default_nlink_one() -> u32 {
    1
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsEntry {
    pub path: String,
    pub kind: PfsEntryKind,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime_ns: u64,
    pub mtime_ns: u64,
    pub ctime_ns: u64,
    pub extents: Vec<PfsExtentSlice>,
    pub symlink_target: Option<String>,
    #[serde(default = "default_nlink_one")]
    pub nlink: u32,
    #[serde(default)]
    pub canonical_inode_id: Option<u64>,
    #[serde(default)]
    pub xattrs: BTreeMap<String, Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsTree {
    pub tree_id: u64,
    pub volume_id: Option<VolumeId>,
    pub branch_id: Option<BranchId>,
    pub branch_name: Option<String>,
    pub snapshot_id: Option<SnapshotId>,
    pub snapshot_name: Option<String>,
    pub commit_id: Option<CommitId>,
    pub entries: Vec<PfsEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsCommitRecord {
    pub node: CommitNode,
    pub tree_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsBranchRecord {
    pub meta: BranchMeta,
    pub head_tree_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsSnapshotRecord {
    pub meta: SnapshotMeta,
    pub tree_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsVolumeRecord {
    pub volume_id: VolumeId,
    pub root_commit: CommitId,
    pub branches: Vec<PfsBranchRecord>,
    pub snapshots: Vec<PfsSnapshotRecord>,
    pub commits: Vec<PfsCommitRecord>,
    pub sync_anchors: Vec<SyncAnchor>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsCompressedBlockEntry {
    pub offset_in_data: u64,
    pub stored_len: u32,
    pub raw_len: u32,
    pub algorithm: CompressionAlgorithm,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsManifest {
    pub scope: ImageScope,
    pub portability: PortabilityProfile,
    pub created_ns: u64,
    pub total_logical_bytes: u64,
    pub total_unique_data_bytes: u64,
    pub views: Vec<ImageViewSummary>,
    pub portability_diagnostics: Vec<PortabilityDiagnostic>,
    pub git_report: GitWorkspaceReport,
    #[serde(default)]
    pub compressed_blocks: Vec<PfsCompressedBlockEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PfsMetadata {
    pub trees: Vec<PfsTree>,
    pub volumes: Vec<PfsVolumeRecord>,
}

/// Validates a relative normalized `.pfs` entry path against traversal/escape (`INV-012`, `INV-026`).
pub fn validate_pfs_path(path: &str) -> FsResult<()> {
    if path.is_empty()
        || path.starts_with('/')
        || path.starts_with('\\')
        || path.contains('\\')
        || path.contains('\0')
        || path.contains("//")
    {
        return Err(FsError::CorruptionDetected(format!(
            "unsafe or non-canonical pfs path {path:?}"
        )));
    }
    for seg in path.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(FsError::CorruptionDetected(format!(
                "path traversal segment in pfs path {path:?}"
            )));
        }
    }
    Ok(())
}

/// Validates all trees, paths, duplicate entries, and extent slices inside parsed `.pfs` metadata.
pub fn validate_pfs_metadata(meta: &PfsMetadata, data_len: u64) -> FsResult<()> {
    let mut tree_ids = HashSet::new();
    for tree in &meta.trees {
        if !tree_ids.insert(tree.tree_id) {
            return Err(FsError::CorruptionDetected(format!(
                "duplicate tree_id {} in pfs metadata",
                tree.tree_id
            )));
        }
        let mut seen_paths = HashSet::new();
        let mut canonical_groups: HashMap<u64, (PfsEntryKind, u64, u32, usize)> = HashMap::new();
        let xattr_limits = XattrLimits::default();
        for entry in &tree.entries {
            validate_pfs_path(&entry.path)?;
            if !seen_paths.insert(entry.path.as_str()) {
                return Err(FsError::CorruptionDetected(format!(
                    "duplicate entry path {:?} in tree {}",
                    entry.path, tree.tree_id
                )));
            }
            if entry.kind == PfsEntryKind::Symlink && entry.symlink_target.is_none() {
                return Err(FsError::CorruptionDetected(format!(
                    "symlink entry {:?} missing target",
                    entry.path
                )));
            }
            if entry.nlink == 0 {
                return Err(FsError::CorruptionDetected(format!(
                    "entry {:?} has nlink == 0",
                    entry.path
                )));
            }
            if entry.kind == PfsEntryKind::Dir && entry.nlink != 1 {
                return Err(FsError::CorruptionDetected(format!(
                    "directory entry {:?} has invalid nlink {}",
                    entry.path, entry.nlink
                )));
            }
            if entry.xattrs.len() > xattr_limits.max_attrs_per_inode {
                return Err(FsError::CorruptionDetected(format!(
                    "entry {:?} exceeds xattr count limit",
                    entry.path
                )));
            }
            for (k, v) in &entry.xattrs {
                xattr_limits
                    .validate_name(k)
                    .map_err(|e| FsError::CorruptionDetected(format!("invalid xattr {k:?}: {e}")))?;
                if v.len() > xattr_limits.max_value_len {
                    return Err(FsError::CorruptionDetected(format!(
                        "entry {:?} xattr {k:?} value exceeds limit",
                        entry.path
                    )));
                }
            }
            if let Some(cid) = entry.canonical_inode_id {
                if entry.kind == PfsEntryKind::Dir {
                    return Err(FsError::CorruptionDetected(format!(
                        "directory {:?} cannot carry shared canonical_inode_id",
                        entry.path
                    )));
                }
                let group = canonical_groups
                    .entry(cid)
                    .or_insert((entry.kind, entry.size, entry.nlink, 0));
                if group.0 != entry.kind || group.1 != entry.size || group.2 != entry.nlink {
                    return Err(FsError::CorruptionDetected(format!(
                        "hardlink group {cid} has inconsistent metadata at {:?}",
                        entry.path
                    )));
                }
                group.3 += 1;
            }
            for ext in &entry.extents {
                let end_log = ext
                    .logical_offset
                    .checked_add(ext.len)
                    .ok_or_else(|| FsError::CorruptionDetected("logical extent overflow".into()))?;
                let end_data = ext
                    .data_offset
                    .checked_add(ext.len)
                    .ok_or_else(|| FsError::CorruptionDetected("data extent overflow".into()))?;
                if end_log > entry.size || end_data > data_len {
                    return Err(FsError::CorruptionDetected(format!(
                        "extent out of bounds for {:?}: log_end={end_log} (size={}), data_end={end_data} (data_len={data_len})",
                        entry.path, entry.size
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Atomically writes `out_path` via sibling temporary file + `sync_all()` + cross-platform rename swap.
pub fn write_file_atomic(out_path: &Path, write_fn: impl FnOnce(&mut File) -> FsResult<()>) -> FsResult<()> {
    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| FsError::Io(e.to_string()))?;
        }
    }
    let pid = std::process::id();
    let nanos = fs_core::now_unix_ns();
    let file_name = out_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("pfs.tmp");
    let tmp_path = out_path.with_file_name(format!(".{file_name}.{pid}.{nanos}.tmp"));

    let res = (|| -> FsResult<()> {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        write_fn(&mut f)?;
        f.sync_all().map_err(|e| FsError::Io(e.to_string()))?;
        drop(f);
        replace_file_atomic(&tmp_path, out_path)
    })();

    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

/// Cross-platform atomic file replacement (handles Windows `rename` onto existing destination).
pub fn replace_file_atomic(src_tmp: &Path, dst: &Path) -> FsResult<()> {
    if fs::rename(src_tmp, dst).is_ok() {
        return Ok(());
    }
    #[cfg(windows)]
    {
        if dst.exists() {
            let backup = dst.with_file_name(format!(
                ".{}.{}.bak",
                dst.file_name().and_then(|s| s.to_str()).unwrap_or("dst"),
                fs_core::now_unix_ns()
            ));
            fs::rename(dst, &backup).map_err(|e| FsError::Io(e.to_string()))?;
            match fs::rename(src_tmp, dst) {
                Ok(()) => {
                    let _ = fs::remove_file(&backup);
                    return Ok(());
                }
                Err(e) => {
                    let _ = fs::rename(&backup, dst);
                    return Err(FsError::Io(e.to_string()));
                }
            }
        }
    }
    fs::rename(src_tmp, dst).map_err(|e| FsError::Io(e.to_string()))
}

/// Compresses `data_buf` in `64 KiB` blocks with automatic incompressible-block skip (`IMG-011`).
/// Returns `(stored_blocks, block_entries, total_stored_len)`.
pub fn compress_pfs_blocks(
    data_buf: &[u8],
    policy: &CompressionPolicy,
) -> FsResult<(Vec<Vec<u8>>, Vec<PfsCompressedBlockEntry>, u64)> {
    policy.validate()?;
    let chunks: Vec<&[u8]> = if data_buf.is_empty() {
        vec![b""]
    } else {
        data_buf.chunks(PFS_BLOCK_SIZE).collect()
    };

    let mut out_blocks = Vec::with_capacity(chunks.len());
    let mut entries = Vec::with_capacity(chunks.len());
    let mut off = 0u64;

    for chunk in chunks {
        let raw_len = u32::try_from(chunk.len())
            .map_err(|_| FsError::InvalidArgument("pfs block overflows u32".into()))?;
        let (stored, algo) = if policy.is_enabled() && chunk.len() >= policy.min_compress_bytes {
            let candidate = match policy.algorithm {
                CompressionAlgorithm::None => chunk.to_vec(),
                CompressionAlgorithm::Lz4 => lz4_flex::compress(chunk),
                CompressionAlgorithm::Zstd => {
                    zstd::stream::encode_all(chunk, policy.zstd_level)
                        .map_err(|e| FsError::Io(format!("zstd compress block: {e}")))?
                }
            };
            if candidate.len() * 100 >= chunk.len() * (policy.incompressible_ratio_pct as usize) {
                (chunk.to_vec(), CompressionAlgorithm::None)
            } else {
                (candidate, policy.algorithm)
            }
        } else {
            (chunk.to_vec(), CompressionAlgorithm::None)
        };
        let stored_len = u32::try_from(stored.len())
            .map_err(|_| FsError::InvalidArgument("compressed block overflows u32".into()))?;
        entries.push(PfsCompressedBlockEntry {
            offset_in_data: off,
            stored_len,
            raw_len,
            algorithm: algo,
        });
        off = off
            .checked_add(stored_len as u64)
            .ok_or_else(|| FsError::CorruptionDetected("compressed data_len overflow".into()))?;
        out_blocks.push(stored);
    }

    Ok((out_blocks, entries, off))
}

/// Decompresses one `64 KiB` `.pfs` block verified by Merkle tree (`IMG-011`).
pub fn decompress_pfs_block(
    entry: &PfsCompressedBlockEntry,
    stored: &[u8],
) -> FsResult<Vec<u8>> {
    if stored.len() != entry.stored_len as usize {
        return Err(FsError::CorruptionDetected(format!(
            "compressed block stored_len {} != index {}",
            stored.len(),
            entry.stored_len
        )));
    }
    let out = match entry.algorithm {
        CompressionAlgorithm::None => stored.to_vec(),
        CompressionAlgorithm::Lz4 => lz4_flex::decompress(stored, entry.raw_len as usize)
            .map_err(|e| FsError::CorruptionDetected(format!("lz4 pfs decompress: {e}")))?,
        CompressionAlgorithm::Zstd => {
            let mut dec = Vec::with_capacity(entry.raw_len as usize);
            let mut reader = zstd::stream::Decoder::new(stored)
                .map_err(|e| FsError::CorruptionDetected(format!("zstd pfs decoder: {e}")))?;
            reader
                .read_to_end(&mut dec)
                .map_err(|e| FsError::CorruptionDetected(format!("zstd pfs decompress: {e}")))?;
            dec
        }
    };
    if out.len() != entry.raw_len as usize {
        return Err(FsError::CorruptionDetected(format!(
            "decompressed block len {} != expected raw_len {}",
            out.len(),
            entry.raw_len
        )));
    }
    Ok(out)
}

/// Serializes and atomically writes an unencrypted `.pfs` v1 file with per-`64 KiB`-block
/// compression (`FEATURE_P1_COMPRESSED`, `IMG-011`) and BLAKE3 Merkle tree over stored blocks.
pub fn write_pfs_compressed_atomic(
    out_pfs: &Path,
    manifest: &PfsManifest,
    metadata: &PfsMetadata,
    data_buf: &[u8],
    policy: &CompressionPolicy,
) -> FsResult<(PfsHeader, PfsManifest)> {
    let (blocks, entries, stored_data_len) = compress_pfs_blocks(data_buf, policy)?;
    let mut final_manifest = manifest.clone();
    final_manifest.compressed_blocks = entries;

    let manifest_bytes =
        serde_json::to_vec(&final_manifest).map_err(|e| FsError::Io(e.to_string()))?;
    let metadata_bytes = serde_json::to_vec(metadata).map_err(|e| FsError::Io(e.to_string()))?;
    let metadata_hash = *blake3::hash(&metadata_bytes).as_bytes();

    let block_slices: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
    let tree = MerkleTree::build(&block_slices);
    let merkle_bytes = serde_json::to_vec(&tree).map_err(|e| FsError::Io(e.to_string()))?;

    let manifest_offset = PFS_HEADER_SIZE as u64;
    let manifest_len = manifest_bytes.len() as u64;
    let metadata_offset = manifest_offset + manifest_len;
    let metadata_len = metadata_bytes.len() as u64;
    let data_offset = metadata_offset + metadata_len;
    let merkle_offset = data_offset + stored_data_len;
    let merkle_len = merkle_bytes.len() as u64;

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
    let mut hdr = PfsHeader {
        magic: MAGIC_PFS,
        format_version: PFS_FORMAT_VERSION,
        compat_features,
        incompat_features: FEATURE_MERKLE_BLAKE3 | FEATURE_P1_COMPRESSED,
        ro_compat_features: 0,
        block_size: PFS_BLOCK_SIZE as u32,
        crypto_bootstrap_flags: 0,
        manifest_offset,
        manifest_len,
        metadata_offset,
        metadata_len,
        data_offset,
        data_len: stored_data_len,
        merkle_offset,
        merkle_len,
        root_hash: tree.root,
        metadata_hash,
        header_crc32c: 0,
    };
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
        f.write_all(&manifest_bytes).map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&metadata_bytes).map_err(|e| FsError::Io(e.to_string()))?;
        for blk in &blocks {
            f.write_all(blk).map_err(|e| FsError::Io(e.to_string()))?;
        }
        f.write_all(&merkle_bytes).map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&footer).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    })?;

    Ok((hdr, final_manifest))
}

/// Serializes and atomically writes a complete `.pfs` v1 file with `64 KiB` BLAKE3 Merkle tree.
pub fn write_pfs_atomic(
    out_pfs: &Path,
    manifest: &PfsManifest,
    metadata: &PfsMetadata,
    data_buf: &[u8],
) -> FsResult<PfsHeader> {
    let manifest_bytes = serde_json::to_vec(manifest).map_err(|e| FsError::Io(e.to_string()))?;
    let metadata_bytes = serde_json::to_vec(metadata).map_err(|e| FsError::Io(e.to_string()))?;
    let metadata_hash = *blake3::hash(&metadata_bytes).as_bytes();

    let blocks: Vec<&[u8]> = if data_buf.is_empty() {
        vec![b""]
    } else {
        data_buf.chunks(PFS_BLOCK_SIZE).collect()
    };
    let tree = MerkleTree::build(&blocks);
    let merkle_bytes = serde_json::to_vec(&tree).map_err(|e| FsError::Io(e.to_string()))?;

    let manifest_offset = PFS_HEADER_SIZE as u64;
    let manifest_len = manifest_bytes.len() as u64;
    let metadata_offset = manifest_offset + manifest_len;
    let metadata_len = metadata_bytes.len() as u64;
    let data_offset = metadata_offset + metadata_len;
    let data_len = data_buf.len() as u64;
    let merkle_offset = data_offset + data_len;
    let merkle_len = merkle_bytes.len() as u64;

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
    let mut hdr = PfsHeader {
        magic: MAGIC_PFS,
        format_version: PFS_FORMAT_VERSION,
        compat_features,
        incompat_features: FEATURE_MERKLE_BLAKE3,
        ro_compat_features: 0,
        block_size: PFS_BLOCK_SIZE as u32,
        crypto_bootstrap_flags: 0,
        manifest_offset,
        manifest_len,
        metadata_offset,
        metadata_len,
        data_offset,
        data_len,
        merkle_offset,
        merkle_len,
        root_hash: tree.root,
        metadata_hash,
        header_crc32c: 0,
    };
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
        f.write_all(&manifest_bytes).map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&metadata_bytes).map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data_buf).map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&merkle_bytes).map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(&footer).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    })?;

    Ok(hdr)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_and_adversarial_validation() {
        let dir = tempfile::tempdir().unwrap();
        let pfs = dir.path().join("test.pfs");
        let manifest = PfsManifest {
            scope: ImageScope::Directory {
                source_label: "demo".into(),
            },
            portability: PortabilityProfile::Portable,
            created_ns: 1,
            total_logical_bytes: 5,
            total_unique_data_bytes: 5,
            views: vec![ImageViewSummary {
                tree_id: 1,
                volume_id: None,
                branch_id: None,
                branch_name: None,
                snapshot_id: None,
                snapshot_name: None,
                commit_id: None,
                entry_count: 1,
                total_logical_bytes: 5,
            }],
            portability_diagnostics: Vec::new(),
            git_report: GitWorkspaceReport::default(),
            compressed_blocks: Vec::new(),
        };
        let meta = PfsMetadata {
            trees: vec![PfsTree {
                tree_id: 1,
                volume_id: None,
                branch_id: None,
                branch_name: None,
                snapshot_id: None,
                snapshot_name: None,
                commit_id: None,
                entries: vec![PfsEntry {
                    nlink: 1,
                    canonical_inode_id: None,
                    xattrs: BTreeMap::new(),
                    path: "hello.txt".into(),
                    kind: PfsEntryKind::File,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    size: 5,
                    atime_ns: 1,
                    mtime_ns: 1,
                    ctime_ns: 1,
                    extents: vec![PfsExtentSlice {
                        logical_offset: 0,
                        data_offset: 0,
                        len: 5,
                    }],
                    symlink_target: None,
                }],
            }],
            volumes: Vec::new(),
        };
        let hdr = write_pfs_atomic(&pfs, &manifest, &meta, b"hello").unwrap();
        let raw = fs::read(&pfs).unwrap();
        let decoded = PfsHeader::from_bytes(&raw).unwrap();
        assert_eq!(decoded, hdr);
        decoded.validate(raw.len() as u64).unwrap();

        // Unknown incompat feature
        let mut bad_feat = hdr;
        bad_feat.incompat_features |= FEATURE_P1_INCREMENTAL;
        assert!(matches!(
            bad_feat.validate(raw.len() as u64),
            Err(FsError::IncompatibleFormat(_))
        ));

        // Length bomb / truncated file
        assert!(matches!(
            decoded.validate((raw.len() - 1) as u64),
            Err(FsError::CorruptionDetected(_))
        ));

        // Bad CRC
        let mut bad_crc = raw.clone();
        bad_crc[10] ^= 0x01;
        assert!(matches!(
            PfsHeader::from_bytes(&bad_crc),
            Err(FsError::CorruptionDetected(_))
        ));

        // Path traversal
        assert!(validate_pfs_path("../etc/passwd").is_err());
        assert!(validate_pfs_path("/abs/path").is_err());
        assert!(validate_pfs_path("a\\b").is_err());
        assert!(validate_pfs_path("a/b.txt").is_ok());
    }
}
