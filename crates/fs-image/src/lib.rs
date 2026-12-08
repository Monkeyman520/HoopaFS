pub mod backup;
pub mod crypto;
pub mod export;
pub mod format;
pub mod git_diag;
pub mod lazy_mount;
pub mod merkle;
pub mod portability;
pub mod restore;
pub mod source;

pub use backup::{
    BACKUP_FORMAT_VERSION, BACKUP_MANIFEST_FILE, BACKUP_PAYLOAD_DIR, BackupArtifactEntry,
    BackupLayoutKind, BackupManifest, BackupOptions, BackupVerificationReport,
    create_native_backup, create_native_backup_overwrite, create_native_backup_with_options,
    restore_native_backup, verify_native_backup,
};
pub use crypto::{
    PfsCryptoBootstrap, write_pfs_encrypted_atomic, write_pfs_encrypted_with_compression_atomic,
};
pub use export::{
    ExportOptions, ExportResult, add_pfs_key_slot, export_branch, export_directory, export_pool,
    export_snapshot, export_volume, export_workspace, revoke_pfs_key_slot, rotate_pfs_key_slots,
};
pub use format::{
    CRYPTO_FLAG_FULL_ENCRYPTION, CRYPTO_FLAG_NONE, FEATURE_MERKLE_BLAKE3, FEATURE_P1_COMPRESSED,
    FEATURE_P1_ENCRYPTED, FEATURE_P1_INCREMENTAL, GitDependencyKind, GitDiagnostic,
    GitWorkspaceReport, ImageScope, ImageViewSelector, ImageViewSummary,
    KNOWN_CRYPTO_BOOTSTRAP_FLAGS, KNOWN_INCOMPAT_FEATURES, PFS_AEAD_TAG_LEN, PFS_BLOCK_SIZE,
    PFS_CRYPTO_BOOTSTRAP_VERSION, PFS_ENCRYPTED_BLOCK_STRIDE, PFS_FOOTER_SIZE, PFS_HEADER_SIZE,
    PfsBranchRecord, PfsCommitRecord, PfsCompressedBlockEntry, PfsEntry, PfsEntryKind,
    PfsExtentSlice, PfsFooter, PfsHeader, PfsManifest, PfsMetadata, PfsSnapshotRecord, PfsTree,
    PfsVolumeRecord, PortabilityDiagnostic, PortabilityViolationKind, compress_pfs_blocks,
    decompress_pfs_block, expected_encrypted_data_len, infer_plaintext_data_len,
    replace_file_atomic, validate_pfs_metadata, validate_pfs_path, write_file_atomic,
    write_pfs_atomic, write_pfs_compressed_atomic,
};
pub use git_diag::{enforce_git_policy, inspect_git_entries, inspect_git_host_dir, inspect_git_tree};
pub use lazy_mount::{DEFAULT_LAZY_CACHE_BYTES, LazyMountTelemetry, PortableImageLower};
pub use merkle::{MerkleProof, MerkleTree};
pub use portability::{
    TargetHostPlatform, canonical_fold_key, ensure_tree_portable, host_symlinks_supported,
    validate_tree_portability,
};
pub use restore::{
    DirRestoreReport, ImageInspectReport, ImageVerifyReport, PoolRestoreReport, RestoreOptions,
    inspect_image, inspect_image_with_keys, restore_to_directory, restore_to_pool, verify_image,
    verify_image_with_keys,
};
pub use source::{
    DiskBlockCache, HttpRangeSource, LocalFileSource, OpenDalRangeSource, PfsByteSource,
    RangeReadStats,
};
