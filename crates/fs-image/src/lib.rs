pub mod backup;
pub mod export;
pub mod format;
pub mod git_diag;
pub mod lazy_mount;
pub mod merkle;
pub mod portability;
pub mod restore;

pub use backup::{
    BACKUP_FORMAT_VERSION, BACKUP_MANIFEST_FILE, BACKUP_PAYLOAD_DIR, BackupArtifactEntry,
    BackupLayoutKind, BackupManifest, BackupVerificationReport, create_native_backup,
    create_native_backup_overwrite, restore_native_backup, verify_native_backup,
};
pub use export::{
    ExportOptions, ExportResult, export_branch, export_directory, export_pool, export_snapshot,
    export_volume, export_workspace,
};
pub use format::{
    FEATURE_MERKLE_BLAKE3, FEATURE_P1_COMPRESSED, FEATURE_P1_ENCRYPTED, FEATURE_P1_INCREMENTAL,
    GitDependencyKind, GitDiagnostic, GitWorkspaceReport, ImageScope, ImageViewSelector,
    ImageViewSummary, KNOWN_INCOMPAT_FEATURES, PfsBranchRecord, PfsCommitRecord, PfsEntry,
    PfsEntryKind, PfsExtentSlice, PfsFooter, PfsHeader, PfsManifest, PfsMetadata,
    PfsSnapshotRecord, PfsTree, PfsVolumeRecord, PortabilityDiagnostic, PortabilityViolationKind,
    PFS_BLOCK_SIZE, PFS_FOOTER_SIZE, PFS_HEADER_SIZE, replace_file_atomic, validate_pfs_metadata,
    validate_pfs_path, write_file_atomic, write_pfs_atomic,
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
    inspect_image, restore_to_directory, restore_to_pool, verify_image,
};
