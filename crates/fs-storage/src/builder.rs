use fs_core::{
    AuditAction, AuditOutcome, CoreConfig, DurabilityMode, EncryptionPolicy, EncryptionScope,
    FilesystemProfile, FsError, FsResult, HoopaCore, INLINE_THRESHOLD_DEFAULT, LayoutConfig,
    PACK_SEGMENT_SIZE_DEFAULT, PoolId, PoolReservesConfig, SharedBlobStore, SharedMetadataStore,
};
use std::path::PathBuf;
use std::sync::Arc;

use crate::live_image::{LiveImageCryptoConfig, emit_audit};
use crate::{
    DualRegionContainer, LocalDirBlobStore, MemoryBlobStore, MemoryMetadataStore, PackConfig,
    PackSegmentStore, RedbSingleFileStore, RouteCMetadataStore, RouteDMetadataStore,
};

#[derive(Debug, Clone)]
pub enum MetadataBackendKind {
    Memory,
    RouteD {
        checkpoint_every: usize,
    },
    RouteC {
        max_chain_depth: Option<u32>,
    },
}

#[derive(Debug, Clone)]
pub enum StorageBackendKind {
    Memory,
    Pack {
        path: PathBuf,
        meta_kind: MetadataBackendKind,
        segment_size_bytes: u64,
    },
    LocalDir {
        path: PathBuf,
        meta_kind: MetadataBackendKind,
    },
    DualRegionImage {
        path: PathBuf,
    },
    RedbSingleFile {
        path: PathBuf,
        inline_threshold: Option<usize>,
    },
}

#[derive(Debug, Clone)]
pub struct PoolOpenOptions {
    pub pool_id: PoolId,
    pub profile: FilesystemProfile,
    pub durability: DurabilityMode,
    pub reserves: PoolReservesConfig,
    pub layout: LayoutConfig,
    pub l1_cache_bytes: usize,
}

impl Default for PoolOpenOptions {
    fn default() -> Self {
        Self {
            pool_id: PoolId(1),
            profile: FilesystemProfile::DurableStorage,
            durability: DurabilityMode::Durable,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig::default(),
            l1_cache_bytes: 16 * 1024 * 1024,
        }
    }
}

/// Static embedded pool builder assembling `fs-storage` backends into `HoopaCore`
/// without any Daemon, RPC, or Tokio runtime (`ADR-0001`).
pub fn open_pool(kind: StorageBackendKind, opts: PoolOpenOptions) -> FsResult<HoopaCore> {
    open_pool_with_crypto(kind, opts, None)
}

/// Static embedded pool builder assembling `fs-storage` backends into `HoopaCore`
/// with optional Stage 5A `LiveImageCryptoConfig` (`SEC-013`, `INV-017`, `INV-025`).
pub fn open_pool_with_crypto(
    kind: StorageBackendKind,
    mut opts: PoolOpenOptions,
    crypto: Option<LiveImageCryptoConfig>,
) -> FsResult<HoopaCore> {
    let policy = crypto
        .as_ref()
        .map(|c| c.policy.clone())
        .unwrap_or_else(EncryptionPolicy::default);
    let audit = crypto.as_ref().and_then(|c| c.audit.clone());

    if opts.profile.requires_full_encryption() && policy.scope != EncryptionScope::FullEncryption {
        let err = FsError::CapabilityUnsupported(format!(
            "profile {:?} requires FullEncryption policy, got {:?}",
            opts.profile, policy.scope
        ));
        emit_audit(
            audit.as_ref(),
            AuditAction::KeyUnlock,
            AuditOutcome::Denied,
            Some(opts.pool_id),
            err.to_string(),
        );
        return Err(err);
    }

    if policy.is_encrypted()
        && !matches!(
            kind,
            StorageBackendKind::DualRegionImage { .. } | StorageBackendKind::RedbSingleFile { .. }
        )
    {
        let err = FsError::CapabilityUnsupported(
            "FullEncryption requested on backend without full encryption support".into(),
        );
        emit_audit(
            audit.as_ref(),
            AuditAction::KeyUnlock,
            AuditOutcome::Denied,
            Some(opts.pool_id),
            err.to_string(),
        );
        return Err(err);
    }

    let (meta, blob): (SharedMetadataStore, SharedBlobStore) = match kind {
        StorageBackendKind::Memory => (
            Arc::new(MemoryMetadataStore::new(opts.pool_id)),
            Arc::new(MemoryBlobStore::new(opts.reserves)),
        ),
        StorageBackendKind::Pack {
            path,
            meta_kind,
            segment_size_bytes,
        } => {
            let meta = open_meta_in_dir(&path.join("meta"), opts.pool_id, opts.durability, meta_kind)?;
            let seg_sz = if segment_size_bytes == 0 {
                PACK_SEGMENT_SIZE_DEFAULT
            } else {
                segment_size_bytes
            };
            let blob = Arc::new(PackSegmentStore::open_dir(
                &path.join("pack"),
                PackConfig {
                    segment_size_bytes: seg_sz,
                    durability: opts.durability,
                    reserves: opts.reserves,
                },
            )?);
            (meta, blob)
        }
        StorageBackendKind::LocalDir { path, meta_kind } => {
            let meta = open_meta_in_dir(&path.join("meta"), opts.pool_id, opts.durability, meta_kind)?;
            let blob = Arc::new(LocalDirBlobStore::open_dir(
                &path.join("blobs"),
                opts.durability,
                opts.reserves,
            )?);
            (meta, blob)
        }
        StorageBackendKind::DualRegionImage { path } => {
            let dual = if let Some(cfg) = crypto {
                Arc::new(DualRegionContainer::open_file_encrypted(
                    &path,
                    opts.pool_id,
                    opts.durability,
                    opts.reserves,
                    cfg,
                )?)
            } else {
                Arc::new(DualRegionContainer::open_file(
                    &path,
                    opts.pool_id,
                    opts.durability,
                    opts.reserves,
                )?)
            };
            (dual.clone(), dual)
        }
        StorageBackendKind::RedbSingleFile {
            path,
            inline_threshold,
        } => {
            let thresh = inline_threshold.unwrap_or(INLINE_THRESHOLD_DEFAULT);
            opts.layout.inline_threshold = thresh;
            let redb = if let Some(cfg) = crypto {
                Arc::new(RedbSingleFileStore::open_file_encrypted(
                    &path,
                    opts.pool_id,
                    Some(thresh),
                    opts.durability,
                    opts.reserves,
                    cfg,
                )?)
            } else {
                Arc::new(RedbSingleFileStore::open_file(
                    &path,
                    opts.pool_id,
                    Some(thresh),
                    opts.durability,
                    opts.reserves,
                )?)
            };
            (redb.clone(), redb)
        }
    };

    if let Err(err) =
        opts.profile
            .validate_encryption(&policy, &meta.capabilities(), &blob.capabilities())
    {
        emit_audit(
            audit.as_ref(),
            AuditAction::KeyUnlock,
            AuditOutcome::Denied,
            Some(opts.pool_id),
            err.to_string(),
        );
        return Err(err);
    }

    HoopaCore::new(
        meta,
        blob,
        CoreConfig {
            profile: opts.profile,
            durability: opts.durability,
            layout: opts.layout,
            l1_cache_bytes: opts.l1_cache_bytes,
            max_concurrent_ops: 128,
        },
    )
}

fn open_meta_in_dir(
    dir: &std::path::Path,
    pool_id: PoolId,
    durability: DurabilityMode,
    kind: MetadataBackendKind,
) -> FsResult<SharedMetadataStore> {
    match kind {
        MetadataBackendKind::Memory => Ok(Arc::new(MemoryMetadataStore::new(pool_id))),
        MetadataBackendKind::RouteD { checkpoint_every } => Ok(Arc::new(
            RouteDMetadataStore::open_dir(dir, pool_id, durability, checkpoint_every)?,
        )),
        MetadataBackendKind::RouteC { max_chain_depth } => Ok(Arc::new(
            RouteCMetadataStore::open_dir(dir, pool_id, durability, max_chain_depth)?,
        )),
    }
}
