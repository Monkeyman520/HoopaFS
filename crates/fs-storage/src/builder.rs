use fs_core::{
    AuditAction, AuditOutcome, CompressionPolicy, CoreConfig, DedupPolicy, DurabilityMode,
    EncryptionPolicy, EncryptionScope, FilesystemProfile, FsError, FsResult, HoopaCore,
    INLINE_THRESHOLD_DEFAULT, LayoutConfig, PACK_SEGMENT_SIZE_DEFAULT, PoolId, PoolReservesConfig,
    ReaderPinRegistry, SharedAuditSink, SharedBlobStore, SharedMetadataStore, TieringPolicy,
};
use std::path::PathBuf;
use std::sync::Arc;

use crate::blob::{
    CompressedBlobStore, DedupBlobStore, ExternalMountBackend, ExternalMountProtocol,
    OpenDalBlobStore, OpenDalConfig, TieredBlobStore,
};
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
    OpenDalRemote {
        meta_dir: PathBuf,
        meta_kind: MetadataBackendKind,
        config: OpenDalConfig,
    },
    Tiered {
        hot_dir: PathBuf,
        meta_kind: MetadataBackendKind,
        remote: OpenDalConfig,
        tiering: TieringPolicy,
    },
    ExternalMount {
        meta_dir: PathBuf,
        meta_kind: MetadataBackendKind,
        mount_root: PathBuf,
        protocol: ExternalMountProtocol,
        require_network_share: bool,
    },
}

#[derive(Clone)]
pub struct Stage6PoolOptions {
    pub base: PoolOpenOptions,
    pub compression: CompressionPolicy,
    pub dedup: DedupPolicy,
    pub audit: Option<SharedAuditSink>,
    pub crypto: Option<LiveImageCryptoConfig>,
}

impl std::fmt::Debug for Stage6PoolOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stage6PoolOptions")
            .field("base", &self.base)
            .field("compression", &self.compression)
            .field("dedup", &self.dedup)
            .field("has_audit", &self.audit.is_some())
            .field("has_crypto", &self.crypto.is_some())
            .finish()
    }
}

impl Default for Stage6PoolOptions {
    fn default() -> Self {
        Self {
            base: PoolOpenOptions::default(),
            compression: CompressionPolicy::default(),
            dedup: DedupPolicy::default(),
            audit: None,
            crypto: None,
        }
    }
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
/// with optional Stage 6 compression, same-domain dedup, remote OpenDAL, and tiering (`INV-025`).
pub fn open_pool_stage6(
    kind: StorageBackendKind,
    opts: Stage6PoolOptions,
) -> FsResult<HoopaCore> {
    let effective_audit = opts
        .audit
        .clone()
        .or_else(|| opts.crypto.as_ref().and_then(|c| c.audit.clone()));
    open_pool_inner(kind, opts.base, opts.crypto, Some((&opts.compression, &opts.dedup)), effective_audit)
}

/// Static embedded pool builder assembling `fs-storage` backends into `HoopaCore`
/// with optional Stage 5A `LiveImageCryptoConfig` (`SEC-013`, `INV-017`, `INV-025`).
pub fn open_pool_with_crypto(
    kind: StorageBackendKind,
    opts: PoolOpenOptions,
    crypto: Option<LiveImageCryptoConfig>,
) -> FsResult<HoopaCore> {
    let audit = crypto.as_ref().and_then(|c| c.audit.clone());
    open_pool_inner(kind, opts, crypto, None, audit)
}

fn open_pool_inner(
    kind: StorageBackendKind,
    mut opts: PoolOpenOptions,
    crypto: Option<LiveImageCryptoConfig>,
    stage6_policies: Option<(&CompressionPolicy, &DedupPolicy)>,
    audit: Option<SharedAuditSink>,
) -> FsResult<HoopaCore> {
    let policy = crypto
        .as_ref()
        .map(|c| c.policy.clone())
        .unwrap_or_else(EncryptionPolicy::default);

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

    let (meta, mut blob): (SharedMetadataStore, SharedBlobStore) = match kind {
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
        StorageBackendKind::OpenDalRemote {
            meta_dir,
            meta_kind,
            config,
        } => {
            let meta = open_meta_in_dir(&meta_dir, opts.pool_id, opts.durability, meta_kind)?;
            let remote = Arc::new(OpenDalBlobStore::open(config)?);
            (meta, remote)
        }
        StorageBackendKind::Tiered {
            hot_dir,
            meta_kind,
            remote,
            tiering,
        } => {
            let meta = open_meta_in_dir(&hot_dir.join("meta"), opts.pool_id, opts.durability, meta_kind)?;
            let hot: SharedBlobStore = Arc::new(PackSegmentStore::open_dir(
                &hot_dir.join("pack"),
                PackConfig {
                    segment_size_bytes: PACK_SEGMENT_SIZE_DEFAULT,
                    durability: opts.durability,
                    reserves: opts.reserves,
                },
            )?);
            let cold: SharedBlobStore = Arc::new(OpenDalBlobStore::open(remote)?);
            let tiered = Arc::new(TieredBlobStore::new(
                hot,
                cold,
                Some(Arc::clone(&meta)),
                Arc::new(ReaderPinRegistry::new()),
                tiering,
                audit.clone(),
            )?);
            (meta, tiered)
        }
        StorageBackendKind::ExternalMount {
            meta_dir,
            meta_kind,
            mount_root,
            protocol,
            require_network_share,
        } => {
            let meta = open_meta_in_dir(&meta_dir, opts.pool_id, opts.durability, meta_kind)?;
            let ext = Arc::new(ExternalMountBackend::open(
                &mount_root,
                protocol,
                opts.durability,
                opts.reserves,
                require_network_share,
            )?);
            (meta, ext)
        }
    };

    if let Some((comp_policy, dedup_policy)) = stage6_policies {
        comp_policy.validate()?;
        if dedup_policy.enabled {
            let _ = dedup_policy.validate(&policy)?;
        }
        if comp_policy.is_enabled() {
            blob = Arc::new(CompressedBlobStore::new(blob, comp_policy.clone())?);
        }
        if dedup_policy.enabled {
            blob = Arc::new(DedupBlobStore::new(
                blob,
                opts.pool_id,
                dedup_policy.clone(),
                &policy,
                audit.as_ref(),
            )?);
        }
        opts.profile.validate_stage6(
            &meta.capabilities(),
            &blob.capabilities(),
            &policy,
            comp_policy,
            dedup_policy,
        )?;
    } else if let Err(err) =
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
