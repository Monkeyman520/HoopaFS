use fs_core::{
    CompressionPolicy, DedupPolicy, DurabilityMode, EncryptionPolicy, EncryptionScope,
    FilesystemProfile, FrozenLower, FsError, FsResult, KdfParams, LayoutConfig, PoolId,
    PoolReservesConfig, PortabilityProfile, SecurityDomainId, TieringPolicy, now_unix_ns,
};
use fs_crypto::PassphraseKeyProvider;
use fs_image::{
    DiskBlockCache, ExportOptions, HttpRangeSource, ImageViewSelector, PfsByteSource,
    PortableImageLower, export_directory,
};
use fs_platform::probe_fuse_passthrough;
use fs_storage::{
    ExternalMountProtocol, MetadataBackendKind, OpenDalConfig, PoolOpenOptions, Stage6PoolOptions,
    StorageBackendKind, TarFrozenLower, ZipFrozenLower, open_pool_stage6, probe_external_mount,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;

use crate::{CliGlobalOpts, parse_portability_flag, parse_selector_flag, stage5};

fn format_out(json_mode: bool, val: Value, text: String) -> String {
    if json_mode {
        serde_json::to_string_pretty(&val).unwrap_or_else(|_| "{}".into())
    } else {
        text
    }
}

pub fn parse_compression_flag(s: &str) -> FsResult<CompressionPolicy> {
    match s.to_ascii_lowercase().as_str() {
        "none" => Ok(CompressionPolicy::default()),
        "lz4" => Ok(CompressionPolicy::lz4()),
        "zstd" => Ok(CompressionPolicy::zstd(3)),
        other => Err(FsError::InvalidArgument(format!(
            "unknown --compress algorithm {other:?} (expected none|lz4|zstd)"
        ))),
    }
}

fn browse_frozen_lower(
    lower: &dyn FrozenLower,
    action: &str,
    path: &str,
    opts: &CliGlobalOpts,
) -> FsResult<String> {
    let mut ino = lower.root_inode();
    let trimmed = path.trim_matches('/');
    if !trimmed.is_empty() {
        for seg in trimmed.split('/') {
            ino = lower
                .lookup(ino, seg)?
                .ok_or(FsError::NotFound)?;
        }
    }
    match action {
        "stat" => {
            let st = lower.stat(ino)?;
            Ok(format_out(
                opts.json,
                json!({ "stat": st }),
                format!("inode={} kind={:?} size={}", st.lower_ino.0, st.kind, st.size),
            ))
        }
        "ls" => {
            let entries = lower.readdir(ino)?;
            Ok(format_out(
                opts.json,
                json!({ "entries": entries }),
                entries
                    .iter()
                    .map(|d| format!("{}\t{}", d.inode_id.0, d.name))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ))
        }
        "cat" => {
            let st = lower.stat(ino)?;
            let data = lower.read_range(ino, 0, st.size as usize)?;
            let txt = String::from_utf8_lossy(&data).into_owned();
            Ok(format_out(
                opts.json,
                json!({ "path": path, "size": data.len(), "content": txt }),
                txt,
            ))
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown lower browse action {other:?} (expected ls|cat|stat)"
        ))),
    }
}

pub fn execute_stage6_command(opts: &CliGlobalOpts, args: &[String]) -> FsResult<String> {
    let sub = args
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| {
            FsError::InvalidArgument(
                "usage: stage6 <capabilities|fuse-passthrough-probe|external-mount|pool-open|export-pfs|mount-archive|mount-remote-pfs> ..."
                    .into(),
            )
        })?;
    let rest = &args[1..];

    match sub {
        "fuse-passthrough-probe" => {
            let probe = probe_fuse_passthrough();
            Ok(format_out(
                opts.json,
                serde_json::to_value(&probe).map_err(|e| FsError::Io(e.to_string()))?,
                format!(
                    "supported={} cap_sys_admin={} kernel={:?} reason={:?}",
                    probe.supported, probe.has_cap_sys_admin, probe.kernel_version, probe.reason
                ),
            ))
        }
        "external-mount" => {
            if rest.first().map(|s| s.as_str()) != Some("probe") {
                return Err(FsError::InvalidArgument(
                    "usage: stage6 external-mount probe <PATH> [--protocol nfs|smb]".into(),
                ));
            }
            let mut proto = ExternalMountProtocol::Nfs;
            let mut free = Vec::new();
            let mut i = 1;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--protocol" => {
                        i += 1;
                        proto = match rest.get(i).map(|s| s.as_str()) {
                            Some("nfs") => ExternalMountProtocol::Nfs,
                            Some("smb") => ExternalMountProtocol::Smb,
                            other => {
                                return Err(FsError::InvalidArgument(format!(
                                    "unknown --protocol {other:?}"
                                )));
                            }
                        };
                    }
                    other => free.push(other.to_string()),
                }
                i += 1;
            }
            let path = PathBuf::from(
                free.first()
                    .ok_or_else(|| FsError::InvalidArgument("missing mount path".into()))?,
            );
            let probe = probe_external_mount(&path, proto);
            Ok(format_out(
                opts.json,
                serde_json::to_value(&probe).map_err(|e| FsError::Io(e.to_string()))?,
                format!(
                    "protocol={:?} reachable={} is_dir={} is_network_share={} fs_type={:?}",
                    proto,
                    probe.reachable,
                    probe.is_dir,
                    probe.is_network_share,
                    probe.fs_type
                ),
            ))
        }
        "capabilities" => {
            let mut backend_kind = opts.backend.clone();
            let mut endpoint: Option<String> = None;
            let mut bucket = "hoopafs".to_string();
            let mut mount_root = opts.pool_path.clone();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--backend" => {
                        i += 1;
                        backend_kind = rest
                            .get(i)
                            .ok_or_else(|| FsError::InvalidArgument("missing --backend".into()))?
                            .clone();
                    }
                    "--endpoint" => {
                        i += 1;
                        endpoint = rest.get(i).cloned();
                    }
                    "--bucket" => {
                        i += 1;
                        if let Some(b) = rest.get(i) {
                            bucket = b.clone();
                        }
                    }
                    "--mount-root" => {
                        i += 1;
                        if let Some(p) = rest.get(i) {
                            mount_root = PathBuf::from(p);
                        }
                    }
                    _ => {}
                }
                i += 1;
            }
            let temp_dir = tempfile::tempdir().map_err(|e| FsError::Io(e.to_string()))?;
            let meta_dir = temp_dir.path().join("meta");
            let (kind, profile, durability) = match backend_kind.as_str() {
                "opendal-memory" => (
                    StorageBackendKind::OpenDalRemote {
                        meta_dir,
                        meta_kind: MetadataBackendKind::Memory,
                        config: OpenDalConfig::memory(1024 * 1024, PoolReservesConfig::default()),
                    },
                    FilesystemProfile::EphemeralAgent,
                    DurabilityMode::Volatile,
                ),
                "opendal-fs" => (
                    StorageBackendKind::OpenDalRemote {
                        meta_dir,
                        meta_kind: MetadataBackendKind::RouteD {
                            checkpoint_every: 64,
                        },
                        config: OpenDalConfig::fs(
                            temp_dir.path().join("od_fs"),
                            1024 * 1024,
                            PoolReservesConfig::default(),
                        ),
                    },
                    FilesystemProfile::RemoteWorkspace,
                    DurabilityMode::Durable,
                ),
                "opendal-s3" => {
                    let ep = endpoint.ok_or_else(|| {
                        FsError::InvalidArgument("--endpoint required for opendal-s3".into())
                    })?;
                    (
                        StorageBackendKind::OpenDalRemote {
                            meta_dir,
                            meta_kind: MetadataBackendKind::RouteD {
                                checkpoint_every: 64,
                            },
                            config: OpenDalConfig::s3(
                                bucket,
                                ep,
                                "us-east-1",
                                "cli",
                                "ak",
                                "sk",
                                1024 * 1024,
                                PoolReservesConfig::default(),
                            ),
                        },
                        FilesystemProfile::RemoteWorkspace,
                        DurabilityMode::Durable,
                    )
                }
                "external-mount" => (
                    StorageBackendKind::ExternalMount {
                        meta_dir,
                        meta_kind: MetadataBackendKind::RouteD {
                            checkpoint_every: 64,
                        },
                        mount_root,
                        protocol: ExternalMountProtocol::Nfs,
                        require_network_share: false,
                    },
                    FilesystemProfile::RemoteWorkspace,
                    DurabilityMode::Durable,
                ),
                _ => {
                    let mut c = crate::CliGlobalOpts::default();
                    c.pool_path = temp_dir.path().join("pool");
                    c.backend = backend_kind;
                    c.meta = "route-d".into();
                    c.profile = "durable".into();
                    let k = crate::build_storage_kind(&c)?;
                    let (p, d) = crate::parse_profile(&c.profile)?;
                    (k, p, d)
                }
            };
            let core = open_pool_stage6(
                kind,
                Stage6PoolOptions {
                    base: PoolOpenOptions {
                        pool_id: PoolId(1),
                        profile,
                        durability,
                        reserves: PoolReservesConfig::default(),
                        layout: LayoutConfig::default(),
                        l1_cache_bytes: 1024 * 1024,
                    },
                    compression: CompressionPolicy::default(),
                    dedup: DedupPolicy::default(),
                    audit: stage5::open_audit_sink(opts)?,
                    crypto: None,
                },
            )?;
            let meta_caps = core.meta().capabilities();
            let blob_caps = core.blob().capabilities();
            Ok(format_out(
                opts.json,
                json!({
                    "meta_capabilities": meta_caps,
                    "blob_capabilities": blob_caps,
                    "fuse_passthrough_probe": probe_fuse_passthrough(),
                }),
                format!(
                    "durable={} remote_blob={} compression={} dedup={} tiering={} range_read={}",
                    blob_caps.durable_persistence,
                    blob_caps.supports_remote_blob,
                    blob_caps.supports_compression,
                    blob_caps.supports_dedup,
                    blob_caps.supports_tiering,
                    blob_caps.supports_range_read,
                ),
            ))
        }
        "pool-open" => {
            let mut compress = CompressionPolicy::default();
            let mut dedup = DedupPolicy::default();
            let mut endpoint: Option<String> = None;
            let mut tiered = false;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--compress" => {
                        i += 1;
                        compress = parse_compression_flag(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --compress".into()))?,
                        )?;
                    }
                    "--dedup-domain" => {
                        i += 1;
                        let id = rest
                            .get(i)
                            .ok_or_else(|| FsError::InvalidArgument("missing --dedup-domain".into()))?
                            .parse::<u64>()
                            .map_err(|_| FsError::InvalidArgument("invalid --dedup-domain".into()))?;
                        dedup.enabled = true;
                        dedup.security_domain = SecurityDomainId(id);
                    }
                    "--allow-encrypted-dedup" => {
                        dedup.allow_under_full_encryption = true;
                    }
                    "--endpoint" => {
                        i += 1;
                        endpoint = rest.get(i).cloned();
                    }
                    "--tiered" => {
                        tiered = true;
                    }
                    other => {
                        return Err(FsError::InvalidArgument(format!(
                            "unknown pool-open option {other:?}"
                        )));
                    }
                }
                i += 1;
            }
            let (profile, durability) = crate::parse_profile(&opts.profile)?;
            let kind = if tiered {
                let remote = match endpoint {
                    Some(ep) => OpenDalConfig::s3(
                        "hoopafs",
                        ep,
                        "us-east-1",
                        "tier",
                        "ak",
                        "sk",
                        4 * 1024 * 1024,
                        PoolReservesConfig::default(),
                    ),
                    None => OpenDalConfig::fs(
                        opts.pool_path.join("cold_od"),
                        4 * 1024 * 1024,
                        PoolReservesConfig::default(),
                    ),
                };
                StorageBackendKind::Tiered {
                    hot_dir: opts.pool_path.clone(),
                    meta_kind: MetadataBackendKind::RouteD {
                        checkpoint_every: 64,
                    },
                    remote,
                    tiering: TieringPolicy::default(),
                }
            } else {
                crate::build_storage_kind(opts)?
            };
            let audit = stage5::open_audit_sink(opts)?;
            let core = open_pool_stage6(
                kind,
                Stage6PoolOptions {
                    base: PoolOpenOptions {
                        pool_id: PoolId(1),
                        profile,
                        durability,
                        reserves: PoolReservesConfig::default(),
                        layout: LayoutConfig {
                            inline_threshold: opts.inline_threshold,
                            ..Default::default()
                        },
                        l1_cache_bytes: 8 * 1024 * 1024,
                    },
                    compression: compress,
                    dedup,
                    audit,
                    crypto: None,
                },
            )?;
            let meta_caps = core.meta().capabilities();
            let blob_caps = core.blob().capabilities();
            Ok(format_out(
                opts.json,
                json!({
                    "meta_capabilities": meta_caps,
                    "blob_capabilities": blob_caps,
                }),
                format!(
                    "opened pool backend={} compression={} dedup={} tiering={}",
                    opts.backend,
                    blob_caps.supports_compression,
                    blob_caps.supports_dedup,
                    blob_caps.supports_tiering
                ),
            ))
        }
        "export-pfs" => {
            let mut src_dir: Option<PathBuf> = None;
            let mut portability = PortabilityProfile::Portable;
            let mut comp = CompressionPolicy::lz4();
            let mut free = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--src" => {
                        i += 1;
                        src_dir = rest.get(i).map(PathBuf::from);
                    }
                    "--compress" => {
                        i += 1;
                        comp = parse_compression_flag(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --compress".into()))?,
                        )?;
                    }
                    "--portability" => {
                        i += 1;
                        portability = parse_portability_flag(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --portability".into()))?,
                        )?;
                    }
                    other => free.push(other.to_string()),
                }
                i += 1;
            }
            let src = src_dir.ok_or_else(|| {
                FsError::InvalidArgument("usage: stage6 export-pfs --src <DIR> [--compress none|lz4|zstd] <OUT_PFS>".into())
            })?;
            let out_pfs = PathBuf::from(
                free.first()
                    .ok_or_else(|| FsError::InvalidArgument("missing <OUT_PFS>".into()))?,
            );
            let mut exp = ExportOptions {
                portability,
                strict_git: false,
                now_ns: now_unix_ns(),
                compression: Some(comp),
                ..ExportOptions::default()
            };
            if let Some(ref p) = opts.passphrase {
                let cipher = stage5::parse_cipher_flag(&opts.cipher)?;
                let kdf = if opts.kdf_fast {
                    KdfParams::fast_for_tests()
                } else {
                    KdfParams::default()
                };
                exp.encryption = Some(EncryptionPolicy {
                    scope: EncryptionScope::FullEncryption,
                    cipher,
                    kdf,
                    ..EncryptionPolicy::default()
                });
                exp.key_providers
                    .push(Arc::new(PassphraseKeyProvider::with_kdf(p, kdf)));
                exp.passphrase = Some(p.clone());
            }
            exp.audit = stage5::open_audit_sink(opts)?;
            let res = export_directory(&src, &out_pfs, &exp)?;
            Ok(format_out(
                opts.json,
                json!({ "header": res.header, "manifest": res.manifest }),
                format!(
                    "exported compressed .pfs {} (raw={}, stored={})",
                    out_pfs.display(),
                    res.manifest.total_unique_data_bytes,
                    res.header.data_len
                ),
            ))
        }
        "mount-archive" => {
            if rest.len() < 3 {
                return Err(FsError::InvalidArgument(
                    "usage: stage6 mount-archive <ZIP_OR_TAR> <ls|cat|stat> <PATH>".into(),
                ));
            }
            let path = PathBuf::from(&rest[0]);
            let action = rest[1].as_str();
            let target = rest[2].as_str();
            let lower: Box<dyn FrozenLower> = if rest[0].to_ascii_lowercase().ends_with(".zip") {
                Box::new(ZipFrozenLower::open(&path)?)
            } else {
                Box::new(TarFrozenLower::open(&path)?)
            };
            browse_frozen_lower(lower.as_ref(), action, target, opts)
        }
        "mount-remote-pfs" => {
            let mut selector = ImageViewSelector::Default;
            let mut cache_dir: Option<PathBuf> = None;
            let mut free = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--selector" => {
                        i += 1;
                        selector = parse_selector_flag(
                            rest.get(i)
                                .ok_or_else(|| FsError::InvalidArgument("missing --selector".into()))?,
                        )?;
                    }
                    "--cache-dir" => {
                        i += 1;
                        cache_dir = rest.get(i).map(PathBuf::from);
                    }
                    other => free.push(other.to_string()),
                }
                i += 1;
            }
            if free.len() < 3 {
                return Err(FsError::InvalidArgument(
                    "usage: stage6 mount-remote-pfs [--selector <SEL>] [--cache-dir <DIR>] <HTTP_URL> <ls|cat|stat> <PATH>".into(),
                ));
            }
            let src: Arc<dyn PfsByteSource> = Arc::new(HttpRangeSource::open(&free[0])?);
            let dc = match cache_dir {
                Some(d) => Some(Arc::new(DiskBlockCache::open(d)?)),
                None => None,
            };
            let mut kps = Vec::new();
            if let Some(ref p) = opts.passphrase {
                let cipher = stage5::parse_cipher_flag(&opts.cipher)?;
                kps.push(stage5::make_passphrase_provider(p, cipher, opts.kdf_fast));
            }
            let lower = PortableImageLower::open_source(
                src,
                selector,
                fs_image::DEFAULT_LAZY_CACHE_BYTES,
                dc,
                &kps,
                stage5::open_audit_sink(opts)?,
            )?;
            let out = browse_frozen_lower(&lower, &free[1], &free[2], opts)?;
            let _tel = lower.telemetry();
            Ok(out)
        }
        other => Err(FsError::InvalidArgument(format!(
            "unknown stage6 subcommand {other:?}"
        ))),
    }
}
