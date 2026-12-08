use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, Dentry, DurabilityMode, FrozenLower, FsError, FsResult,
    InodeId, LocationGeneration, LowerNodeMeta, LowerOrigin, PhysicalLocation, PoolCapacityStats,
    PoolReservesConfig, ReserveClass,
};
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::lower::HostDirFrozenLower;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalMountProtocol {
    Nfs,
    Smb,
    PosixMount,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalMountProbe {
    pub reachable: bool,
    pub is_dir: bool,
    pub is_network_share: bool,
    pub fs_type: Option<String>,
    pub reason: Option<String>,
}

/// Probes whether `path` is an accessible OS-mounted directory / UNC network share (`INV-025`).
pub fn probe_external_mount(path: &Path, protocol: ExternalMountProtocol) -> ExternalMountProbe {
    let raw = path.to_string_lossy();
    let is_unc = raw.starts_with(r"\\");
    let meta = match fs::metadata(path) {
        Ok(m) => m,
        Err(e) => {
            return ExternalMountProbe {
                reachable: false,
                is_dir: false,
                is_network_share: is_unc,
                fs_type: None,
                reason: Some(format!("external mount {:?} unreachable: {}", path, e)),
            };
        }
    };
    if !meta.is_dir() {
        return ExternalMountProbe {
            reachable: false,
            is_dir: false,
            is_network_share: is_unc,
            fs_type: None,
            reason: Some(format!("external mount {:?} is not a directory", path)),
        };
    }

    #[cfg(target_os = "linux")]
    let (fs_type, is_net) = {
        let mut detected = None;
        if let Ok(mounts) = fs::read_to_string("/proc/mounts") {
            let target = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
            let target_s = target.to_string_lossy();
            let mut best_len = 0usize;
            for line in mounts.lines() {
                let cols: Vec<&str> = line.split_whitespace().collect();
                if cols.len() >= 3 && target_s.starts_with(cols[1]) && cols[1].len() >= best_len {
                    best_len = cols[1].len();
                    detected = Some(cols[2].to_string());
                }
            }
        }
        let net = is_unc
            || matches!(
                detected.as_deref(),
                Some("nfs" | "nfs4" | "cifs" | "smb3")
            );
        (detected, net)
    };
    #[cfg(not(target_os = "linux"))]
    let (fs_type, is_net) = (
        if is_unc { Some("smb_unc".into()) } else { None },
        is_unc,
    );

    if matches!(protocol, ExternalMountProtocol::Smb) && !is_net && cfg!(not(test)) {
        // Note: explicit check kept non-blocking when local directory explicitly uses PosixMount.
    }

    ExternalMountProbe {
        reachable: true,
        is_dir: true,
        is_network_share: is_net,
        fs_type,
        reason: None,
    }
}

/// OS-mounted NFS/SMB bridge (`ST-012`) usable as `BlobStore` and `FrozenLower`.
/// Declares conservative capabilities (`shared_transaction_domain = false`, `supports_remote_blob = true`)
/// and fails closed with `FsError::CapabilityUnsupported` when the mount is unavailable (`INV-025`).
pub struct ExternalMountBackend {
    root: PathBuf,
    protocol: ExternalMountProtocol,
    durability: DurabilityMode,
    reserves: PoolReservesConfig,
    probe: ExternalMountProbe,
    next_blob_id: AtomicU64,
    used_bytes: AtomicU64,
}

impl ExternalMountBackend {
    pub fn open(
        path: &Path,
        protocol: ExternalMountProtocol,
        durability: DurabilityMode,
        reserves: PoolReservesConfig,
        require_network_share: bool,
    ) -> FsResult<Self> {
        let probe = probe_external_mount(path, protocol);
        if !probe.reachable || !probe.is_dir {
            return Err(FsError::CapabilityUnsupported(
                probe
                    .reason
                    .unwrap_or_else(|| format!("external mount {:?} unavailable", path)),
            ));
        }
        if require_network_share && !probe.is_network_share {
            return Err(FsError::CapabilityUnsupported(format!(
                "path {:?} is not an OS-mounted {:?} network share (fs_type={:?})",
                path, protocol, probe.fs_type
            )));
        }
        let root = fs::canonicalize(path)
            .map_err(|e| FsError::Io(format!("canonicalize {:?}: {}", path, e)))?;
        Ok(Self {
            root,
            protocol,
            durability,
            reserves,
            probe,
            next_blob_id: AtomicU64::new(1),
            used_bytes: AtomicU64::new(0),
        })
    }

    pub fn probe(&self) -> &ExternalMountProbe {
        &self.probe
    }

    pub fn protocol(&self) -> ExternalMountProtocol {
        self.protocol
    }

    pub fn open_frozen_lower(&self) -> FsResult<HostDirFrozenLower> {
        HostDirFrozenLower::open(&self.root)
    }

    fn blob_path(&self, segment_id: u64) -> PathBuf {
        self.root.join(format!("ext_{:016x}.blob", segment_id))
    }
}

impl BlobStore for ExternalMountBackend {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durability != DurabilityMode::Volatile,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_remote_blob: true,
            ..Default::default()
        }
    }

    fn allocate_blob_id(&self) -> BlobId {
        BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed))
    }

    fn write_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let projected = self.used_bytes.load(Ordering::Relaxed) + data.len() as u64;
        if projected > self.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }
        let path = self.blob_path(blob_id.0);
        let tmp = self.root.join(format!("ext_{:016x}.tmp", blob_id.0));
        {
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp)
                .map_err(|e| FsError::Io(format!("external write {:?}: {}", tmp, e)))?;
            f.write_all(data)
                .map_err(|e| FsError::Io(format!("external write_all: {}", e)))?;
            if self.durability == DurabilityMode::Durable {
                f.sync_data()
                    .map_err(|e| FsError::Io(format!("external sync_data: {}", e)))?;
            }
        }
        fs::rename(&tmp, &path)
            .map_err(|e| FsError::Io(format!("external rename: {}", e)))?;
        self.used_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(PhysicalLocation {
            segment_id: blob_id.0,
            offset: 0,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc32fast::hash(data),
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let path = self.blob_path(location.segment_id);
        let data = fs::read(&path)
            .map_err(|e| FsError::Io(format!("external read {:?}: {}", path, e)))?;
        Ok(Bytes::from(data))
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        if offset >= location.len || len == 0 {
            return Ok(Bytes::new());
        }
        let avail = (location.len - offset).min(len as u64) as usize;
        let path = self.blob_path(location.segment_id);
        let mut f = File::open(&path)
            .map_err(|e| FsError::Io(format!("external open {:?}: {}", path, e)))?;
        f.seek(SeekFrom::Start(location.offset + offset))
            .map_err(|e| FsError::Io(format!("external seek: {}", e)))?;
        let mut buf = vec![0u8; avail];
        f.read_exact(&mut buf)
            .map_err(|e| FsError::Io(format!("external read_exact: {}", e)))?;
        Ok(Bytes::from(buf))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let data = self.read_blob(location)?;
        if data.len() as u64 != location.len || crc32fast::hash(&data) != location.crc32c {
            return Err(FsError::CorruptionDetected(format!(
                "external blob {} crc32c mismatch",
                location.segment_id
            )));
        }
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let path = self.blob_path(location.segment_id);
        match fs::remove_file(&path) {
            Ok(()) => {
                let prev = self.used_bytes.load(Ordering::Relaxed);
                self.used_bytes
                    .store(prev.saturating_sub(location.len), Ordering::Relaxed);
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(FsError::Io(format!("external remove {:?}: {}", path, e))),
        }
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let used = self.used_bytes.load(Ordering::Relaxed);
        PoolCapacityStats {
            total_capacity_bytes: self.reserves.total_capacity_bytes,
            used_bytes: used,
            metadata_reserve_bytes: self.reserves.metadata_reserve_bytes,
            maintenance_reserve_bytes: self.reserves.maintenance_reserve_bytes,
            emergency_reserve_bytes: self.reserves.emergency_reserve_bytes,
        }
    }
}

/// Thin `FrozenLower` wrapper delegating read-only traversal onto `ExternalMountBackend`.
pub struct ExternalMountFrozenLower {
    inner: HostDirFrozenLower,
    origin: LowerOrigin,
}

impl ExternalMountFrozenLower {
    pub fn open(backend: &ExternalMountBackend) -> FsResult<Self> {
        let inner = backend.open_frozen_lower()?;
        let fingerprint = match inner.origin() {
            LowerOrigin::HostDirectory { fingerprint, .. } => *fingerprint,
            _ => [0u8; 32],
        };
        let origin = LowerOrigin::HostDirectory {
            root_label: format!("ext://{:?}:{}", backend.protocol(), backend.root.display()),
            fingerprint,
        };
        Ok(Self { inner, origin })
    }
}

impl FrozenLower for ExternalMountFrozenLower {
    fn origin(&self) -> &LowerOrigin {
        &self.origin
    }

    fn root_inode(&self) -> InodeId {
        self.inner.root_inode()
    }

    fn stat(&self, lower_ino: InodeId) -> FsResult<LowerNodeMeta> {
        self.inner.stat(lower_ino)
    }

    fn lookup(&self, parent_ino: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        self.inner.lookup(parent_ino, name)
    }

    fn readdir(&self, parent_ino: InodeId) -> FsResult<Vec<Dentry>> {
        self.inner.readdir(parent_ino)
    }

    fn read_range(&self, lower_ino: InodeId, offset: u64, len: usize) -> FsResult<Bytes> {
        self.inner.read_range(lower_ino, offset, len)
    }
}
