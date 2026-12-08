use fs_core::{FsError, FsResult};
use fs_storage::{OpenDalServiceConfig, RemoteRuntimeBridge, build_opendal_operator};
use opendal::Operator;
use parking_lot::Mutex;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::format::replace_file_atomic;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RangeReadStats {
    pub requests: u64,
    pub bytes_read: u64,
}

/// Abstract random-access byte source for `.pfs` lazy mount, inspection, and verification (`IMG-014`).
pub trait PfsByteSource: Send + Sync {
    fn len(&self) -> FsResult<u64>;
    fn read_exact_at(&self, offset: u64, len: usize) -> FsResult<Vec<u8>>;
    fn source_id(&self) -> String;
    fn range_stats(&self) -> RangeReadStats {
        RangeReadStats::default()
    }
}

/// Local filesystem `.pfs` byte source wrapping positional `File` reads.
pub struct LocalFileSource {
    path: PathBuf,
    file: Mutex<File>,
    file_len: u64,
    requests: AtomicU64,
    bytes_read: AtomicU64,
}

impl LocalFileSource {
    pub fn open(path: &Path) -> FsResult<Self> {
        let f = File::open(path).map_err(|e| FsError::Io(e.to_string()))?;
        let file_len = f.metadata().map_err(|e| FsError::Io(e.to_string()))?.len();
        Ok(Self {
            path: path.to_path_buf(),
            file: Mutex::new(f),
            file_len,
            requests: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        })
    }
}

impl PfsByteSource for LocalFileSource {
    fn len(&self) -> FsResult<u64> {
        Ok(self.file_len)
    }

    fn read_exact_at(&self, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| FsError::CorruptionDetected("read offset overflow".into()))?;
        if end > self.file_len {
            return Err(FsError::CorruptionDetected(format!(
                "pfs local read {}..{} exceeds file_len {}",
                offset, end, self.file_len
            )));
        }
        let mut fg = self.file.lock();
        fg.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut buf = vec![0u8; len];
        fg.read_exact(&mut buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes_read.fetch_add(len as u64, Ordering::Relaxed);
        Ok(buf)
    }

    fn source_id(&self) -> String {
        format!("file://{}", self.path.display())
    }

    fn range_stats(&self) -> RangeReadStats {
        RangeReadStats {
            requests: self.requests.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
        }
    }
}

/// Remote `.pfs` byte source backed by an `Apache OpenDAL` `Operator` (`S3`/`HTTP`/`FS`/`Memory`)
/// executing bounded range reads (`op.read_with(key).range(start..end)`).
pub struct OpenDalRangeSource {
    op: Operator,
    bridge: RemoteRuntimeBridge,
    key: String,
    label: String,
    total_len: u64,
    requests: AtomicU64,
    bytes_read: AtomicU64,
}

impl OpenDalRangeSource {
    pub fn from_config(cfg: &OpenDalServiceConfig, key: impl Into<String>) -> FsResult<Self> {
        let op = build_opendal_operator(cfg)?;
        let label = format!("opendal:{}", key.into());
        let key_str = label.strip_prefix("opendal:").unwrap_or("").to_string();
        Self::new(op, key_str, label)
    }

    pub fn new(op: Operator, key: impl Into<String>, label: impl Into<String>) -> FsResult<Self> {
        let key = key.into();
        let bridge = RemoteRuntimeBridge::new()?;
        let meta = bridge
            .block_on(op.stat(&key))
            .map_err(|e| FsError::Io(format!("opendal stat {}: {}", key, e)))?;
        let total_len = meta.content_length();
        Ok(Self {
            op,
            bridge,
            key,
            label: label.into(),
            total_len,
            requests: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        })
    }
}

impl PfsByteSource for OpenDalRangeSource {
    fn len(&self) -> FsResult<u64> {
        Ok(self.total_len)
    }

    fn read_exact_at(&self, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| FsError::CorruptionDetected("remote range offset overflow".into()))?;
        if end > self.total_len {
            return Err(FsError::CorruptionDetected(format!(
                "remote range {}..{} exceeds object len {}",
                offset, end, self.total_len
            )));
        }
        let buf = self
            .bridge
            .block_on(self.op.read_with(&self.key).range(offset..end))
            .map_err(|e| FsError::Io(format!("opendal range read {}: {}", self.key, e)))?;
        let vec = buf.to_vec();
        if vec.len() != len {
            return Err(FsError::CorruptionDetected(format!(
                "short remote range read for {}: got {} bytes, expected {}",
                self.key,
                vec.len(),
                len
            )));
        }
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes_read.fetch_add(len as u64, Ordering::Relaxed);
        Ok(vec)
    }

    fn source_id(&self) -> String {
        self.label.clone()
    }

    fn range_stats(&self) -> RangeReadStats {
        RangeReadStats {
            requests: self.requests.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
        }
    }
}

/// HTTP/HTTPS `Range` `.pfs` byte source (`IMG-014`).
pub struct HttpRangeSource {
    inner: OpenDalRangeSource,
}

impl HttpRangeSource {
    pub fn open(url: &str) -> FsResult<Self> {
        let scheme_idx = url.find("://").ok_or_else(|| {
            FsError::InvalidArgument(format!("invalid http(s) url {url:?}: missing scheme"))
        })?;
        let after_scheme = &url[scheme_idx + 3..];
        let (authority, path) = after_scheme.split_once('/').ok_or_else(|| {
            FsError::InvalidArgument(format!("invalid http(s) url {url:?}: missing path"))
        })?;
        if authority.is_empty() || path.is_empty() {
            return Err(FsError::InvalidArgument(format!(
                "invalid http(s) url {url:?}: empty host or path"
            )));
        }
        let endpoint = format!("{}://{}", &url[..scheme_idx], authority);
        let cfg = OpenDalServiceConfig::Http {
            endpoint,
            root: "/".to_string(),
        };
        let op = build_opendal_operator(&cfg)?;
        let inner = OpenDalRangeSource::new(op, path.trim_start_matches('/'), url.to_string())?;
        Ok(Self { inner })
    }
}

impl PfsByteSource for HttpRangeSource {
    fn len(&self) -> FsResult<u64> {
        self.inner.len()
    }

    fn read_exact_at(&self, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        self.inner.read_exact_at(offset, len)
    }

    fn source_id(&self) -> String {
        self.inner.source_id()
    }

    fn range_stats(&self) -> RangeReadStats {
        self.inner.range_stats()
    }
}

/// Persistent local verified-block cache (`INV-026`, `INV-031`).
/// Only blocks that pass BLAKE3 Merkle verification may be written here (via atomic replace).
pub struct DiskBlockCache {
    dir: PathBuf,
    hits: AtomicU64,
    writes: AtomicU64,
}

impl DiskBlockCache {
    pub fn open(dir: impl AsRef<Path>) -> FsResult<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self {
            dir,
            hits: AtomicU64::new(0),
            writes: AtomicU64::new(0),
        })
    }

    fn block_path(&self, root_hash: &[u8; 32], blk_idx: usize) -> PathBuf {
        let prefix = blake3::Hash::from(*root_hash).to_hex();
        self.dir.join(format!("{}_{:08}.blk", &prefix[..16], blk_idx))
    }

    pub fn get(&self, root_hash: &[u8; 32], blk_idx: usize) -> Option<Vec<u8>> {
        let path = self.block_path(root_hash, blk_idx);
        let bytes = fs::read(path).ok()?;
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(bytes)
    }

    pub fn put_verified(
        &self,
        root_hash: &[u8; 32],
        blk_idx: usize,
        stored_bytes: &[u8],
    ) -> FsResult<()> {
        let final_path = self.block_path(root_hash, blk_idx);
        if final_path.exists() {
            return Ok(());
        }
        let tmp_path = self.dir.join(format!(
            ".tmp_{}_{}_{}.blk",
            blk_idx,
            std::process::id(),
            fs_core::now_unix_ns()
        ));
        {
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp_path)
                .map_err(|e| FsError::Io(e.to_string()))?;
            f.write_all(stored_bytes)
                .map_err(|e| FsError::Io(e.to_string()))?;
            f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        }
        replace_file_atomic(&tmp_path, &final_path)?;
        self.writes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::Relaxed)
    }
}
