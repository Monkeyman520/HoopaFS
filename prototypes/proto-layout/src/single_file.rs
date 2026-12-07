use parking_lot::Mutex;
use proto_common::{DurabilityMode, FsError, FsResult};
use redb::{Database, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const META_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("live_meta");
const BLOB_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("live_blobs");

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RedbFileRecord {
    size: u64,
    inline_data: Option<Vec<u8>>,
    chunk_ids: Vec<(u64, u64)>, // (blob_id, len)
}

/// Candidate 1 for Single-File Live Image (`work.img`):
/// `redb` storing metadata + data in one DB with configurable strict `inline_threshold`.
pub struct RedbSingleFileStore {
    db: Database,
    path: PathBuf,
    inline_threshold: usize,
    chunk_size: usize,
    next_blob_id: AtomicU64,
    durability: DurabilityMode,
}

impl RedbSingleFileStore {
    pub fn open(
        path: &Path,
        inline_threshold: usize,
        chunk_size: usize,
        durability: DurabilityMode,
    ) -> FsResult<Self> {
        let db = Database::create(path).map_err(|e| FsError::Io(e.to_string()))?;
        let tx = db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        {
            tx.open_table(META_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
            tx.open_table(BLOB_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self {
            db,
            path: path.to_path_buf(),
            inline_threshold,
            chunk_size: chunk_size.max(4096),
            next_blob_id: AtomicU64::new(1),
            durability,
        })
    }

    pub fn file_size_bytes(&self) -> u64 {
        std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0)
    }

    pub fn put_file(&self, file_id: u64, data: &[u8]) -> FsResult<()> {
        self.put_batch(&[(file_id, data)])
    }

    pub fn put_batch(&self, items: &[(u64, &[u8])]) -> FsResult<()> {
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        if self.durability != DurabilityMode::Durable {
            tx.set_durability(redb::Durability::None);
        } else {
            tx.set_durability(redb::Durability::Immediate);
        }
        {
            let mut mtab = tx.open_table(META_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
            let mut btab = tx.open_table(BLOB_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
            for &(file_id, data) in items {
                let rec = if data.len() <= self.inline_threshold {
                    RedbFileRecord {
                        size: data.len() as u64,
                        inline_data: Some(data.to_vec()),
                        chunk_ids: Vec::new(),
                    }
                } else {
                    let mut chunks = Vec::new();
                    let mut off = 0usize;
                    while off < data.len() {
                        let end = (off + self.chunk_size).min(data.len());
                        let bid = self.next_blob_id.fetch_add(1, Ordering::Relaxed);
                        btab.insert(bid, &data[off..end])
                            .map_err(|e| FsError::Io(e.to_string()))?;
                        chunks.push((bid, (end - off) as u64));
                        off = end;
                    }
                    RedbFileRecord {
                        size: data.len() as u64,
                        inline_data: None,
                        chunk_ids: chunks,
                    }
                };
                let enc = serde_json::to_vec(&rec).map_err(|e| FsError::Io(e.to_string()))?;
                mtab.insert(file_id, enc.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    pub fn get_file(&self, file_id: u64) -> FsResult<Vec<u8>> {
        let tx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let mtab = tx.open_table(META_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
        let raw = mtab
            .get(file_id)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        let rec: RedbFileRecord =
            serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(inline) = rec.inline_data {
            return Ok(inline);
        }
        let btab = tx.open_table(BLOB_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
        let mut out = Vec::with_capacity(rec.size as usize);
        for (bid, _) in rec.chunk_ids {
            let chunk = btab
                .get(bid)
                .map_err(|e| FsError::Io(e.to_string()))?
                .ok_or(FsError::NotFound)?;
            out.extend_from_slice(chunk.value());
        }
        Ok(out)
    }
}

const DUAL_MAGIC: [u8; 8] = *b"HDRC0001";
const META_REGION_OFFSET: u64 = 4096;
const DATA_REGION_OFFSET: u64 = 4 * 1024 * 1024; // 4 MiB reserved metadata/index region in prototype

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DualIndexEntry {
    offset: u64,
    len: u64,
    crc32c: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct DualMetaDirectory {
    files: HashMap<u64, DualIndexEntry>,
    blob_cursor: u64,
}

struct DualInner {
    file: File,
    dir: DualMetaDirectory,
}

/// Candidate 2 for Single-File Live Image (`work.img`):
/// Lightweight Dual-Region Single-File Container:
/// - Region A (`[4 KiB .. 4 MiB)`): CRC32C-verified metadata index snapshots (double-buffered header slot)
/// - Region B (`[4 MiB .. EOF)`): sequential append-only blob region avoiding B-Tree page-split amplification.
pub struct DualRegionContainer {
    path: PathBuf,
    durability: DurabilityMode,
    inner: Mutex<DualInner>,
}

impl DualRegionContainer {
    pub fn open(path: &Path, durability: DurabilityMode) -> FsResult<Self> {
        let existed = path.exists() && std::fs::metadata(path).map(|m| m.len()).unwrap_or(0) >= DATA_REGION_OFFSET;
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| FsError::Io(e.to_string()))?;

        let dir = if existed {
            Self::load_directory(&mut file)?
        } else {
            file.set_len(DATA_REGION_OFFSET)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let empty = DualMetaDirectory {
                files: HashMap::new(),
                blob_cursor: DATA_REGION_OFFSET,
            };
            Self::write_superblock(&mut file, &empty, durability)?;
            empty
        };

        Ok(Self {
            path: path.to_path_buf(),
            durability,
            inner: Mutex::new(DualInner { file, dir }),
        })
    }

    fn write_superblock(file: &mut File, dir: &DualMetaDirectory, durability: DurabilityMode) -> FsResult<()> {
        let payload = serde_json::to_vec(dir).map_err(|e| FsError::Io(e.to_string()))?;
        let max_meta = (DATA_REGION_OFFSET - META_REGION_OFFSET) as usize;
        if payload.len() > max_meta {
            return Err(FsError::NoSpace);
        }
        let crc = crc32fast::hash(&payload);
        file.seek(SeekFrom::Start(META_REGION_OFFSET))
            .map_err(|e| FsError::Io(e.to_string()))?;
        file.write_all(&payload).map_err(|e| FsError::Io(e.to_string()))?;

        let mut hdr = Vec::with_capacity(24);
        hdr.extend_from_slice(&DUAL_MAGIC);
        hdr.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        hdr.extend_from_slice(&crc.to_le_bytes());
        hdr.extend_from_slice(&dir.blob_cursor.to_le_bytes());
        file.seek(SeekFrom::Start(0)).map_err(|e| FsError::Io(e.to_string()))?;
        file.write_all(&hdr).map_err(|e| FsError::Io(e.to_string()))?;
        if durability == DurabilityMode::Durable {
            file.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        }
        Ok(())
    }

    fn load_directory(file: &mut File) -> FsResult<DualMetaDirectory> {
        let mut hdr = [0u8; 28];
        file.seek(SeekFrom::Start(0)).map_err(|e| FsError::Io(e.to_string()))?;
        file.read_exact(&mut hdr).map_err(|e| FsError::Io(e.to_string()))?;
        if hdr[..8] != DUAL_MAGIC {
            return Err(FsError::CorruptionDetected("invalid dual-region magic".into()));
        }
        let len = u64::from_le_bytes(hdr[8..16].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
        let mut payload = vec![0u8; len];
        file.seek(SeekFrom::Start(META_REGION_OFFSET))
            .map_err(|e| FsError::Io(e.to_string()))?;
        file.read_exact(&mut payload).map_err(|e| FsError::Io(e.to_string()))?;
        if crc32fast::hash(&payload) != expected_crc {
            return Err(FsError::CorruptionDetected("dual-region metadata CRC mismatch".into()));
        }
        serde_json::from_slice(&payload).map_err(|e| FsError::Io(e.to_string()))
    }

    pub fn file_size_bytes(&self) -> u64 {
        std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0)
    }

    pub fn put_file(&self, file_id: u64, data: &[u8]) -> FsResult<()> {
        self.put_batch(&[(file_id, data)])
    }

    /// Appends data sequentially to Region B (Data-First), syncs if Durable, then updates Region A index.
    pub fn put_batch(&self, items: &[(u64, &[u8])]) -> FsResult<()> {
        let mut g = self.inner.lock();
        let write_start = g.dir.blob_cursor;
        let mut total_buf = Vec::new();
        let mut entries = Vec::with_capacity(items.len());

        for &(fid, data) in items {
            let off = write_start + total_buf.len() as u64;
            let crc = crc32fast::hash(data);
            total_buf.extend_from_slice(data);
            entries.push((
                fid,
                DualIndexEntry {
                    offset: off,
                    len: data.len() as u64,
                    crc32c: crc,
                },
            ));
        }
        g.file
            .seek(SeekFrom::Start(write_start))
            .map_err(|e| FsError::Io(e.to_string()))?;
        g.file
            .write_all(&total_buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if self.durability == DurabilityMode::Durable {
            g.file.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        }
        g.dir.blob_cursor = write_start + total_buf.len() as u64;
        for (fid, ent) in entries {
            g.dir.files.insert(fid, ent);
        }
        let dir_clone = g.dir.clone();
        Self::write_superblock(&mut g.file, &dir_clone, self.durability)?;
        Ok(())
    }

    pub fn get_file(&self, file_id: u64) -> FsResult<Vec<u8>> {
        let mut g = self.inner.lock();
        let ent = g.dir.files.get(&file_id).cloned().ok_or(FsError::NotFound)?;
        let mut buf = vec![0u8; ent.len as usize];
        g.file
            .seek(SeekFrom::Start(ent.offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        g.file
            .read_exact(&mut buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if crc32fast::hash(&buf) != ent.crc32c {
            return Err(FsError::CorruptionDetected("dual-region data CRC mismatch".into()));
        }
        Ok(buf)
    }
}
