use parking_lot::{Mutex, RwLock};
use proto_common::{DurabilityMode, FsError, FsResult};
use redb::{Database, TableDefinition};
use rusqlite::{params, Connection};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

const KV_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");

/// Internal ordered transactional KV abstraction inside `proto-meta`.
/// Never exposed across `proto-common`.
pub trait TransactionalKv: Send + Sync {
    fn backend_name(&self) -> &'static str;
    fn durability_mode(&self) -> DurabilityMode;
    fn get(&self, key: &[u8]) -> FsResult<Option<Vec<u8>>>;
    fn scan_prefix(&self, prefix: &[u8]) -> FsResult<Vec<(Vec<u8>, Vec<u8>)>>;
    fn apply_batch(&self, puts: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> FsResult<()>;
    fn sync_durable(&self) -> FsResult<()>;
    fn bytes_written(&self) -> u64;
    fn approx_memory_bytes(&self) -> usize;
}

/// Pure in-memory ordered KV (`Volatile`).
pub struct MemKv {
    map: RwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
    written: AtomicU64,
}

impl MemKv {
    pub fn new() -> Self {
        Self {
            map: RwLock::new(BTreeMap::new()),
            written: AtomicU64::new(0),
        }
    }
}

impl Default for MemKv {
    fn default() -> Self {
        Self::new()
    }
}

impl TransactionalKv for MemKv {
    fn backend_name(&self) -> &'static str {
        "memory"
    }

    fn durability_mode(&self) -> DurabilityMode {
        DurabilityMode::Volatile
    }

    fn get(&self, key: &[u8]) -> FsResult<Option<Vec<u8>>> {
        Ok(self.map.read().get(key).cloned())
    }

    fn scan_prefix(&self, prefix: &[u8]) -> FsResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let g = self.map.read();
        let mut out = Vec::new();
        for (k, v) in g.range(prefix.to_vec()..) {
            if !k.starts_with(prefix) {
                break;
            }
            out.push((k.clone(), v.clone()));
        }
        Ok(out)
    }

    fn apply_batch(&self, puts: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> FsResult<()> {
        let mut g = self.map.write();
        let mut bytes = 0u64;
        for (k, v) in puts {
            bytes += (k.len() + v.len()) as u64;
            g.insert(k, v);
        }
        for k in deletes {
            g.remove(&k);
        }
        self.written.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn sync_durable(&self) -> FsResult<()> {
        Ok(())
    }

    fn bytes_written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }

    fn approx_memory_bytes(&self) -> usize {
        self.map
            .read()
            .iter()
            .map(|(k, v)| k.len() + v.len() + 64)
            .sum()
    }
}

/// `redb`-backed ordered transactional KV (`Writeback` or `Durable`).
pub struct RedbKv {
    db: Database,
    durability: DurabilityMode,
    written: AtomicU64,
    db_path: std::path::PathBuf,
}

impl RedbKv {
    pub fn open(path: &Path, durability: DurabilityMode) -> FsResult<Self> {
        let db = Database::create(path).map_err(|e| FsError::Io(e.to_string()))?;
        let txn = db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        {
            txn.open_table(KV_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        txn.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self {
            db,
            durability,
            written: AtomicU64::new(0),
            db_path: path.to_path_buf(),
        })
    }
}

impl TransactionalKv for RedbKv {
    fn backend_name(&self) -> &'static str {
        "redb"
    }

    fn durability_mode(&self) -> DurabilityMode {
        self.durability
    }

    fn get(&self, key: &[u8]) -> FsResult<Option<Vec<u8>>> {
        let txn = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let table = txn
            .open_table(KV_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let val = table
            .get(key)
            .map_err(|e| FsError::Io(e.to_string()))?
            .map(|g| g.value().to_vec());
        Ok(val)
    }

    fn scan_prefix(&self, prefix: &[u8]) -> FsResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let txn = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let table = txn
            .open_table(KV_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut out = Vec::new();
        for item in table
            .range(prefix..)
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
            let kb = k.value();
            if !kb.starts_with(prefix) {
                break;
            }
            out.push((kb.to_vec(), v.value().to_vec()));
        }
        Ok(out)
    }

    fn apply_batch(&self, puts: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> FsResult<()> {
        let mut txn = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        match self.durability {
            DurabilityMode::Volatile | DurabilityMode::Writeback => {
                txn.set_durability(redb::Durability::None);
            }
            DurabilityMode::Durable => {
                txn.set_durability(redb::Durability::Immediate);
            }
        }
        let mut bytes = 0u64;
        {
            let mut table = txn
                .open_table(KV_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for (k, v) in puts {
                bytes += (k.len() + v.len()) as u64;
                table
                    .insert(k.as_slice(), v.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
            for k in deletes {
                table
                    .remove(k.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        txn.commit().map_err(|e| FsError::Io(e.to_string()))?;
        self.written.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn sync_durable(&self) -> FsResult<()> {
        let mut txn = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        txn.set_durability(redb::Durability::Immediate);
        txn.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn bytes_written(&self) -> u64 {
        std::fs::metadata(&self.db_path)
            .map(|m| m.len())
            .unwrap_or_else(|_| self.written.load(Ordering::Relaxed))
    }

    fn approx_memory_bytes(&self) -> usize {
        0
    }
}

/// `SQLite` WAL reference backend (`synchronous=NORMAL` -> `Writeback`; `synchronous=FULL` -> `Durable`).
pub struct SqliteKv {
    conn: Mutex<Connection>,
    durability: DurabilityMode,
    written: AtomicU64,
    db_path: std::path::PathBuf,
}

impl SqliteKv {
    pub fn open(path: &Path, durability: DurabilityMode) -> FsResult<Self> {
        let conn = Connection::open(path).map_err(|e| FsError::Io(e.to_string()))?;
        let sync_mode = match durability {
            DurabilityMode::Durable => "FULL",
            DurabilityMode::Writeback | DurabilityMode::Volatile => "NORMAL",
        };
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = {sync_mode};
             PRAGMA temp_store = MEMORY;
             CREATE TABLE IF NOT EXISTS kv (
                 k BLOB PRIMARY KEY,
                 v BLOB NOT NULL
             );"
        ))
        .map_err(|e| FsError::Io(e.to_string()))?;

        Ok(Self {
            conn: Mutex::new(conn),
            durability,
            written: AtomicU64::new(0),
            db_path: path.to_path_buf(),
        })
    }
}

impl TransactionalKv for SqliteKv {
    fn backend_name(&self) -> &'static str {
        match self.durability {
            DurabilityMode::Durable => "sqlite-wal-full",
            _ => "sqlite-wal-normal",
        }
    }

    fn durability_mode(&self) -> DurabilityMode {
        self.durability
    }

    fn get(&self, key: &[u8]) -> FsResult<Option<Vec<u8>>> {
        let g = self.conn.lock();
        let mut stmt = g
            .prepare_cached("SELECT v FROM kv WHERE k = ?1")
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut rows = stmt
            .query(params![key])
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(row) = rows.next().map_err(|e| FsError::Io(e.to_string()))? {
            let v: Vec<u8> = row.get(0).map_err(|e| FsError::Io(e.to_string()))?;
            Ok(Some(v))
        } else {
            Ok(None)
        }
    }

    fn scan_prefix(&self, prefix: &[u8]) -> FsResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut end = prefix.to_vec();
        let mut has_upper = false;
        for b in end.iter_mut().rev() {
            if *b < 0xFF {
                *b += 1;
                has_upper = true;
                break;
            }
        }
        let g = self.conn.lock();
        let mut out = Vec::new();
        if has_upper {
            let mut stmt = g
                .prepare_cached("SELECT k, v FROM kv WHERE k >= ?1 AND k < ?2 ORDER BY k")
                .map_err(|e| FsError::Io(e.to_string()))?;
            let mut rows = stmt
                .query(params![prefix, end])
                .map_err(|e| FsError::Io(e.to_string()))?;
            while let Some(row) = rows.next().map_err(|e| FsError::Io(e.to_string()))? {
                out.push((
                    row.get(0).map_err(|e| FsError::Io(e.to_string()))?,
                    row.get(1).map_err(|e| FsError::Io(e.to_string()))?,
                ));
            }
        } else {
            let mut stmt = g
                .prepare_cached("SELECT k, v FROM kv WHERE k >= ?1 ORDER BY k")
                .map_err(|e| FsError::Io(e.to_string()))?;
            let mut rows = stmt
                .query(params![prefix])
                .map_err(|e| FsError::Io(e.to_string()))?;
            while let Some(row) = rows.next().map_err(|e| FsError::Io(e.to_string()))? {
                out.push((
                    row.get(0).map_err(|e| FsError::Io(e.to_string()))?,
                    row.get(1).map_err(|e| FsError::Io(e.to_string()))?,
                ));
            }
        }
        Ok(out)
    }

    fn apply_batch(&self, puts: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> FsResult<()> {
        let mut g = self.conn.lock();
        let tx = g.transaction().map_err(|e| FsError::Io(e.to_string()))?;
        let mut bytes = 0u64;
        {
            let mut ins = tx
                .prepare_cached("INSERT OR REPLACE INTO kv (k, v) VALUES (?1, ?2)")
                .map_err(|e| FsError::Io(e.to_string()))?;
            for (k, v) in puts {
                bytes += (k.len() + v.len()) as u64;
                ins.execute(params![k, v])
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
            let mut del = tx
                .prepare_cached("DELETE FROM kv WHERE k = ?1")
                .map_err(|e| FsError::Io(e.to_string()))?;
            for k in deletes {
                del.execute(params![k])
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        self.written.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn sync_durable(&self) -> FsResult<()> {
        let g = self.conn.lock();
        g.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn bytes_written(&self) -> u64 {
        let wal = self.db_path.with_extension("sqlite-wal");
        let main_sz = std::fs::metadata(&self.db_path).map(|m| m.len()).unwrap_or(0);
        let wal_sz = std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);
        (main_sz + wal_sz).max(self.written.load(Ordering::Relaxed))
    }

    fn approx_memory_bytes(&self) -> usize {
        0
    }
}
