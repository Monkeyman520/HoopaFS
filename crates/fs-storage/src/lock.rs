use fs_core::{FsError, FsResult};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

static IN_PROCESS_LOCKS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

fn process_locks() -> &'static Mutex<HashSet<PathBuf>> {
    IN_PROCESS_LOCKS.get_or_init(|| Mutex::new(HashSet::new()))
}

fn normalize_lock_path(path: &Path) -> FsResult<PathBuf> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| FsError::Io(e.to_string()))?;
        }
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| FsError::Io(e.to_string()))?
            .join(path)
    };
    if let Some(parent) = abs.parent() {
        if let Ok(canon_parent) = std::fs::canonicalize(parent) {
            if let Some(name) = abs.file_name() {
                return Ok(canon_parent.join(name));
            }
        }
    }
    Ok(abs)
}

/// Exclusive single-writer OS + in-process lock for persistent pools and live images
/// (CONSTITUTION Art. 1 §3, ADR-0001, ADR-0012).
#[derive(Debug)]
pub struct PoolLock {
    lock_path: PathBuf,
    file: File,
}

impl PoolLock {
    pub fn acquire(lock_path: &Path) -> FsResult<Self> {
        let canonical = normalize_lock_path(lock_path)?;
        {
            let mut set = process_locks().lock();
            if set.contains(&canonical) {
                return Err(FsError::PoolLocked(canonical.display().to_string()));
            }
            set.insert(canonical.clone());
        }

        let open_res = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&canonical);

        let file = match open_res {
            Ok(f) => f,
            Err(e) => {
                process_locks().lock().remove(&canonical);
                return Err(FsError::Io(e.to_string()));
            }
        };

        if let Err(e) = file.try_lock() {
            process_locks().lock().remove(&canonical);
            return Err(FsError::PoolLocked(format!(
                "{} ({})",
                canonical.display(),
                e
            )));
        }

        Ok(Self {
            lock_path: canonical,
            file,
        })
    }

    pub fn path(&self) -> &Path {
        &self.lock_path
    }
}

impl Drop for PoolLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
        process_locks().lock().remove(&self.lock_path);
    }
}
