use bytes::Bytes;
use fs_core::{
    Dentry, FrozenLower, FsError, FsResult, InodeId, LowerNodeMeta, LowerOrigin, NodeKind,
    ROOT_INODE_ID, SeekWhence,
};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

#[derive(Debug, Clone)]
struct HostEntry {
    meta: LowerNodeMeta,
    host_path: PathBuf,
    children: BTreeMap<String, InodeId>,
}

/// Immutable read-only host-directory `FrozenLower` (`ADR-0013`).
/// Snapshots directory metadata & computes a BLAKE3 origin fingerprint at attach time;
/// external live host mutations remain unsupported in P0 (deferred to P1/Phase 2.5).
pub struct HostDirFrozenLower {
    origin: LowerOrigin,
    entries: HashMap<InodeId, HostEntry>,
}

impl HostDirFrozenLower {
    pub fn open(root_dir: &Path) -> FsResult<Self> {
        let canonical = std::fs::canonicalize(root_dir)
            .map_err(|e| FsError::Io(format!("canonicalize {:?}: {}", root_dir, e)))?;
        let root_sm = std::fs::symlink_metadata(&canonical)
            .map_err(|e| FsError::Io(format!("stat {:?}: {}", canonical, e)))?;
        if !root_sm.is_dir() {
            return Err(FsError::NotADirectory);
        }

        let mut entries = HashMap::new();
        let mut next_ino = ROOT_INODE_ID.0 + 1;
        let mut hasher = blake3::Hasher::new();

        let root_meta = to_lower_meta(ROOT_INODE_ID, &root_sm, None);
        entries.insert(
            ROOT_INODE_ID,
            HostEntry {
                meta: root_meta,
                host_path: canonical.clone(),
                children: BTreeMap::new(),
            },
        );

        Self::walk_dir(
            &canonical,
            "",
            ROOT_INODE_ID,
            &mut next_ino,
            &mut entries,
            &mut hasher,
        )?;

        let fingerprint = *hasher.finalize().as_bytes();
        let origin = LowerOrigin::HostDirectory {
            root_label: canonical.to_string_lossy().into_owned(),
            fingerprint,
        };
        Ok(Self { origin, entries })
    }

    fn walk_dir(
        dir_path: &Path,
        rel_prefix: &str,
        dir_ino: InodeId,
        next_ino: &mut u64,
        entries: &mut HashMap<InodeId, HostEntry>,
        hasher: &mut blake3::Hasher,
    ) -> FsResult<()> {
        let mut dir_items: BTreeMap<String, PathBuf> = BTreeMap::new();
        let rd = std::fs::read_dir(dir_path)
            .map_err(|e| FsError::Io(format!("read_dir {:?}: {}", dir_path, e)))?;
        for res in rd {
            let entry = res.map_err(|e| FsError::Io(e.to_string()))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            dir_items.insert(name, entry.path());
        }

        let mut child_map = BTreeMap::new();
        for (name, path) in dir_items {
            let sm = std::fs::symlink_metadata(&path)
                .map_err(|e| FsError::Io(format!("lstat {:?}: {}", path, e)))?;
            let rel = if rel_prefix.is_empty() {
                name.clone()
            } else {
                format!("{}/{}", rel_prefix, name)
            };

            let ino = InodeId(*next_ino);
            *next_ino += 1;

            let sym_target = if sm.file_type().is_symlink() {
                let t = std::fs::read_link(&path)
                    .map_err(|e| FsError::Io(format!("readlink {:?}: {}", path, e)))?;
                Some(t.to_string_lossy().into_owned())
            } else {
                None
            };

            let meta = to_lower_meta(ino, &sm, sym_target);
            hasher.update(rel.as_bytes());
            hasher.update(&[meta.kind as u8]);
            hasher.update(&meta.size.to_le_bytes());
            hasher.update(&meta.mtime_ns.to_le_bytes());
            hasher.update(&meta.mode.to_le_bytes());
            if let Some(ref tgt) = meta.symlink_target {
                hasher.update(tgt.as_bytes());
            }

            child_map.insert(name, ino);
            entries.insert(
                ino,
                HostEntry {
                    meta: meta.clone(),
                    host_path: path.clone(),
                    children: BTreeMap::new(),
                },
            );

            if meta.kind == NodeKind::Dir {
                Self::walk_dir(&path, &rel, ino, next_ino, entries, hasher)?;
            }
        }

        if let Some(parent) = entries.get_mut(&dir_ino) {
            parent.children = child_map;
        }
        Ok(())
    }
}

fn to_lower_meta(
    ino: InodeId,
    sm: &std::fs::Metadata,
    symlink_target: Option<String>,
) -> LowerNodeMeta {
    let ft = sm.file_type();
    let kind = if ft.is_symlink() {
        NodeKind::Symlink
    } else if ft.is_dir() {
        NodeKind::Dir
    } else {
        NodeKind::File
    };
    let size = match kind {
        NodeKind::File => sm.len(),
        NodeKind::Symlink => symlink_target.as_ref().map(|s| s.len() as u64).unwrap_or(0),
        NodeKind::Dir => 0,
    };

    #[cfg(unix)]
    let (mode, uid, gid) = {
        use std::os::unix::fs::MetadataExt;
        (sm.mode() & 0o7777, sm.uid(), sm.gid())
    };
    #[cfg(not(unix))]
    let (mode, uid, gid) = {
        let base = match kind {
            NodeKind::Dir => 0o755,
            NodeKind::Symlink => 0o777,
            NodeKind::File => {
                if sm.permissions().readonly() {
                    0o444
                } else {
                    0o644
                }
            }
        };
        (base, 0u32, 0u32)
    };

    let to_ns = |t: std::io::Result<std::time::SystemTime>| -> u64 {
        t.ok()
            .and_then(|st| st.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    };

    LowerNodeMeta {
        lower_ino: ino,
        kind,
        mode,
        uid,
        gid,
        size,
        atime_ns: to_ns(sm.accessed()),
        mtime_ns: to_ns(sm.modified()),
        ctime_ns: to_ns(sm.modified()),
        symlink_target,
    }
}

impl FrozenLower for HostDirFrozenLower {
    fn origin(&self) -> &LowerOrigin {
        &self.origin
    }

    fn root_inode(&self) -> InodeId {
        ROOT_INODE_ID
    }

    fn stat(&self, lower_ino: InodeId) -> FsResult<LowerNodeMeta> {
        self.entries
            .get(&lower_ino)
            .map(|e| e.meta.clone())
            .ok_or(FsError::NotFound)
    }

    fn lookup(&self, parent_ino: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        let dir = self.entries.get(&parent_ino).ok_or(FsError::NotFound)?;
        if dir.meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok(dir.children.get(name).copied())
    }

    fn readdir(&self, parent_ino: InodeId) -> FsResult<Vec<Dentry>> {
        let dir = self.entries.get(&parent_ino).ok_or(FsError::NotFound)?;
        if dir.meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok(dir
            .children
            .iter()
            .map(|(name, &ino)| Dentry {
                name: name.clone(),
                inode_id: ino,
            })
            .collect())
    }

    fn read_range(&self, lower_ino: InodeId, offset: u64, len: usize) -> FsResult<Bytes> {
        let entry = self.entries.get(&lower_ino).ok_or(FsError::NotFound)?;
        if entry.meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        if len == 0 || offset >= entry.meta.size {
            return Ok(Bytes::new());
        }
        let avail = (entry.meta.size - offset).min(len as u64) as usize;
        let mut f = File::open(&entry.host_path)
            .map_err(|e| FsError::Io(format!("open lower {:?}: {}", entry.host_path, e)))?;
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| FsError::Io(format!("seek lower {:?}: {}", entry.host_path, e)))?;
        let mut buf = vec![0u8; avail];
        let mut filled = 0usize;
        while filled < avail {
            let n = f
                .read(&mut buf[filled..])
                .map_err(|e| FsError::Io(format!("read lower {:?}: {}", entry.host_path, e)))?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        buf.truncate(filled);
        Ok(Bytes::from(buf))
    }

    fn getxattr(&self, lower_ino: InodeId, _name: &str) -> FsResult<Vec<u8>> {
        let _ = self.entries.get(&lower_ino).ok_or(FsError::NotFound)?;
        Err(FsError::NotFound)
    }

    fn listxattr(&self, lower_ino: InodeId) -> FsResult<Vec<String>> {
        let _ = self.entries.get(&lower_ino).ok_or(FsError::NotFound)?;
        Ok(Vec::new())
    }

    fn lseek_hole(&self, lower_ino: InodeId, offset: u64, whence: SeekWhence) -> FsResult<u64> {
        let entry = self.entries.get(&lower_ino).ok_or(FsError::NotFound)?;
        if entry.meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        if offset >= entry.meta.size {
            return Err(FsError::InvalidArgument("ENXIO: offset past EOF".into()));
        }
        match whence {
            SeekWhence::Data => Ok(offset),
            SeekWhence::Hole => Ok(entry.meta.size),
        }
    }
}
