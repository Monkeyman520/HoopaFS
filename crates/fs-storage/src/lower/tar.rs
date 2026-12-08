use bytes::Bytes;
use flate2::read::GzDecoder;
use fs_core::{
    Dentry, FrozenLower, FsError, FsResult, InodeId, LowerNodeMeta, LowerOrigin, NodeKind,
    ROOT_INODE_ID,
};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;
use tar::{Archive, EntryType};

use super::zip::normalize_archive_components;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TarCompression {
    Plain,
    Gzip,
    Zstd,
}

impl TarCompression {
    pub fn detect(path: &Path) -> Self {
        let lower = path.to_string_lossy().to_ascii_lowercase();
        if lower.ends_with(".tar.gz") || lower.ends_with(".tgz") {
            Self::Gzip
        } else if lower.ends_with(".tar.zst") || lower.ends_with(".tzst") {
            Self::Zstd
        } else {
            Self::Plain
        }
    }
}

#[derive(Debug, Clone)]
struct TarNode {
    meta: LowerNodeMeta,
    children: BTreeMap<String, InodeId>,
    payload: Bytes,
}

/// Read-only `FrozenLower` backed by `.tar`, `.tar.gz`, or `.tar.zst` archives (`ST-008`, `INV-012`).
pub struct TarFrozenLower {
    origin: LowerOrigin,
    nodes: HashMap<InodeId, TarNode>,
}

impl TarFrozenLower {
    pub fn open(path: &Path) -> FsResult<Self> {
        Self::open_with_compression(path, TarCompression::detect(path))
    }

    pub fn open_with_compression(path: &Path, compression: TarCompression) -> FsResult<Self> {
        let canonical = std::fs::canonicalize(path)
            .map_err(|e| FsError::Io(format!("open tar {:?}: {}", path, e)))?;
        let file = File::open(&canonical)
            .map_err(|e| FsError::Io(format!("open tar {:?}: {}", canonical, e)))?;
        let reader = BufReader::new(file);

        match compression {
            TarCompression::Plain => Self::load_archive(&canonical, Archive::new(reader)),
            TarCompression::Gzip => {
                Self::load_archive(&canonical, Archive::new(GzDecoder::new(reader)))
            }
            TarCompression::Zstd => {
                let dec = zstd::stream::Decoder::new(reader)
                    .map_err(|e| FsError::IncompatibleFormat(format!("zstd tar open: {}", e)))?;
                Self::load_archive(&canonical, Archive::new(dec))
            }
        }
    }

    fn load_archive<R: Read>(canonical: &Path, mut archive: Archive<R>) -> FsResult<Self> {
        let mut nodes = HashMap::new();
        nodes.insert(
            ROOT_INODE_ID,
            TarNode {
                meta: LowerNodeMeta {
                    lower_ino: ROOT_INODE_ID,
                    kind: NodeKind::Dir,
                    mode: 0o555,
                    uid: 0,
                    gid: 0,
                    size: 0,
                    atime_ns: 0,
                    mtime_ns: 0,
                    ctime_ns: 0,
                    symlink_target: None,
                },
                children: BTreeMap::new(),
                payload: Bytes::new(),
            },
        );
        let mut next_ino = ROOT_INODE_ID.0 + 1;
        let mut hasher = blake3::Hasher::new();

        let entries = archive
            .entries()
            .map_err(|e| FsError::IncompatibleFormat(format!("invalid tar archive: {}", e)))?;
        for entry_res in entries {
            let mut entry = entry_res
                .map_err(|e| FsError::CorruptionDetected(format!("tar entry error: {}", e)))?;
            let path_str = entry
                .path()
                .map_err(|e| FsError::IncompatibleFormat(format!("tar entry path: {}", e)))?
                .to_string_lossy()
                .into_owned();
            let parts = normalize_archive_components(&path_str)?;
            if parts.is_empty() {
                continue;
            }
            let header = entry.header();
            let entry_type = header.entry_type();
            let mode = header.mode().unwrap_or(0o444) & 0o7777;
            let mtime_ns = header.mtime().unwrap_or(0).saturating_mul(1_000_000_000);
            let uid = header.uid().unwrap_or(0) as u32;
            let gid = header.gid().unwrap_or(0) as u32;

            let symlink_target = if entry_type == EntryType::Symlink {
                entry
                    .link_name()
                    .map_err(|e| FsError::Io(format!("tar link_name: {}", e)))?
                    .map(|p| p.to_string_lossy().into_owned())
            } else {
                None
            };

            let mut cur = ROOT_INODE_ID;
            for dir_part in &parts[..parts.len() - 1] {
                let child = nodes
                    .get(&cur)
                    .and_then(|n| n.children.get(dir_part).copied());
                cur = match child {
                    Some(id) => id,
                    None => {
                        let id = InodeId(next_ino);
                        next_ino += 1;
                        nodes.insert(
                            id,
                            TarNode {
                                meta: LowerNodeMeta {
                                    lower_ino: id,
                                    kind: NodeKind::Dir,
                                    mode: 0o555,
                                    uid: 0,
                                    gid: 0,
                                    size: 0,
                                    atime_ns: 0,
                                    mtime_ns: 0,
                                    ctime_ns: 0,
                                    symlink_target: None,
                                },
                                children: BTreeMap::new(),
                                payload: Bytes::new(),
                            },
                        );
                        nodes
                            .get_mut(&cur)
                            .expect("parent")
                            .children
                            .insert(dir_part.clone(), id);
                        id
                    }
                };
            }

            let leaf = parts.last().expect("non-empty").clone();
            if entry_type == EntryType::Directory {
                if !nodes
                    .get(&cur)
                    .expect("parent")
                    .children
                    .contains_key(&leaf)
                {
                    let id = InodeId(next_ino);
                    next_ino += 1;
                    nodes.insert(
                        id,
                        TarNode {
                            meta: LowerNodeMeta {
                                lower_ino: id,
                                kind: NodeKind::Dir,
                                mode: mode & !0o222,
                                uid,
                                gid,
                                size: 0,
                                atime_ns: mtime_ns,
                                mtime_ns,
                                ctime_ns: mtime_ns,
                                symlink_target: None,
                            },
                            children: BTreeMap::new(),
                            payload: Bytes::new(),
                        },
                    );
                    nodes
                        .get_mut(&cur)
                        .expect("parent")
                        .children
                        .insert(leaf, id);
                }
            } else if entry_type == EntryType::Symlink {
                let target = symlink_target.unwrap_or_default();
                hasher.update(path_str.as_bytes());
                hasher.update(target.as_bytes());
                let id = InodeId(next_ino);
                next_ino += 1;
                nodes.insert(
                    id,
                    TarNode {
                        meta: LowerNodeMeta {
                            lower_ino: id,
                            kind: NodeKind::Symlink,
                            mode: 0o777,
                            uid,
                            gid,
                            size: target.len() as u64,
                            atime_ns: mtime_ns,
                            mtime_ns,
                            ctime_ns: mtime_ns,
                            symlink_target: Some(target),
                        },
                        children: BTreeMap::new(),
                        payload: Bytes::new(),
                    },
                );
                nodes
                    .get_mut(&cur)
                    .expect("parent")
                    .children
                    .insert(leaf, id);
            } else if entry_type == EntryType::Regular {
                let mut data = Vec::new();
                entry
                    .read_to_end(&mut data)
                    .map_err(|e| FsError::Io(format!("tar read file: {}", e)))?;
                hasher.update(path_str.as_bytes());
                hasher.update(&data);
                let size = data.len() as u64;
                let id = InodeId(next_ino);
                next_ino += 1;
                nodes.insert(
                    id,
                    TarNode {
                        meta: LowerNodeMeta {
                            lower_ino: id,
                            kind: NodeKind::File,
                            mode: mode & !0o222,
                            uid,
                            gid,
                            size,
                            atime_ns: mtime_ns,
                            mtime_ns,
                            ctime_ns: mtime_ns,
                            symlink_target: None,
                        },
                        children: BTreeMap::new(),
                        payload: Bytes::from(data),
                    },
                );
                nodes
                    .get_mut(&cur)
                    .expect("parent")
                    .children
                    .insert(leaf, id);
            }
        }

        let origin = LowerOrigin::HostDirectory {
            root_label: format!("tar://{}", canonical.to_string_lossy()),
            fingerprint: *hasher.finalize().as_bytes(),
        };
        Ok(Self { origin, nodes })
    }
}

impl FrozenLower for TarFrozenLower {
    fn origin(&self) -> &LowerOrigin {
        &self.origin
    }

    fn root_inode(&self) -> InodeId {
        ROOT_INODE_ID
    }

    fn stat(&self, lower_ino: InodeId) -> FsResult<LowerNodeMeta> {
        self.nodes
            .get(&lower_ino)
            .map(|n| n.meta.clone())
            .ok_or(FsError::NotFound)
    }

    fn lookup(&self, parent_ino: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        let node = self.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
        if node.meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok(node.children.get(name).copied())
    }

    fn readdir(&self, parent_ino: InodeId) -> FsResult<Vec<Dentry>> {
        let node = self.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
        if node.meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok(node
            .children
            .iter()
            .map(|(name, &inode_id)| Dentry {
                name: name.clone(),
                inode_id,
            })
            .collect())
    }

    fn read_range(&self, lower_ino: InodeId, offset: u64, len: usize) -> FsResult<Bytes> {
        let node = self.nodes.get(&lower_ino).ok_or(FsError::NotFound)?;
        if node.meta.kind == NodeKind::Dir {
            return Err(FsError::IsADirectory);
        }
        if offset >= node.payload.len() as u64 || len == 0 {
            return Ok(Bytes::new());
        }
        let start = offset as usize;
        let end = start.saturating_add(len).min(node.payload.len());
        Ok(node.payload.slice(start..end))
    }
}
