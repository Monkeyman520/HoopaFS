use bytes::Bytes;
use fs_core::{
    Dentry, FrozenLower, FsError, FsResult, InodeId, LowerNodeMeta, LowerOrigin, NodeKind,
    ROOT_INODE_ID,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;
use zip::ZipArchive;

#[derive(Debug, Clone)]
enum ZipEntryData {
    Dir,
    File { zip_index: usize, size: u64 },
    Symlink,
}

#[derive(Debug, Clone)]
struct ZipNode {
    meta: LowerNodeMeta,
    children: BTreeMap<String, InodeId>,
    data: ZipEntryData,
}

/// Validates and normalizes an archive relative path strictly preventing traversal (`INV-012`).
pub(crate) fn normalize_archive_components(raw_name: &str) -> FsResult<Vec<String>> {
    if raw_name.contains('\0') {
        return Err(FsError::NamespaceEscape(
            "archive entry contains NUL byte".into(),
        ));
    }
    if raw_name.starts_with('/') || raw_name.starts_with('\\') {
        return Err(FsError::NamespaceEscape(format!(
            "archive entry {:?} attempts absolute path escape",
            raw_name
        )));
    }
    // Reject Windows drive prefix like `C:\foo`
    if raw_name.len() >= 2 && raw_name.as_bytes()[1] == b':' {
        return Err(FsError::NamespaceEscape(format!(
            "archive entry {:?} contains drive prefix",
            raw_name
        )));
    }
    let mut parts = Vec::new();
    for seg in raw_name.split(['/', '\\']) {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err(FsError::NamespaceEscape(format!(
                "archive entry {:?} attempts parent directory traversal (..)",
                raw_name
            )));
        }
        parts.push(seg.to_string());
    }
    Ok(parts)
}

/// Read-only `FrozenLower` backed by a `.zip` archive (`Stored` / `Deflate`, `ST-008`, `INV-012`).
pub struct ZipFrozenLower {
    archive: Mutex<ZipArchive<BufReader<File>>>,
    origin: LowerOrigin,
    nodes: HashMap<InodeId, ZipNode>,
}

impl ZipFrozenLower {
    pub fn open(path: &Path) -> FsResult<Self> {
        let canonical = std::fs::canonicalize(path)
            .map_err(|e| FsError::Io(format!("open zip {:?}: {}", path, e)))?;
        let file = File::open(&canonical)
            .map_err(|e| FsError::Io(format!("open zip {:?}: {}", canonical, e)))?;
        let mut archive = ZipArchive::new(BufReader::new(file))
            .map_err(|e| FsError::IncompatibleFormat(format!("invalid zip archive: {}", e)))?;

        let mut nodes = HashMap::new();
        nodes.insert(
            ROOT_INODE_ID,
            ZipNode {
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
                data: ZipEntryData::Dir,
            },
        );
        let mut next_ino = ROOT_INODE_ID.0 + 1;
        let mut hasher = blake3::Hasher::new();

        for idx in 0..archive.len() {
            let mut entry = archive
                .by_index(idx)
                .map_err(|e| FsError::CorruptionDetected(format!("zip entry {}: {}", idx, e)))?;
            let raw_name = entry
                .name()
                .map_err(|e| FsError::IncompatibleFormat(format!("invalid zip entry name: {}", e)))?
                .into_owned();
            let parts = normalize_archive_components(&raw_name)?;
            if parts.is_empty() {
                continue;
            }
            let is_dir = entry.is_dir() || raw_name.ends_with('/');
            let is_symlink = entry.is_symlink();
            let mode = entry
                .unix_mode()
                .map(|m| m & 0o7777)
                .unwrap_or(if is_dir { 0o555 } else { 0o444 });
            let size = entry.size();
            let symlink_target = if is_symlink {
                let mut s = String::new();
                entry
                    .read_to_string(&mut s)
                    .map_err(|e| FsError::Io(format!("read zip symlink: {}", e)))?;
                Some(s)
            } else {
                None
            };

            hasher.update(raw_name.as_bytes());
            hasher.update(&size.to_le_bytes());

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
                            ZipNode {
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
                                data: ZipEntryData::Dir,
                            },
                        );
                        nodes
                            .get_mut(&cur)
                            .expect("parent exists")
                            .children
                            .insert(dir_part.clone(), id);
                        id
                    }
                };
            }

            let leaf = parts.last().expect("non-empty").clone();
            if is_dir {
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
                        ZipNode {
                            meta: LowerNodeMeta {
                                lower_ino: id,
                                kind: NodeKind::Dir,
                                mode,
                                uid: 0,
                                gid: 0,
                                size: 0,
                                atime_ns: 0,
                                mtime_ns: 0,
                                ctime_ns: 0,
                                symlink_target: None,
                            },
                            children: BTreeMap::new(),
                            data: ZipEntryData::Dir,
                        },
                    );
                    nodes
                        .get_mut(&cur)
                        .expect("parent")
                        .children
                        .insert(leaf, id);
                }
            } else {
                let id = InodeId(next_ino);
                next_ino += 1;
                let (kind, data) = if symlink_target.is_some() {
                    (NodeKind::Symlink, ZipEntryData::Symlink)
                } else {
                    (
                        NodeKind::File,
                        ZipEntryData::File {
                            zip_index: idx,
                            size,
                        },
                    )
                };
                nodes.insert(
                    id,
                    ZipNode {
                        meta: LowerNodeMeta {
                            lower_ino: id,
                            kind,
                            mode: if kind == NodeKind::Symlink {
                                0o777
                            } else {
                                mode & !0o222
                            },
                            uid: 0,
                            gid: 0,
                            size: symlink_target
                                .as_ref()
                                .map(|s| s.len() as u64)
                                .unwrap_or(size),
                            atime_ns: 0,
                            mtime_ns: 0,
                            ctime_ns: 0,
                            symlink_target,
                        },
                        children: BTreeMap::new(),
                        data,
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
            root_label: format!("zip://{}", canonical.to_string_lossy()),
            fingerprint: *hasher.finalize().as_bytes(),
        };
        Ok(Self {
            archive: Mutex::new(archive),
            origin,
            nodes,
        })
    }
}

impl FrozenLower for ZipFrozenLower {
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
        let (zip_index, size) = match &node.data {
            ZipEntryData::File { zip_index, size } => (*zip_index, *size),
            ZipEntryData::Dir => return Err(FsError::IsADirectory),
            ZipEntryData::Symlink => {
                return Err(FsError::InvalidArgument("cannot read symlink bytes".into()));
            }
        };
        if offset >= size || len == 0 {
            return Ok(Bytes::new());
        }
        let wanted = (size - offset).min(len as u64) as usize;
        let mut archive = self.archive.lock();
        let mut entry = archive
            .by_index(zip_index)
            .map_err(|e| FsError::Io(format!("zip read index {}: {}", zip_index, e)))?;
        // Skip up to `offset`, then read `wanted`.
        if offset > 0 {
            std::io::copy(&mut entry.by_ref().take(offset), &mut std::io::sink())
                .map_err(|e| FsError::Io(format!("zip skip failed: {}", e)))?;
        }
        let mut buf = vec![0u8; wanted];
        entry
            .read_exact(&mut buf)
            .map_err(|e| FsError::Io(format!("zip read_exact failed: {}", e)))?;
        Ok(Bytes::from(buf))
    }
}
