use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::error::{FsError, FsResult};
use crate::layout::FileLayoutEngine;
use crate::traits::SharedMetadataStore;
use crate::types::{
    CommitId, Dentry, InodeId, NodeKind, ROOT_INODE_ID, ReaddirCookie, SeekWhence, VolumeId,
};

/// Immutable provenance of a `FrozenLower` (`ADR-0002`, `ADR-0013`, Baseline v0.3 ADR-054).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LowerOrigin {
    SnapshotCommit {
        volume_id: VolumeId,
        commit_id: CommitId,
    },
    HostDirectory {
        root_label: String,
        fingerprint: [u8; 32],
    },
    PortableImage {
        image_digest: [u8; 32],
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LowerNodeMeta {
    pub lower_ino: InodeId,
    pub kind: NodeKind,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime_ns: u64,
    pub mtime_ns: u64,
    pub ctime_ns: u64,
    pub symlink_target: Option<String>,
}

/// Backend-agnostic read-only lower source for `OverlayProvider` (`ADR-0013`).
/// Implemented by `SnapshotLower` (`fs-core`), `HostDirFrozenLower` (`fs-storage`),
/// and Stage 3 `PortableImage` (`fs-image`).
pub trait FrozenLower: Send + Sync {
    fn origin(&self) -> &LowerOrigin;
    fn root_inode(&self) -> InodeId;
    fn stat(&self, lower_ino: InodeId) -> FsResult<LowerNodeMeta>;
    fn lookup(&self, parent_ino: InodeId, name: &str) -> FsResult<Option<InodeId>>;
    fn readdir(&self, parent_ino: InodeId) -> FsResult<Vec<Dentry>>;
    fn read_range(&self, lower_ino: InodeId, offset: u64, len: usize) -> FsResult<Bytes>;

    fn getxattr(&self, _lower_ino: InodeId, _name: &str) -> FsResult<Vec<u8>> {
        Err(FsError::NotFound)
    }

    fn listxattr(&self, _lower_ino: InodeId) -> FsResult<Vec<String>> {
        Ok(Vec::new())
    }

    fn lseek_hole(&self, lower_ino: InodeId, offset: u64, whence: SeekWhence) -> FsResult<u64> {
        let meta = self.stat(lower_ino)?;
        if meta.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        if offset >= meta.size {
            return Err(FsError::InvalidArgument("ENXIO: offset past EOF".into()));
        }
        match whence {
            SeekWhence::Data => Ok(offset),
            SeekWhence::Hole => Ok(meta.size),
        }
    }
}

/// In-pool `FrozenLower` backed by an immutable `Snapshot` / `Commit` (`ADR-0013`).
pub struct SnapshotLower {
    origin: LowerOrigin,
    meta: SharedMetadataStore,
    layout: Arc<FileLayoutEngine>,
    commit_id: CommitId,
}

impl SnapshotLower {
    pub fn new(
        meta: SharedMetadataStore,
        layout: Arc<FileLayoutEngine>,
        volume_id: VolumeId,
        commit_id: CommitId,
    ) -> FsResult<Self> {
        // Verify commit and root exist upfront.
        let _ = meta.get_commit(commit_id)?.ok_or(FsError::NotFound)?;
        let _ = meta
            .get_inode_at_commit(commit_id, ROOT_INODE_ID)?
            .ok_or(FsError::NotFound)?;
        Ok(Self {
            origin: LowerOrigin::SnapshotCommit {
                volume_id,
                commit_id,
            },
            meta,
            layout,
            commit_id,
        })
    }
}

impl FrozenLower for SnapshotLower {
    fn origin(&self) -> &LowerOrigin {
        &self.origin
    }

    fn root_inode(&self) -> InodeId {
        ROOT_INODE_ID
    }

    fn stat(&self, lower_ino: InodeId) -> FsResult<LowerNodeMeta> {
        let m = self
            .meta
            .get_inode_at_commit(self.commit_id, lower_ino)?
            .ok_or(FsError::NotFound)?;
        Ok(LowerNodeMeta {
            lower_ino: m.id,
            kind: m.kind,
            mode: m.mode,
            uid: m.uid,
            gid: m.gid,
            size: m.size,
            atime_ns: m.atime_ns,
            mtime_ns: m.mtime_ns,
            ctime_ns: m.ctime_ns,
            symlink_target: m.symlink_target,
        })
    }

    fn lookup(&self, parent_ino: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        self.meta
            .lookup_dentry_at_commit(self.commit_id, parent_ino, name)
    }

    fn readdir(&self, parent_ino: InodeId) -> FsResult<Vec<Dentry>> {
        let mut all = Vec::new();
        let mut cookie: Option<ReaddirCookie> = None;
        loop {
            let page =
                self.meta
                    .readdir_at_commit(self.commit_id, parent_ino, cookie.as_ref(), 1024)?;
            all.extend(page.entries);
            match page.next_cookie {
                Some(c) => cookie = Some(c),
                None => break,
            }
        }
        Ok(all)
    }

    fn read_range(&self, lower_ino: InodeId, offset: u64, len: usize) -> FsResult<Bytes> {
        let inode = self
            .meta
            .get_inode_at_commit(self.commit_id, lower_ino)?
            .ok_or(FsError::NotFound)?;
        if inode.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        self.layout.read_committed_range(&inode, offset, len)
    }

    fn getxattr(&self, lower_ino: InodeId, name: &str) -> FsResult<Vec<u8>> {
        let inode = self
            .meta
            .get_inode_at_commit(self.commit_id, lower_ino)?
            .ok_or(FsError::NotFound)?;
        inode.xattrs.get(name).cloned().ok_or(FsError::NotFound)
    }

    fn listxattr(&self, lower_ino: InodeId) -> FsResult<Vec<String>> {
        let inode = self
            .meta
            .get_inode_at_commit(self.commit_id, lower_ino)?
            .ok_or(FsError::NotFound)?;
        Ok(inode.xattrs.keys().cloned().collect())
    }

    fn lseek_hole(&self, lower_ino: InodeId, offset: u64, whence: SeekWhence) -> FsResult<u64> {
        let inode = self
            .meta
            .get_inode_at_commit(self.commit_id, lower_ino)?
            .ok_or(FsError::NotFound)?;
        if inode.kind != NodeKind::File {
            return Err(FsError::IsADirectory);
        }
        self.layout.lseek_hole(&inode, None, None, offset, whence)
    }
}
