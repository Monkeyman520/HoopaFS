pub mod batch;
pub mod lower;
pub mod managed;
pub mod advisory_lock;
pub mod overlay;

pub use advisory_lock::AdvisoryLockManager;
pub use batch::{BatchOp, batch_write, execute_apply_batch};
pub use lower::{FrozenLower, LowerNodeMeta, LowerOrigin, SnapshotLower};
pub use managed::{ManagedProvider, SetAttr};
pub use overlay::OverlayProvider;

use bytes::Bytes;
use std::fs::File;
use std::sync::Arc;

use crate::error::FsResult;
use crate::io::{HandleFastPath, OpenHandle};
use crate::isolation::{Session, Workspace};
use crate::error::FsError;
use crate::profile::ProviderCapabilities;
use crate::types::{
    AdvisoryLockKind, FallocateMode, FileStat, HandleId, InodeId, OpenFlags, PosixLockRange,
    ReaddirCookie, ReaddirPage, SeekWhence, XattrSetFlags,
};

/// Backing host file descriptor metadata for Linux `FUSE_PASSTHROUGH` eligibility checks (`ADR-0017`).
#[derive(Debug)]
pub struct PassthroughBackingInfo {
    pub file: File,
    pub is_read_only: bool,
    pub is_contiguous: bool,
    pub is_encrypted: bool,
    pub is_compressed: bool,
    pub has_dirty_buffers: bool,
}

impl PassthroughBackingInfo {
    pub fn is_eligible(&self) -> bool {
        self.is_read_only
            && self.is_contiguous
            && !self.is_encrypted
            && !self.is_compressed
            && !self.has_dirty_buffers
    }
}

/// Unified filesystem provider contract shared across `ManagedProvider` and `OverlayProvider`
/// (`ADR-0001`, `ADR-0013`). All protocols (`SDK`, `MCP`, `Linux FUSE`, `HTTP`) consume this seam.
pub trait FilesystemProvider: Send + Sync {
    fn fast_path(&self) -> &Arc<HandleFastPath>;

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities::default()
    }

    // Handle-addressed fast-path operations. `ManagedProvider` and `OverlayProvider` delegate
    // to `HandleFastPath`; `PassthroughProvider` overrides them to operate directly on host fds.
    fn stat_handle_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
    ) -> FsResult<FileStat> {
        self.fast_path().stat_scoped(ws.id, sess.id, handle_id)
    }

    fn read_at_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        self.fast_path()
            .read_at_scoped(ws.id, sess.id, handle_id, offset, len)
    }

    fn write_at_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        offset: u64,
        data: &[u8],
    ) -> FsResult<usize> {
        self.fast_path()
            .write_at_scoped(ws.id, sess.id, handle_id, offset, data)
    }

    fn readv_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        ranges: &[(u64, usize)],
    ) -> FsResult<Vec<Bytes>> {
        self.fast_path()
            .readv_scoped(ws.id, sess.id, handle_id, ranges)
    }

    fn writev_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        offset: u64,
        iovecs: &[Bytes],
    ) -> FsResult<usize> {
        self.fast_path()
            .writev_scoped(ws.id, sess.id, handle_id, offset, iovecs)
    }

    fn flush_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        now_ns: u64,
    ) -> FsResult<()> {
        self.fast_path()
            .flush_scoped(ws.id, sess.id, handle_id, now_ns)
    }

    fn fsync_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        now_ns: u64,
    ) -> FsResult<()> {
        self.fast_path()
            .fsync_scoped(ws.id, sess.id, handle_id, now_ns)
    }

    fn lookup(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<InodeId>;
    fn stat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat>;
    fn lstat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat>;
    fn readdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage>;
    fn mkdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId>;
    fn create_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId>;
    fn symlink(
        &self,
        ws: &Workspace,
        sess: &Session,
        link_path: &str,
        target: &str,
        now_ns: u64,
    ) -> FsResult<InodeId>;
    fn readlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<String>;
    fn link(
        &self,
        ws: &Workspace,
        sess: &Session,
        existing_path: &str,
        new_path: &str,
    ) -> FsResult<()>;
    fn unlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()>;
    fn rmdir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()>;
    fn rename(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_path: &str,
        dst_path: &str,
    ) -> FsResult<()>;
    fn truncate(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        new_size: u64,
        now_ns: u64,
    ) -> FsResult<()>;
    fn set_attr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        attr: SetAttr,
        now_ns: u64,
    ) -> FsResult<FileStat>;
    fn open(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        flags: OpenFlags,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<OpenHandle>;
    fn close(&self, handle_id: HandleId, now_ns: u64) -> FsResult<()>;
    fn close_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        now_ns: u64,
    ) -> FsResult<()>;
    fn fsync_dir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()>;
    fn read_file(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<Bytes>;
    fn write_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        data: &[u8],
        now_ns: u64,
    ) -> FsResult<()>;
    fn apply_batch(
        &self,
        ws: &Workspace,
        sess: &Session,
        ops: Vec<BatchOp>,
        now_ns: u64,
    ) -> FsResult<()>;

    // Inode-addressed operations used by Linux FUSE and handle-oriented adapters.
    fn stat_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<FileStat>;
    fn lookup_child(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<InodeId>;
    fn readdir_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        dir_ino: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage>;
    fn mkdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId>;
    fn create_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        mode: u32,
        now_ns: u64,
    ) -> FsResult<InodeId>;
    fn symlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        target: &str,
        now_ns: u64,
    ) -> FsResult<InodeId>;
    fn readlink_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<String>;
    fn unlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()>;
    fn rmdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()>;
    fn rename_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> FsResult<()>;
    fn setattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        attr: SetAttr,
        size: Option<u64>,
        now_ns: u64,
    ) -> FsResult<FileStat>;
    fn open_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        flags: OpenFlags,
        now_ns: u64,
    ) -> FsResult<OpenHandle>;
    fn fsync_dir_inode(&self, ws: &Workspace, sess: &Session, dir_ino: InodeId) -> FsResult<()>;

    // Stage 4 POSIX extensions (`FS-009`, `FS-012`, `FS-013`, `FS-014`).
    fn link_in_dir(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _ino: InodeId,
        _new_parent: InodeId,
        _new_name: &str,
    ) -> FsResult<FileStat> {
        Err(FsError::NotSupported)
    }

    fn punch_hole(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _path: &str,
        _offset: u64,
        _len: u64,
        _now_ns: u64,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    fn fallocate_inode(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _ino: InodeId,
        _mode: FallocateMode,
        _offset: u64,
        _len: u64,
        _now_ns: u64,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    fn lseek_hole(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _ino: InodeId,
        _offset: u64,
        _whence: SeekWhence,
    ) -> FsResult<u64> {
        Err(FsError::NotSupported)
    }

    fn getxattr(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _path: &str,
        _name: &str,
    ) -> FsResult<Vec<u8>> {
        Err(FsError::NotSupported)
    }

    fn setxattr(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _path: &str,
        _name: &str,
        _value: &[u8],
        _flags: XattrSetFlags,
        _now_ns: u64,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    fn listxattr(&self, _ws: &Workspace, _sess: &Session, _path: &str) -> FsResult<Vec<String>> {
        Err(FsError::NotSupported)
    }

    fn removexattr(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _path: &str,
        _name: &str,
        _now_ns: u64,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    fn getxattr_inode(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _ino: InodeId,
        _name: &str,
    ) -> FsResult<Vec<u8>> {
        Err(FsError::NotSupported)
    }

    fn setxattr_inode(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _ino: InodeId,
        _name: &str,
        _value: &[u8],
        _flags: XattrSetFlags,
        _now_ns: u64,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    fn listxattr_inode(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _ino: InodeId,
    ) -> FsResult<Vec<String>> {
        Err(FsError::NotSupported)
    }

    fn removexattr_inode(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _ino: InodeId,
        _name: &str,
        _now_ns: u64,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    fn flock(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _handle_id: HandleId,
        _kind: AdvisoryLockKind,
        _nonblocking: bool,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    fn getlk(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _handle_id: HandleId,
        _req: PosixLockRange,
    ) -> FsResult<Option<PosixLockRange>> {
        Err(FsError::NotSupported)
    }

    fn setlk(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _handle_id: HandleId,
        _req: PosixLockRange,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    /// Returns an optional immutable host backing file descriptor for Linux `FUSE_PASSTHROUGH` (`ADR-0017`).
    /// Never bypasses `INV-021`: callers must still execute open-time capability/quota/epoch checks.
    fn passthrough_backing_info(
        &self,
        _ws: &Workspace,
        _sess: &Session,
        _handle_id: HandleId,
    ) -> FsResult<Option<PassthroughBackingInfo>> {
        Ok(None)
    }
}
