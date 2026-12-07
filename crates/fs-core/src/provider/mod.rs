pub mod batch;
pub mod lower;
pub mod managed;
pub mod overlay;

pub use batch::{BatchOp, batch_write, execute_apply_batch};
pub use lower::{FrozenLower, LowerNodeMeta, LowerOrigin, SnapshotLower};
pub use managed::{ManagedProvider, SetAttr};
pub use overlay::OverlayProvider;

use bytes::Bytes;
use std::sync::Arc;

use crate::error::FsResult;
use crate::io::{HandleFastPath, OpenHandle};
use crate::isolation::{Session, Workspace};
use crate::types::{FileStat, HandleId, InodeId, OpenFlags, ReaddirCookie, ReaddirPage};

/// Unified filesystem provider contract shared across `ManagedProvider` and `OverlayProvider`
/// (`ADR-0001`, `ADR-0013`). All protocols (`SDK`, `MCP`, `Linux FUSE`, `HTTP`) consume this seam.
pub trait FilesystemProvider: Send + Sync {
    fn fast_path(&self) -> &Arc<HandleFastPath>;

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
}
