//! Linux FUSE (`fuser` vs `fuse3`) adapters, coherence modes, and rollback invalidation (`#[cfg(target_os = "linux")]`).

use bytes::Bytes;
use futures_util::stream;
use futures_util::stream::Stream;
use parking_lot::Mutex;
use proto_common::{BranchEpoch, BranchId, FsError, FsResult, Handle, HandleFastPath, InodeId, WorkspaceId};
use std::collections::HashMap;
use std::ffi::OsStr;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::fast_path::{HandleCapabilities, HandleIoEngine};

const FUSE_ROOT_INO: u64 = 1;
const FUSE3_FOPEN_DIRECT_IO: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoherenceMode {
    StrictCoherence,
    Balanced,
    ExclusiveMount,
}

impl CoherenceMode {
    pub fn ttl(self) -> Duration {
        match self {
            CoherenceMode::StrictCoherence => Duration::ZERO,
            CoherenceMode::Balanced => Duration::from_millis(250),
            CoherenceMode::ExclusiveMount => Duration::from_secs(60),
        }
    }

    pub fn direct_io(self) -> bool {
        matches!(self, CoherenceMode::StrictCoherence)
    }
}

fn fs_err_to_errno(err: &FsError) -> libc::c_int {
    match err {
        FsError::StaleEpoch => libc::ESTALE,
        FsError::NotFound => libc::ENOENT,
        FsError::NoSpace => libc::ENOSPC,
        FsError::CapabilityUnsupported(_) => libc::EACCES,
        FsError::InvalidArgument(_) => libc::EINVAL,
        _ => libc::EIO,
    }
}

struct FuseFsCore {
    core: Arc<HandleIoEngine>,
    ws: WorkspaceId,
    branch: BranchId,
    mode: CoherenceMode,
    handles: Mutex<HashMap<u64, Handle>>,
    next_fh: AtomicU64,
    uid: u32,
    gid: u32,
}

impl FuseFsCore {
    fn new(core: Arc<HandleIoEngine>, ws: WorkspaceId, branch: BranchId, mode: CoherenceMode) -> Self {
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        Self {
            core,
            ws,
            branch,
            mode,
            handles: Mutex::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
            uid,
            gid,
        }
    }

    fn open_inode(&self, ino: u64, flags: u32) -> Result<u64, libc::c_int> {
        let accmode = (flags as libc::c_int) & libc::O_ACCMODE;
        let can_write = accmode == libc::O_WRONLY || accmode == libc::O_RDWR;
        let can_read = accmode == libc::O_RDONLY || accmode == libc::O_RDWR;
        let h = self
            .core
            .open_by_inode(
                self.ws,
                self.branch,
                InodeId(ino),
                HandleCapabilities {
                    can_read: can_read || can_write,
                    can_write,
                },
            )
            .map_err(|e| fs_err_to_errno(&e))?;

        if can_write && ((flags as libc::c_int) & libc::O_TRUNC) != 0 {
            self.core
                .truncate_handle(&h, 0)
                .map_err(|e| fs_err_to_errno(&e))?;
        }

        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.handles.lock().insert(fh, h);
        Ok(fh)
    }

    fn read_fh(&self, fh: u64, offset: u64, size: u32) -> Result<Vec<u8>, libc::c_int> {
        let h = self
            .handles
            .lock()
            .get(&fh)
            .cloned()
            .ok_or(libc::EBADF)?;
        let mut buf = vec![0u8; size as usize];
        let n = self
            .core
            .read_into_with_cache(&h, offset, &mut buf, true)
            .map_err(|e| fs_err_to_errno(&e))?;
        buf.truncate(n);
        Ok(buf)
    }

    fn write_fh(&self, fh: u64, offset: u64, data: &[u8]) -> Result<u32, libc::c_int> {
        let h = self
            .handles
            .lock()
            .get(&fh)
            .cloned()
            .ok_or(libc::EBADF)?;
        let n = self
            .core
            .write_at(&h, offset, data)
            .map_err(|e| fs_err_to_errno(&e))?;
        Ok(n as u32)
    }

    fn release_fh(&self, fh: u64) {
        self.handles.lock().remove(&fh);
    }

    fn setattr_size(&self, ino: u64, fh: Option<u64>, size: Option<u64>) -> Result<u64, libc::c_int> {
        if let Some(new_size) = size {
            let h = if let Some(fh_id) = fh {
                self.handles.lock().get(&fh_id).cloned()
            } else {
                None
            };
            let handle = match h {
                Some(existing) => existing,
                None => self
                    .core
                    .open_by_inode(
                        self.ws,
                        self.branch,
                        InodeId(ino),
                        HandleCapabilities {
                            can_read: true,
                            can_write: true,
                        },
                    )
                    .map_err(|e| fs_err_to_errno(&e))?,
            };
            self.core
                .truncate_handle(&handle, new_size)
                .map_err(|e| fs_err_to_errno(&e))?;
        }
        self.core
            .stat_inode(self.branch, InodeId(ino))
            .map_err(|e| fs_err_to_errno(&e))
    }
}

// ============================================================================
// Adapter 1: `fuser` (Synchronous multi-threaded /dev/fuse + Notifier)
// ============================================================================

struct FuserFs {
    shared: Arc<FuseFsCore>,
}

impl FuserFs {
    fn dir_attr(&self) -> fuser::FileAttr {
        fuser::FileAttr {
            ino: fuser::INodeNo(FUSE_ROOT_INO),
            size: 0,
            blocks: 0,
            atime: UNIX_EPOCH,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            crtime: UNIX_EPOCH,
            kind: fuser::FileType::Directory,
            perm: 0o755,
            nlink: 2,
            uid: self.shared.uid,
            gid: self.shared.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    fn file_attr(&self, ino: InodeId, size: u64) -> fuser::FileAttr {
        fuser::FileAttr {
            ino: fuser::INodeNo(ino.0),
            size,
            blocks: size.div_ceil(512),
            atime: UNIX_EPOCH,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            crtime: UNIX_EPOCH,
            kind: fuser::FileType::RegularFile,
            perm: 0o644,
            nlink: 1,
            uid: self.shared.uid,
            gid: self.shared.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }
}

impl fuser::Filesystem for FuserFs {
    fn lookup(
        &self,
        _req: &fuser::Request,
        parent: fuser::INodeNo,
        name: &OsStr,
        reply: fuser::ReplyEntry,
    ) {
        if parent.0 != FUSE_ROOT_INO {
            reply.error(fuser::Errno::ENOENT);
            return;
        }
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::ENOENT);
            return;
        };
        match self.shared.core.lookup_entry(self.shared.branch, name_str) {
            Ok((iid, size)) => {
                let ttl = self.shared.mode.ttl();
                let epoch = self
                    .shared
                    .core
                    .current_epoch(self.shared.branch)
                    .map(|e| e.0)
                    .unwrap_or(1);
                reply.entry(
                    &ttl,
                    &self.file_attr(iid, size),
                    fuser::Generation(epoch),
                );
            }
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn getattr(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        _fh: Option<fuser::FileHandle>,
        reply: fuser::ReplyAttr,
    ) {
        let ttl = self.shared.mode.ttl();
        if ino.0 == FUSE_ROOT_INO {
            reply.attr(&ttl, &self.dir_attr());
            return;
        }
        match self
            .shared
            .core
            .stat_inode(self.shared.branch, InodeId(ino.0))
        {
            Ok(size) => reply.attr(&ttl, &self.file_attr(InodeId(ino.0), size)),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn setattr(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<fuser::TimeOrNow>,
        _mtime: Option<fuser::TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<fuser::FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<fuser::BsdFileFlags>,
        _kill_suid_gid: bool,
        reply: fuser::ReplyAttr,
    ) {
        if ino.0 == FUSE_ROOT_INO {
            reply.attr(&self.shared.mode.ttl(), &self.dir_attr());
            return;
        }
        match self.shared.setattr_size(ino.0, fh.map(|f| f.0), size) {
            Ok(final_sz) => reply.attr(
                &self.shared.mode.ttl(),
                &self.file_attr(InodeId(ino.0), final_sz),
            ),
            Err(code) => reply.error(fuser::Errno::from_i32(code)),
        }
    }

    fn open(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        flags: fuser::OpenFlags,
        _kill_suid_gid: bool,
        reply: fuser::ReplyOpen,
    ) {
        if ino.0 == FUSE_ROOT_INO {
            reply.error(fuser::Errno::EISDIR);
            return;
        }
        match self.shared.open_inode(ino.0, flags.0 as u32) {
            Ok(fh) => {
                let open_flags = if self.shared.mode.direct_io() {
                    fuser::FopenFlags::FOPEN_DIRECT_IO
                } else {
                    fuser::FopenFlags::empty()
                };
                reply.opened(fuser::FileHandle(fh), open_flags);
            }
            Err(code) => reply.error(fuser::Errno::from_i32(code)),
        }
    }

    fn read(
        &self,
        _req: &fuser::Request,
        _ino: fuser::INodeNo,
        fh: fuser::FileHandle,
        offset: u64,
        size: u32,
        _flags: fuser::OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        reply: fuser::ReplyData,
    ) {
        match self.shared.read_fh(fh.0, offset, size) {
            Ok(data) => reply.data(&data),
            Err(code) => reply.error(fuser::Errno::from_i32(code)),
        }
    }

    fn write(
        &self,
        _req: &fuser::Request,
        _ino: fuser::INodeNo,
        fh: fuser::FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: fuser::WriteFlags,
        _flags: fuser::OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        reply: fuser::ReplyWrite,
    ) {
        match self.shared.write_fh(fh.0, offset, data) {
            Ok(written) => reply.written(written),
            Err(code) => reply.error(fuser::Errno::from_i32(code)),
        }
    }

    fn flush(
        &self,
        _req: &fuser::Request,
        _ino: fuser::INodeNo,
        fh: fuser::FileHandle,
        _lock_owner: fuser::LockOwner,
        reply: fuser::ReplyEmpty,
    ) {
        if let Some(h) = self.shared.handles.lock().get(&fh.0).cloned() {
            match self.shared.core.current_epoch(h.branch_id) {
                Ok(cur) if cur == h.epoch => reply.ok(),
                Ok(_) => reply.error(fuser::Errno::ESTALE),
                Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
            }
        } else {
            reply.ok();
        }
    }

    fn release(
        &self,
        _req: &fuser::Request,
        _ino: fuser::INodeNo,
        fh: fuser::FileHandle,
        _flags: fuser::OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        _flush: bool,
        reply: fuser::ReplyEmpty,
    ) {
        self.shared.release_fh(fh.0);
        reply.ok();
    }

    fn readdir(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        _fh: fuser::FileHandle,
        offset: u64,
        mut reply: fuser::ReplyDirectory,
    ) {
        if ino.0 != FUSE_ROOT_INO {
            reply.error(fuser::Errno::ENOTDIR);
            return;
        }
        let Ok(entries) = self.shared.core.list_entries(self.shared.branch) else {
            reply.error(fuser::Errno::ENOENT);
            return;
        };

        let mut list: Vec<(u64, fuser::FileType, String)> = vec![
            (FUSE_ROOT_INO, fuser::FileType::Directory, ".".into()),
            (FUSE_ROOT_INO, fuser::FileType::Directory, "..".into()),
        ];
        for (name, iid, _) in entries {
            list.push((iid.0, fuser::FileType::RegularFile, name));
        }

        for (idx, (entry_ino, kind, name)) in list.into_iter().enumerate().skip(offset as usize) {
            if reply.add(
                fuser::INodeNo(entry_ino),
                (idx + 1) as u64,
                kind,
                OsStr::new(&name),
            ) {
                break;
            }
        }
        reply.ok();
    }
}

pub struct FuserMount {
    mountpoint: PathBuf,
    core: Arc<HandleIoEngine>,
    notifier: fuser::Notifier,
    _session: fuser::BackgroundSession,
}

impl FuserMount {
    pub fn mount(
        core: Arc<HandleIoEngine>,
        ws: WorkspaceId,
        branch: BranchId,
        mode: CoherenceMode,
        mountpoint: impl AsRef<Path>,
    ) -> std::io::Result<Self> {
        let mountpoint = mountpoint.as_ref().to_path_buf();
        let fs = FuserFs {
            shared: Arc::new(FuseFsCore::new(Arc::clone(&core), ws, branch, mode)),
        };
        let mut cfg = fuser::Config::default();
        cfg.mount_options = vec![
            fuser::MountOption::FSName("hoopafs_fuser".into()),
            fuser::MountOption::RW,
            fuser::MountOption::NoAtime,
        ];
        let session = fuser::Session::new(fs, &mountpoint, &cfg)?;
        let bg = session.spawn()?;
        let notifier = bg.notifier();
        Ok(Self {
            mountpoint,
            core,
            notifier,
            _session: bg,
        })
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn notify_rollback_invalidation(&self, branch: BranchId) -> FsResult<BranchEpoch> {
        let entries = self.core.list_entries(branch)?;
        let epoch = self.core.rollback_increment_epoch(branch)?;
        let _ = self.notifier.inc_epoch();
        for (_, iid, _) in entries {
            let _ = self.notifier.inval_inode(fuser::INodeNo(iid.0), 0, 0);
        }
        let _ = self.notifier.inval_inode(fuser::INodeNo(FUSE_ROOT_INO), 0, 0);
        Ok(epoch)
    }
}

// ============================================================================
// Adapter 2: `fuse3` (Tokio async FUSE userspace implementation + Notify)
// ============================================================================

struct Fuse3Fs {
    shared: Arc<FuseFsCore>,
    notify_slot: Arc<Mutex<Option<fuse3::notify::Notify>>>,
    ready_signal: Arc<tokio::sync::Notify>,
}

impl Fuse3Fs {
    fn ts() -> fuse3::Timestamp {
        fuse3::Timestamp::from(UNIX_EPOCH)
    }

    fn dir_attr(&self) -> fuse3::raw::reply::FileAttr {
        let ts = Self::ts();
        fuse3::raw::reply::FileAttr {
            ino: FUSE_ROOT_INO,
            size: 0,
            blocks: 0,
            atime: ts,
            mtime: ts,
            ctime: ts,
            kind: fuse3::FileType::Directory,
            perm: 0o755,
            nlink: 2,
            uid: self.shared.uid,
            gid: self.shared.gid,
            rdev: 0,
            blksize: 4096,
        }
    }

    fn file_attr(&self, ino: InodeId, size: u64) -> fuse3::raw::reply::FileAttr {
        let ts = Self::ts();
        fuse3::raw::reply::FileAttr {
            ino: ino.0,
            size,
            blocks: size.div_ceil(512),
            atime: ts,
            mtime: ts,
            ctime: ts,
            kind: fuse3::FileType::RegularFile,
            perm: 0o644,
            nlink: 1,
            uid: self.shared.uid,
            gid: self.shared.gid,
            rdev: 0,
            blksize: 4096,
        }
    }
}

impl fuse3::raw::Filesystem for Fuse3Fs {
    async fn init(&self, _req: fuse3::raw::Request) -> fuse3::Result<fuse3::raw::reply::ReplyInit> {
        Ok(fuse3::raw::reply::ReplyInit::new(
            NonZeroU32::new(1024 * 1024).unwrap(),
        ))
    }

    async fn ready(&self, notify: fuse3::notify::Notify) {
        *self.notify_slot.lock() = Some(notify);
        self.ready_signal.notify_waiters();
    }

    async fn destroy(&self, _req: fuse3::raw::Request) {}

    async fn lookup(
        &self,
        _req: fuse3::raw::Request,
        parent: fuse3::Inode,
        name: &OsStr,
    ) -> fuse3::Result<fuse3::raw::reply::ReplyEntry> {
        if parent != FUSE_ROOT_INO {
            return Err(libc::ENOENT.into());
        }
        let name_str = name.to_str().ok_or_else(|| fuse3::Errno::from(libc::ENOENT))?;
        let (iid, size) = self
            .shared
            .core
            .lookup_entry(self.shared.branch, name_str)
            .map_err(|e| fuse3::Errno::from(fs_err_to_errno(&e)))?;
        let epoch = self
            .shared
            .core
            .current_epoch(self.shared.branch)
            .map(|e| e.0)
            .unwrap_or(1);
        Ok(fuse3::raw::reply::ReplyEntry {
            ttl: self.shared.mode.ttl(),
            attr: self.file_attr(iid, size),
            generation: epoch,
        })
    }

    async fn getattr(
        &self,
        _req: fuse3::raw::Request,
        inode: fuse3::Inode,
        _fh: Option<u64>,
        _flags: u32,
    ) -> fuse3::Result<fuse3::raw::reply::ReplyAttr> {
        let ttl = self.shared.mode.ttl();
        if inode == FUSE_ROOT_INO {
            return Ok(fuse3::raw::reply::ReplyAttr {
                ttl,
                attr: self.dir_attr(),
            });
        }
        let size = self
            .shared
            .core
            .stat_inode(self.shared.branch, InodeId(inode))
            .map_err(|e| fuse3::Errno::from(fs_err_to_errno(&e)))?;
        Ok(fuse3::raw::reply::ReplyAttr {
            ttl,
            attr: self.file_attr(InodeId(inode), size),
        })
    }

    async fn setattr(
        &self,
        _req: fuse3::raw::Request,
        inode: fuse3::Inode,
        fh: Option<u64>,
        set_attr: fuse3::SetAttr,
    ) -> fuse3::Result<fuse3::raw::reply::ReplyAttr> {
        let ttl = self.shared.mode.ttl();
        if inode == FUSE_ROOT_INO {
            return Ok(fuse3::raw::reply::ReplyAttr {
                ttl,
                attr: self.dir_attr(),
            });
        }
        let size = self
            .shared
            .setattr_size(inode, fh, set_attr.size)
            .map_err(fuse3::Errno::from)?;
        Ok(fuse3::raw::reply::ReplyAttr {
            ttl,
            attr: self.file_attr(InodeId(inode), size),
        })
    }

    async fn open(
        &self,
        _req: fuse3::raw::Request,
        inode: fuse3::Inode,
        flags: u32,
    ) -> fuse3::Result<fuse3::raw::reply::ReplyOpen> {
        if inode == FUSE_ROOT_INO {
            return Err(libc::EISDIR.into());
        }
        let fh = self
            .shared
            .open_inode(inode, flags)
            .map_err(fuse3::Errno::from)?;
        let out_flags = if self.shared.mode.direct_io() {
            FUSE3_FOPEN_DIRECT_IO
        } else {
            0
        };
        Ok(fuse3::raw::reply::ReplyOpen {
            fh,
            flags: out_flags,
        })
    }

    async fn read(
        &self,
        _req: fuse3::raw::Request,
        _inode: fuse3::Inode,
        fh: u64,
        offset: u64,
        size: u32,
    ) -> fuse3::Result<fuse3::raw::reply::ReplyData> {
        let data = self
            .shared
            .read_fh(fh, offset, size)
            .map_err(fuse3::Errno::from)?;
        Ok(fuse3::raw::reply::ReplyData {
            data: Bytes::from(data),
        })
    }

    async fn write(
        &self,
        _req: fuse3::raw::Request,
        _inode: fuse3::Inode,
        fh: u64,
        offset: u64,
        data: &[u8],
        _write_flags: u32,
        _flags: u32,
    ) -> fuse3::Result<fuse3::raw::reply::ReplyWrite> {
        let written = self
            .shared
            .write_fh(fh, offset, data)
            .map_err(fuse3::Errno::from)?;
        Ok(fuse3::raw::reply::ReplyWrite { written })
    }

    async fn flush(
        &self,
        _req: fuse3::raw::Request,
        _inode: fuse3::Inode,
        fh: u64,
        _lock_owner: u64,
    ) -> fuse3::Result<()> {
        if let Some(h) = self.shared.handles.lock().get(&fh).cloned() {
            let cur = self
                .shared
                .core
                .current_epoch(h.branch_id)
                .map_err(|e| fuse3::Errno::from(fs_err_to_errno(&e)))?;
            if cur != h.epoch {
                return Err(libc::ESTALE.into());
            }
        }
        Ok(())
    }

    async fn release(
        &self,
        _req: fuse3::raw::Request,
        _inode: fuse3::Inode,
        fh: u64,
        _flags: u32,
        _lock_owner: u64,
        _flush: bool,
    ) -> fuse3::Result<()> {
        self.shared.release_fh(fh);
        Ok(())
    }

    async fn opendir(
        &self,
        _req: fuse3::raw::Request,
        _inode: fuse3::Inode,
        _flags: u32,
    ) -> fuse3::Result<fuse3::raw::reply::ReplyOpen> {
        Ok(fuse3::raw::reply::ReplyOpen { fh: 0, flags: 0 })
    }

    async fn readdir<'a>(
        &'a self,
        _req: fuse3::raw::Request,
        parent: fuse3::Inode,
        _fh: u64,
        offset: i64,
    ) -> fuse3::Result<
        fuse3::raw::reply::ReplyDirectory<
            impl Stream<Item = fuse3::Result<fuse3::raw::reply::DirectoryEntry>> + Send + 'a,
        >,
    > {
        if parent != FUSE_ROOT_INO {
            return Err(libc::ENOTDIR.into());
        }
        let entries = self
            .shared
            .core
            .list_entries(self.shared.branch)
            .map_err(|e| fuse3::Errno::from(fs_err_to_errno(&e)))?;
        let mut all: Vec<fuse3::Result<fuse3::raw::reply::DirectoryEntry>> = vec![
            Ok(fuse3::raw::reply::DirectoryEntry {
                inode: FUSE_ROOT_INO,
                kind: fuse3::FileType::Directory,
                name: ".".into(),
                offset: 1,
            }),
            Ok(fuse3::raw::reply::DirectoryEntry {
                inode: FUSE_ROOT_INO,
                kind: fuse3::FileType::Directory,
                name: "..".into(),
                offset: 2,
            }),
        ];
        for (idx, (name, iid, _)) in entries.into_iter().enumerate() {
            all.push(Ok(fuse3::raw::reply::DirectoryEntry {
                inode: iid.0,
                kind: fuse3::FileType::RegularFile,
                name: name.into(),
                offset: (idx + 3) as i64,
            }));
        }
        let start = (offset.max(0) as usize).min(all.len());
        let sliced = all.into_iter().skip(start).collect::<Vec<_>>();
        Ok(fuse3::raw::reply::ReplyDirectory {
            entries: stream::iter(sliced),
        })
    }
}

pub struct Fuse3Mount {
    mountpoint: PathBuf,
    core: Arc<HandleIoEngine>,
    notify_slot: Arc<Mutex<Option<fuse3::notify::Notify>>>,
    mount_handle: Option<fuse3::raw::MountHandle>,
    rt: Option<tokio::runtime::Runtime>,
}

impl Fuse3Mount {
    pub fn mount(
        core: Arc<HandleIoEngine>,
        ws: WorkspaceId,
        branch: BranchId,
        mode: CoherenceMode,
        mountpoint: impl AsRef<Path>,
    ) -> std::io::Result<Self> {
        let mountpoint = mountpoint.as_ref().to_path_buf();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;

        let shared = Arc::new(FuseFsCore::new(Arc::clone(&core), ws, branch, mode));
        let notify_slot = Arc::new(Mutex::new(None));
        let ready_signal = Arc::new(tokio::sync::Notify::new());
        let fs = Fuse3Fs {
            shared,
            notify_slot: Arc::clone(&notify_slot),
            ready_signal: Arc::clone(&ready_signal),
        };

        let mut opts = fuse3::MountOptions::default();
        opts.fs_name("hoopafs_fuse3").nonempty(false);
        let is_root = unsafe { libc::geteuid() == 0 };

        let mount_handle = rt.block_on(async {
            let notified = ready_signal.notified();
            let handle = if is_root {
                fuse3::raw::Session::new(opts)
                    .mount(fs, &mountpoint)
                    .await?
            } else {
                fuse3::raw::Session::new(opts)
                    .mount_with_unprivileged(fs, &mountpoint)
                    .await?
            };
            let _ = tokio::time::timeout(Duration::from_secs(2), notified).await;
            std::io::Result::Ok(handle)
        })?;

        Ok(Self {
            mountpoint,
            core,
            notify_slot,
            mount_handle: Some(mount_handle),
            rt: Some(rt),
        })
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn notify_rollback_invalidation(&self, branch: BranchId) -> FsResult<BranchEpoch> {
        let entries = self.core.list_entries(branch)?;
        let epoch = self.core.rollback_increment_epoch(branch)?;
        if let (Some(notify), Some(rt)) = (self.notify_slot.lock().clone(), self.rt.as_ref()) {
            rt.block_on(async move {
                for (_, iid, _) in entries {
                    notify.clone().invalid_inode(iid.0, 0, 0).await;
                }
                notify.invalid_inode(FUSE_ROOT_INO, 0, 0).await;
            });
        }
        Ok(epoch)
    }
}

impl Drop for Fuse3Mount {
    fn drop(&mut self) {
        if let (Some(handle), Some(rt)) = (self.mount_handle.take(), self.rt.take()) {
            let _ = rt.block_on(handle.unmount());
            rt.shutdown_timeout(Duration::from_secs(2));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto_layout::{PackConfig, PackSegmentStore};
    use std::fs::{File, OpenOptions};
    use std::io::{Read, Seek, SeekFrom, Write};
    use tempfile::tempdir_in;

    fn wait_for_mount_file(path: &Path) {
        for _ in 0..40 {
            if std::fs::metadata(path).is_ok() {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    #[test]
    fn fuser_strict_coherence_cross_protocol_and_rollback_estale() {
        let tmp_store = tempdir_in("/tmp").unwrap();
        let tmp_mnt = tempdir_in("/tmp").unwrap();
        let pack = Arc::new(PackSegmentStore::open(tmp_store.path(), PackConfig::default()).unwrap());
        let core = Arc::new(HandleIoEngine::new(pack));
        let ws = WorkspaceId(1);
        let branch = BranchId(0);

        let core_h = core
            .open(
                ws,
                branch,
                "main.rs",
                true,
                HandleCapabilities {
                    can_read: true,
                    can_write: true,
                },
            )
            .unwrap();
        core.write_at(&core_h, 0, b"v1-from-core").unwrap();

        let mount = FuserMount::mount(
            Arc::clone(&core),
            ws,
            branch,
            CoherenceMode::StrictCoherence,
            tmp_mnt.path(),
        )
        .unwrap();

        let fpath = mount.mountpoint().join("main.rs");
        wait_for_mount_file(&fpath);

        // Open through kernel FUSE and read v1
        let mut fuse_fd = OpenOptions::new().read(true).write(true).open(&fpath).unwrap();
        let mut buf = vec![0u8; 32];
        let n = fuse_fd.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"v1-from-core");

        // Core mutates data; FOPEN_DIRECT_IO ensures same open fd sees new data immediately (INV-013)
        core.write_at(&core_h, 0, b"v2-updated-core!").unwrap();
        assert_eq!(std::fs::read(&fpath).unwrap(), b"v2-updated-core!");
        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        let n2 = fuse_fd.read(&mut buf).unwrap();
        assert_eq!(&buf[..n2], b"v2-updated-core!");

        // FUSE writes back; Core Handle Fast Path observes immediately (INV-013)
        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        fuse_fd.write_all(b"v3-from-fuse!!!!").unwrap();
        assert_eq!(&core.read_at(&core_h, 0, 16).unwrap()[..], b"v3-from-fuse!!!!");

        // Rollback epoch bumps BranchEpoch -> stale open FUSE fd fails with ESTALE (INV-029)
        mount.notify_rollback_invalidation(branch).unwrap();
        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        let err = fuse_fd.read(&mut buf).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ESTALE));
        drop(fuse_fd);

        // Newly opened FUSE fd succeeds under new epoch
        let mut fresh = File::open(&fpath).unwrap();
        let mut small = Vec::new();
        fresh.read_to_end(&mut small).unwrap();
        drop(fresh);
        drop(mount);
    }

    #[test]
    fn fuse3_strict_coherence_cross_protocol_and_rollback_estale() {
        let tmp_store = tempdir_in("/tmp").unwrap();
        let tmp_mnt = tempdir_in("/tmp").unwrap();
        let pack = Arc::new(PackSegmentStore::open(tmp_store.path(), PackConfig::default()).unwrap());
        let core = Arc::new(HandleIoEngine::new(pack));
        let ws = WorkspaceId(1);
        let branch = BranchId(0);

        let core_h = core
            .open(
                ws,
                branch,
                "main.rs",
                true,
                HandleCapabilities {
                    can_read: true,
                    can_write: true,
                },
            )
            .unwrap();
        core.write_at(&core_h, 0, b"v1-from-core").unwrap();

        let mount = Fuse3Mount::mount(
            Arc::clone(&core),
            ws,
            branch,
            CoherenceMode::StrictCoherence,
            tmp_mnt.path(),
        )
        .unwrap();

        let fpath = mount.mountpoint().join("main.rs");
        wait_for_mount_file(&fpath);

        let mut fuse_fd = OpenOptions::new().read(true).write(true).open(&fpath).unwrap();
        let mut buf = vec![0u8; 32];
        let n = fuse_fd.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"v1-from-core");

        core.write_at(&core_h, 0, b"v2-updated-core!").unwrap();
        assert_eq!(std::fs::read(&fpath).unwrap(), b"v2-updated-core!");
        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        let n2 = fuse_fd.read(&mut buf).unwrap();
        assert_eq!(&buf[..n2], b"v2-updated-core!");

        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        fuse_fd.write_all(b"v3-from-fuse3!!!").unwrap();
        assert_eq!(&core.read_at(&core_h, 0, 16).unwrap()[..], b"v3-from-fuse3!!!");

        mount.notify_rollback_invalidation(branch).unwrap();
        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        let err = fuse_fd.read(&mut buf).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ESTALE));
        drop(fuse_fd);

        let mut fresh = File::open(&fpath).unwrap();
        let mut small = Vec::new();
        fresh.read_to_end(&mut small).unwrap();
        drop(fresh);
        drop(mount);
    }

    #[test]
    fn fuser_balanced_mode_active_invalidation_on_rollback() {
        let tmp_store = tempdir_in("/tmp").unwrap();
        let tmp_mnt = tempdir_in("/tmp").unwrap();
        let pack = Arc::new(PackSegmentStore::open(tmp_store.path(), PackConfig::default()).unwrap());
        let core = Arc::new(HandleIoEngine::new(pack));
        let ws = WorkspaceId(1);
        let branch = BranchId(0);

        let core_h = core
            .open(
                ws,
                branch,
                "config.toml",
                true,
                HandleCapabilities {
                    can_read: true,
                    can_write: true,
                },
            )
            .unwrap();
        core.write_at(&core_h, 0, b"mode = 'alpha'").unwrap();
        core.flush_inode(&core_h, proto_common::DurabilityMode::Writeback)
            .unwrap();

        let mount = FuserMount::mount(
            Arc::clone(&core),
            ws,
            branch,
            CoherenceMode::Balanced,
            tmp_mnt.path(),
        )
        .unwrap();

        let fpath = mount.mountpoint().join("config.toml");
        wait_for_mount_file(&fpath);

        let mut fuse_fd = File::open(&fpath).unwrap();
        let mut buf = vec![0u8; 32];
        let n = fuse_fd.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"mode = 'alpha'");

        // Notify rollback invalidation clears kernel page cache via inval_inode -> next read returns ESTALE
        mount.notify_rollback_invalidation(branch).unwrap();
        fuse_fd.seek(SeekFrom::Start(0)).unwrap();
        let err = fuse_fd.read(&mut buf).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ESTALE));
        drop(fuse_fd);

        // New handle under incremented epoch reads committed Pack state cleanly
        assert_eq!(std::fs::read(&fpath).unwrap(), b"mode = 'alpha'");
        drop(mount);
    }
}
