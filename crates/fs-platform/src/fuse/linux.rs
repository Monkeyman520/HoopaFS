use fs_core::{
    AdvisoryLockKind, BranchEpoch, BranchId, FallocateMode, FileStat, FilesystemProvider, FsError,
    FsResult, FusePassthroughMode, HandleId, HoopaCore, InodeId, InvalidationHook, NodeKind,
    OpenFlags as CoreOpenFlags, PosixLockRange, ReaddirCookie, SeekWhence, Session, SetAttr,
    Workspace, XattrSetFlags, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{FuseMountConfig, probe_fuse_passthrough};

const FUSE_ROOT_INO: u64 = 1;

fn fs_err_to_errno(err: &FsError) -> libc::c_int {
    match err {
        FsError::StaleEpoch => libc::ESTALE,
        FsError::NotFound => libc::ENOENT,
        FsError::AlreadyExists => libc::EEXIST,
        FsError::NotEmpty => libc::ENOTEMPTY,
        FsError::NotADirectory => libc::ENOTDIR,
        FsError::IsADirectory => libc::EISDIR,
        FsError::TooManyLinks => libc::EMLINK,
        FsError::NoSpace => libc::ENOSPC,
        FsError::QuotaExceeded(_) => libc::EDQUOT,
        FsError::RateLimited(_) | FsError::WouldBlock(_) => libc::EAGAIN,
        FsError::PermissionDenied(_)
        | FsError::NamespaceEscape(_)
        | FsError::CapabilityUnsupported(_) => libc::EACCES,
        FsError::NotSupported => libc::ENOTSUP,
        FsError::InvalidArgument(msg) => {
            if msg.contains("ENXIO") {
                libc::ENXIO
            } else if msg.contains("ENODATA") {
                libc::ENODATA
            } else if msg.contains("ERANGE") {
                libc::ERANGE
            } else {
                libc::EINVAL
            }
        }
        FsError::PortabilityViolation(_) | FsError::RenameCycle => libc::EINVAL,
        _ => libc::EIO,
    }
}

fn xattr_err_to_errno(err: &FsError) -> libc::c_int {
    match err {
        FsError::NotFound => libc::ENODATA,
        other => fs_err_to_errno(other),
    }
}

fn fuse_typ_to_lock_kind(typ: i32) -> Result<AdvisoryLockKind, libc::c_int> {
    if typ == libc::F_RDLCK {
        Ok(AdvisoryLockKind::Shared)
    } else if typ == libc::F_WRLCK {
        Ok(AdvisoryLockKind::Exclusive)
    } else if typ == libc::F_UNLCK {
        Ok(AdvisoryLockKind::Unlock)
    } else {
        Err(libc::EINVAL)
    }
}

fn lock_kind_to_fuse_typ(kind: AdvisoryLockKind) -> i32 {
    match kind {
        AdvisoryLockKind::Shared => libc::F_RDLCK,
        AdvisoryLockKind::Exclusive => libc::F_WRLCK,
        AdvisoryLockKind::Unlock => libc::F_UNLCK,
    }
}

fn posix_range_from_fuse(
    start: u64,
    end: u64,
    typ: i32,
    owner_id: u64,
    pid: u32,
) -> Result<PosixLockRange, libc::c_int> {
    let kind = fuse_typ_to_lock_kind(typ)?;
    let len = if end >= i64::MAX as u64 {
        None
    } else {
        Some(end.saturating_sub(start).saturating_add(1))
    };
    Ok(PosixLockRange {
        kind,
        start,
        len,
        owner_id,
        pid,
    })
}

fn fuse_end_from_range(range: &PosixLockRange) -> u64 {
    match range.len {
        None | Some(0) => i64::MAX as u64,
        Some(l) => range.start.saturating_add(l - 1),
    }
}

fn ns_to_system_time(ns: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_nanos(ns)
}

fn system_time_to_ns(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn time_or_now_to_ns(t: fuser::TimeOrNow, now_ns: u64) -> u64 {
    match t {
        fuser::TimeOrNow::SpecificTime(st) => system_time_to_ns(st),
        fuser::TimeOrNow::Now => now_ns,
    }
}

#[derive(Default)]
struct PassthroughBackingCache {
    limit: usize,
    by_handle: HashMap<u64, Arc<fuser::BackingId>>,
    by_inode: HashMap<u64, Weak<fuser::BackingId>>,
}

impl PassthroughBackingCache {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            by_handle: HashMap::new(),
            by_inode: HashMap::new(),
        }
    }

    fn get_or_open(
        &mut self,
        fuse_ino: u64,
        fh: u64,
        open_cb: impl FnOnce() -> std::io::Result<fuser::BackingId>,
    ) -> std::io::Result<Arc<fuser::BackingId>> {
        if let Some(existing) = self.by_inode.get(&fuse_ino).and_then(Weak::upgrade) {
            self.by_handle.insert(fh, Arc::clone(&existing));
            return Ok(existing);
        }
        if self.limit > 0 && self.by_handle.len() >= self.limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "passthrough backing_fd_limit reached",
            ));
        }
        let id = Arc::new(open_cb()?);
        self.by_inode.insert(fuse_ino, Arc::downgrade(&id));
        self.by_handle.insert(fh, Arc::clone(&id));
        Ok(id)
    }

    fn release(&mut self, fh: u64) {
        self.by_handle.remove(&fh);
        self.by_inode.retain(|_, w| w.strong_count() > 0);
    }

    fn clear(&mut self) {
        self.by_handle.clear();
        self.by_inode.clear();
    }
}

struct FuseInner {
    core: Arc<HoopaCore>,
    provider: Arc<dyn FilesystemProvider>,
    ws: Workspace,
    sess: Session,
    cfg: FuseMountConfig,
    handles: Mutex<HashMap<u64, HandleId>>,
    next_fh: AtomicU64,
    known_inodes: Arc<Mutex<HashSet<u64>>>,
    known_entries: Arc<Mutex<HashSet<(u64, String)>>>,
    host_uid: u32,
    host_gid: u32,
    mmap_supported: AtomicBool,
    passthrough_requested: bool,
    passthrough_active: AtomicBool,
    backing_cache: Arc<Mutex<PassthroughBackingCache>>,
    passthrough_opens: AtomicU64,
    passthrough_fallbacks: AtomicU64,
}

impl FuseInner {
    fn to_vfs_ino(&self, fuse_ino: u64) -> InodeId {
        if fuse_ino == FUSE_ROOT_INO {
            self.ws.namespace.root_inode
        } else {
            InodeId(fuse_ino)
        }
    }

    fn to_fuse_ino(&self, vfs_ino: InodeId) -> u64 {
        if vfs_ino == self.ws.namespace.root_inode {
            FUSE_ROOT_INO
        } else {
            vfs_ino.0
        }
    }

    fn record_inode(&self, fuse_ino: u64) {
        self.known_inodes.lock().insert(fuse_ino);
    }

    fn record_entry(&self, parent_fuse_ino: u64, name: &str, child_fuse_ino: u64) {
        self.known_inodes.lock().insert(child_fuse_ino);
        self.known_entries
            .lock()
            .insert((parent_fuse_ino, name.to_string()));
    }

    fn current_epoch(&self) -> u64 {
        self.core
            .meta()
            .get_branch(self.ws.branch_id)
            .ok()
            .flatten()
            .map(|b| b.epoch.0)
            .unwrap_or(1)
    }

    fn to_file_attr(&self, st: &FileStat) -> fuser::FileAttr {
        let kind = match st.kind {
            NodeKind::Dir => fuser::FileType::Directory,
            NodeKind::File => fuser::FileType::RegularFile,
            NodeKind::Symlink => fuser::FileType::Symlink,
        };
        let uid = if st.uid == 0 { self.host_uid } else { st.uid };
        let gid = if st.gid == 0 { self.host_gid } else { st.gid };
        fuser::FileAttr {
            ino: fuser::INodeNo(self.to_fuse_ino(st.id)),
            size: st.size,
            blocks: st.blocks,
            atime: ns_to_system_time(st.atime_ns),
            mtime: ns_to_system_time(st.mtime_ns),
            ctime: ns_to_system_time(st.ctime_ns),
            crtime: ns_to_system_time(st.ctime_ns),
            kind,
            perm: (st.mode & 0o7777) as u16,
            nlink: st.nlink.max(1),
            uid,
            gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    fn open_flags_from_raw(flags: i32, truncate: bool) -> CoreOpenFlags {
        let acc = flags & libc::O_ACCMODE;
        let write = acc == libc::O_WRONLY || acc == libc::O_RDWR;
        let read = acc == libc::O_RDONLY || acc == libc::O_RDWR;
        CoreOpenFlags {
            read: read || write,
            write,
            create: false,
            exclusive: false,
            truncate: write && (truncate || (flags & libc::O_TRUNC) != 0),
            append: (flags & libc::O_APPEND) != 0,
        }
    }

    fn open_response_flags(&self) -> fuser::FopenFlags {
        if self.cfg.coherence.direct_io() {
            fuser::FopenFlags::FOPEN_DIRECT_IO
        } else {
            fuser::FopenFlags::empty()
        }
    }
}

struct HoopaFuseFs {
    inner: Arc<FuseInner>,
}

impl fuser::Filesystem for HoopaFuseFs {
    fn init(
        &mut self,
        _req: &fuser::Request,
        config: &mut fuser::KernelConfig,
    ) -> std::io::Result<()> {
        // Negotiate POSIX fcntl byte-range locking; note fuser 0.19.0 does not expose a separate
        // Filesystem::flock callback, so BSD flock(2) remains kernel-managed while fcntl uses getlk/setlk.
        if config.capabilities().contains(fuser::InitFlags::FUSE_POSIX_LOCKS) {
            let _ = config.add_capabilities(fuser::InitFlags::FUSE_POSIX_LOCKS);
        }
        if self.inner.cfg.coherence.direct_io() {
            // StrictCoherence keeps FOPEN_DIRECT_IO intact (INV-025); honestly probe kernel ALLOW_MMAP.
            let supported = config
                .capabilities()
                .contains(fuser::InitFlags::FUSE_DIRECT_IO_ALLOW_MMAP)
                && config
                    .add_capabilities(fuser::InitFlags::FUSE_DIRECT_IO_ALLOW_MMAP)
                    .is_ok();
            self.inner.mmap_supported.store(supported, Ordering::Relaxed);
        } else {
            self.inner.mmap_supported.store(true, Ordering::Relaxed);
        }
        if self.inner.passthrough_requested {
            let kernel_has = config
                .capabilities()
                .contains(fuser::InitFlags::FUSE_PASSTHROUGH);
            if kernel_has
                && config
                    .add_capabilities(fuser::InitFlags::FUSE_PASSTHROUGH)
                    .is_ok()
            {
                self.inner.passthrough_active.store(true, Ordering::Relaxed);
            } else if matches!(
                self.inner.cfg.passthrough.map(|p| p.effective_mode()),
                Some(FusePassthroughMode::Required)
            ) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "kernel FUSE session declined InitFlags::FUSE_PASSTHROUGH",
                ));
            }
        }
        Ok(())
    }
    fn lookup(
        &self,
        _req: &fuser::Request,
        parent: fuser::INodeNo,
        name: &OsStr,
        reply: fuser::ReplyEntry,
    ) {
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::ENOENT);
            return;
        };
        let vfs_parent = self.inner.to_vfs_ino(parent.0);
        match self
            .inner
            .provider
            .lookup_child(&self.inner.ws, &self.inner.sess, vfs_parent, name_str)
        {
            Ok(child_ino) => match self
                .inner
                .provider
                .stat_inode(&self.inner.ws, &self.inner.sess, child_ino)
            {
                Ok(st) => {
                    let fuse_child = self.inner.to_fuse_ino(child_ino);
                    self.inner.record_entry(parent.0, name_str, fuse_child);
                    let ttl = self.inner.cfg.coherence.ttl();
                    let epoch = self.inner.current_epoch();
                    reply.entry(&ttl, &self.inner.to_file_attr(&st), fuser::Generation(epoch));
                }
                Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
            },
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn getattr(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        fh: Option<fuser::FileHandle>,
        reply: fuser::ReplyAttr,
    ) {
        let ttl = self.inner.cfg.coherence.ttl();
        if let Some(fh_val) = fh {
            if let Some(hid) = self.inner.handles.lock().get(&fh_val.0).copied() {
                match self.inner.provider.stat_handle_scoped(
                    &self.inner.ws,
                    &self.inner.sess,
                    hid,
                ) {
                    Ok(st) => {
                        reply.attr(&ttl, &self.inner.to_file_attr(&st));
                        return;
                    }
                    Err(e) => {
                        reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e)));
                        return;
                    }
                }
            }
        }
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self
            .inner
            .provider
            .stat_inode(&self.inner.ws, &self.inner.sess, vfs_ino)
        {
            Ok(st) => {
                self.inner.record_inode(ino.0);
                reply.attr(&ttl, &self.inner.to_file_attr(&st));
            }
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn setattr(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<fuser::TimeOrNow>,
        mtime: Option<fuser::TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<fuser::FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<fuser::BsdFileFlags>,
        _kill_suid_gid: bool,
        reply: fuser::ReplyAttr,
    ) {
        // Verify handle epoch if setattr comes through an open file handle.
        if let Some(fh_val) = fh {
            if let Some(hid) = self.inner.handles.lock().get(&fh_val.0).copied() {
                if let Err(e) = self.inner.provider.stat_handle_scoped(
                    &self.inner.ws,
                    &self.inner.sess,
                    hid,
                ) {
                    reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e)));
                    return;
                }
            }
        }
        let now = now_unix_ns();
        let attr = SetAttr {
            mode,
            uid,
            gid,
            atime_ns: atime.map(|t| time_or_now_to_ns(t, now)),
            mtime_ns: mtime.map(|t| time_or_now_to_ns(t, now)),
        };
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self.inner.provider.setattr_inode(
            &self.inner.ws,
            &self.inner.sess,
            vfs_ino,
            attr,
            size,
            now,
        ) {
            Ok(st) => reply.attr(
                &self.inner.cfg.coherence.ttl(),
                &self.inner.to_file_attr(&st),
            ),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn readlink(&self, _req: &fuser::Request, ino: fuser::INodeNo, reply: fuser::ReplyData) {
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self
            .inner
            .provider
            .readlink_inode(&self.inner.ws, &self.inner.sess, vfs_ino)
        {
            Ok(target) => reply.data(target.as_bytes()),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn mknod(
        &self,
        _req: &fuser::Request,
        _parent: fuser::INodeNo,
        _name: &OsStr,
        _mode: u32,
        _umask: u32,
        _rdev: u32,
        _owner: fuser::Owner,
        reply: fuser::ReplyEntry,
    ) {
        // P0 forbids special/device nodes cleanly with ENOTSUP (`CONSTITUTION.md` Art. 3 §1).
        reply.error(fuser::Errno::from_i32(libc::ENOTSUP));
    }

    fn mkdir(
        &self,
        _req: &fuser::Request,
        parent: fuser::INodeNo,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        _owner: fuser::Owner,
        reply: fuser::ReplyEntry,
    ) {
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let now = now_unix_ns();
        let vfs_parent = self.inner.to_vfs_ino(parent.0);
        match self.inner.provider.mkdir_in_dir(
            &self.inner.ws,
            &self.inner.sess,
            vfs_parent,
            name_str,
            mode,
            now,
        ) {
            Ok(ino) => match self
                .inner
                .provider
                .stat_inode(&self.inner.ws, &self.inner.sess, ino)
            {
                Ok(st) => {
                    let fuse_ino = self.inner.to_fuse_ino(ino);
                    self.inner.record_entry(parent.0, name_str, fuse_ino);
                    let ttl = self.inner.cfg.coherence.ttl();
                    let epoch = self.inner.current_epoch();
                    reply.entry(&ttl, &self.inner.to_file_attr(&st), fuser::Generation(epoch));
                }
                Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
            },
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn unlink(
        &self,
        _req: &fuser::Request,
        parent: fuser::INodeNo,
        name: &OsStr,
        reply: fuser::ReplyEmpty,
    ) {
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::ENOENT);
            return;
        };
        let vfs_parent = self.inner.to_vfs_ino(parent.0);
        match self.inner.provider.unlink_in_dir(
            &self.inner.ws,
            &self.inner.sess,
            vfs_parent,
            name_str,
        ) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn rmdir(
        &self,
        _req: &fuser::Request,
        parent: fuser::INodeNo,
        name: &OsStr,
        reply: fuser::ReplyEmpty,
    ) {
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::ENOENT);
            return;
        };
        let vfs_parent = self.inner.to_vfs_ino(parent.0);
        match self.inner.provider.rmdir_in_dir(
            &self.inner.ws,
            &self.inner.sess,
            vfs_parent,
            name_str,
        ) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn symlink(
        &self,
        _req: &fuser::Request,
        parent: fuser::INodeNo,
        link_name: &OsStr,
        target: &Path,
        _owner: fuser::Owner,
        reply: fuser::ReplyEntry,
    ) {
        let (Some(name_str), Some(target_str)) = (link_name.to_str(), target.to_str()) else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let now = now_unix_ns();
        let vfs_parent = self.inner.to_vfs_ino(parent.0);
        match self.inner.provider.symlink_in_dir(
            &self.inner.ws,
            &self.inner.sess,
            vfs_parent,
            name_str,
            target_str,
            now,
        ) {
            Ok(ino) => match self
                .inner
                .provider
                .stat_inode(&self.inner.ws, &self.inner.sess, ino)
            {
                Ok(st) => {
                    let fuse_ino = self.inner.to_fuse_ino(ino);
                    self.inner.record_entry(parent.0, name_str, fuse_ino);
                    let ttl = self.inner.cfg.coherence.ttl();
                    let epoch = self.inner.current_epoch();
                    reply.entry(&ttl, &self.inner.to_file_attr(&st), fuser::Generation(epoch));
                }
                Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
            },
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn rename(
        &self,
        _req: &fuser::Request,
        parent: fuser::INodeNo,
        name: &OsStr,
        newparent: fuser::INodeNo,
        newname: &OsStr,
        _flags: fuser::RenameFlags,
        _owner: Option<fuser::Owner>,
        reply: fuser::ReplyEmpty,
    ) {
        let (Some(src), Some(dst)) = (name.to_str(), newname.to_str()) else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let vfs_src_p = self.inner.to_vfs_ino(parent.0);
        let vfs_dst_p = self.inner.to_vfs_ino(newparent.0);
        match self.inner.provider.rename_in_dir(
            &self.inner.ws,
            &self.inner.sess,
            vfs_src_p,
            src,
            vfs_dst_p,
            dst,
        ) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn link(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        newparent: fuser::INodeNo,
        newname: &OsStr,
        reply: fuser::ReplyEntry,
    ) {
        let Some(name_str) = newname.to_str() else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        let vfs_newparent = self.inner.to_vfs_ino(newparent.0);
        match self.inner.provider.link_in_dir(
            &self.inner.ws,
            &self.inner.sess,
            vfs_ino,
            vfs_newparent,
            name_str,
        ) {
            Ok(st) => {
                let fuse_ino = self.inner.to_fuse_ino(st.id);
                self.inner.record_entry(newparent.0, name_str, fuse_ino);
                let ttl = self.inner.cfg.coherence.ttl();
                let epoch = self.inner.current_epoch();
                reply.entry(&ttl, &self.inner.to_file_attr(&st), fuser::Generation(epoch));
            }
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn setxattr(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        name: &OsStr,
        value: &[u8],
        flags: i32,
        _position: u32,
        reply: fuser::ReplyEmpty,
    ) {
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let xflags = if flags == 0 {
            XattrSetFlags::Default
        } else if flags == libc::XATTR_CREATE {
            XattrSetFlags::Create
        } else if flags == libc::XATTR_REPLACE {
            XattrSetFlags::Replace
        } else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self.inner.provider.setxattr_inode(
            &self.inner.ws,
            &self.inner.sess,
            vfs_ino,
            name_str,
            value,
            xflags,
            now_unix_ns(),
        ) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(xattr_err_to_errno(&e))),
        }
    }

    fn getxattr(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        name: &OsStr,
        size: u32,
        reply: fuser::ReplyXattr,
    ) {
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self
            .inner
            .provider
            .getxattr_inode(&self.inner.ws, &self.inner.sess, vfs_ino, name_str)
        {
            Ok(val) => {
                if size == 0 {
                    reply.size(val.len() as u32);
                } else if val.len() > size as usize {
                    reply.error(fuser::Errno::ERANGE);
                } else {
                    reply.data(&val);
                }
            }
            Err(e) => reply.error(fuser::Errno::from_i32(xattr_err_to_errno(&e))),
        }
    }

    fn listxattr(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        size: u32,
        reply: fuser::ReplyXattr,
    ) {
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self
            .inner
            .provider
            .listxattr_inode(&self.inner.ws, &self.inner.sess, vfs_ino)
        {
            Ok(names) => {
                let mut raw = Vec::new();
                for n in names {
                    raw.extend_from_slice(n.as_bytes());
                    raw.push(0);
                }
                if size == 0 {
                    reply.size(raw.len() as u32);
                } else if raw.len() > size as usize {
                    reply.error(fuser::Errno::ERANGE);
                } else {
                    reply.data(&raw);
                }
            }
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn removexattr(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        name: &OsStr,
        reply: fuser::ReplyEmpty,
    ) {
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self.inner.provider.removexattr_inode(
            &self.inner.ws,
            &self.inner.sess,
            vfs_ino,
            name_str,
            now_unix_ns(),
        ) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(xattr_err_to_errno(&e))),
        }
    }

    fn fallocate(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        _fh: fuser::FileHandle,
        offset: u64,
        length: u64,
        mode: i32,
        reply: fuser::ReplyEmpty,
    ) {
        let fmode = if mode == 0 {
            FallocateMode::Allocate
        } else if mode == libc::FALLOC_FL_KEEP_SIZE {
            FallocateMode::KeepSize
        } else if (mode & libc::FALLOC_FL_PUNCH_HOLE) != 0 {
            if (mode & libc::FALLOC_FL_KEEP_SIZE) == 0 {
                reply.error(fuser::Errno::EINVAL);
                return;
            }
            FallocateMode::PunchHole
        } else {
            reply.error(fuser::Errno::from_i32(libc::EOPNOTSUPP));
            return;
        };
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self.inner.provider.fallocate_inode(
            &self.inner.ws,
            &self.inner.sess,
            vfs_ino,
            fmode,
            offset,
            length,
            now_unix_ns(),
        ) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn lseek(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        _fh: fuser::FileHandle,
        offset: i64,
        whence: i32,
        reply: fuser::ReplyLseek,
    ) {
        if offset < 0 {
            reply.error(fuser::Errno::EINVAL);
            return;
        }
        let sw = if whence == libc::SEEK_DATA {
            SeekWhence::Data
        } else if whence == libc::SEEK_HOLE {
            SeekWhence::Hole
        } else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self
            .inner
            .provider
            .lseek_hole(&self.inner.ws, &self.inner.sess, vfs_ino, offset as u64, sw)
        {
            Ok(pos) => reply.offset(pos as i64),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn getlk(
        &self,
        _req: &fuser::Request,
        _ino: fuser::INodeNo,
        fh: fuser::FileHandle,
        lock_owner: fuser::LockOwner,
        start: u64,
        end: u64,
        typ: i32,
        pid: u32,
        reply: fuser::ReplyLock,
    ) {
        let Some(hid) = self.inner.handles.lock().get(&fh.0).copied() else {
            reply.error(fuser::Errno::EBADF);
            return;
        };
        let req_range = match posix_range_from_fuse(start, end, typ, lock_owner.0, pid) {
            Ok(r) => r,
            Err(errno) => {
                reply.error(fuser::Errno::from_i32(errno));
                return;
            }
        };
        match self
            .inner
            .provider
            .getlk(&self.inner.ws, &self.inner.sess, hid, req_range)
        {
            Ok(Some(conflict)) => {
                reply.locked(
                    conflict.start,
                    fuse_end_from_range(&conflict),
                    lock_kind_to_fuse_typ(conflict.kind),
                    conflict.pid,
                );
            }
            Ok(None) => {
                reply.locked(start, end, libc::F_UNLCK, 0);
            }
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn setlk(
        &self,
        _req: &fuser::Request,
        _ino: fuser::INodeNo,
        fh: fuser::FileHandle,
        lock_owner: fuser::LockOwner,
        start: u64,
        end: u64,
        typ: i32,
        pid: u32,
        _sleep: bool,
        reply: fuser::ReplyEmpty,
    ) {
        let Some(hid) = self.inner.handles.lock().get(&fh.0).copied() else {
            reply.error(fuser::Errno::EBADF);
            return;
        };
        let req_range = match posix_range_from_fuse(start, end, typ, lock_owner.0, pid) {
            Ok(r) => r,
            Err(errno) => {
                reply.error(fuser::Errno::from_i32(errno));
                return;
            }
        };
        match self
            .inner
            .provider
            .setlk(&self.inner.ws, &self.inner.sess, hid, req_range)
        {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }
    fn create(
        &self,
        _req: &fuser::Request,
        parent: fuser::INodeNo,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        flags: i32,
        _kill_suid_gid: bool,
        _owner: fuser::Owner,
        reply: fuser::ReplyCreate,
    ) {
        let Some(name_str) = name.to_str() else {
            reply.error(fuser::Errno::EINVAL);
            return;
        };
        let now = now_unix_ns();
        let vfs_parent = self.inner.to_vfs_ino(parent.0);
        let ino = match self.inner.provider.create_in_dir(
            &self.inner.ws,
            &self.inner.sess,
            vfs_parent,
            name_str,
            mode,
            now,
        ) {
            Ok(id) => id,
            Err(e) => {
                reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e)));
                return;
            }
        };
        let open_flags = FuseInner::open_flags_from_raw(flags, false);
        let handle = match self.inner.provider.open_inode(
            &self.inner.ws,
            &self.inner.sess,
            ino,
            open_flags,
            now,
        ) {
            Ok(h) => h,
            Err(e) => {
                reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e)));
                return;
            }
        };
        let st = match self
            .inner
            .provider
            .stat_inode(&self.inner.ws, &self.inner.sess, ino)
        {
            Ok(s) => s,
            Err(e) => {
                let _ = self.inner.provider.close_scoped(
                    &self.inner.ws,
                    &self.inner.sess,
                    handle.id,
                    now,
                );
                reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e)));
                return;
            }
        };
        let fh = self.inner.next_fh.fetch_add(1, Ordering::Relaxed);
        self.inner.handles.lock().insert(fh, handle.id);
        let fuse_ino = self.inner.to_fuse_ino(ino);
        self.inner.record_entry(parent.0, name_str, fuse_ino);
        let ttl = self.inner.cfg.coherence.ttl();
        let epoch = self.inner.current_epoch();
        reply.created(
            &ttl,
            &self.inner.to_file_attr(&st),
            fuser::Generation(epoch),
            fuser::FileHandle(fh),
            self.inner.open_response_flags(),
        );
    }

    fn open(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        flags: fuser::OpenFlags,
        _kill_suid_gid: bool,
        reply: fuser::ReplyOpen,
    ) {
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        let open_flags = FuseInner::open_flags_from_raw(flags.0 as i32, false);
        let now = now_unix_ns();
        match self.inner.provider.open_inode(
            &self.inner.ws,
            &self.inner.sess,
            vfs_ino,
            open_flags,
            now,
        ) {
            Ok(h) => {
                let fh = self.inner.next_fh.fetch_add(1, Ordering::Relaxed);
                self.inner.handles.lock().insert(fh, h.id);
                self.inner.record_inode(ino.0);
                let resp_flags = self.inner.open_response_flags();
                if self.inner.passthrough_active.load(Ordering::Relaxed) && !open_flags.write {
                    if let Ok(Some(info)) = self.inner.provider.passthrough_backing_info(
                        &self.inner.ws,
                        &self.inner.sess,
                        h.id,
                    ) {
                        if info.is_eligible() {
                            let mut cache = self.inner.backing_cache.lock();
                            if let Ok(backing_id) = cache.get_or_open(ino.0, fh, || {
                                reply.open_backing(&info.file)
                            }) {
                                self.inner
                                    .passthrough_opens
                                    .fetch_add(1, Ordering::Relaxed);
                                reply.opened_passthrough(
                                    fuser::FileHandle(fh),
                                    resp_flags,
                                    &backing_id,
                                );
                                return;
                            }
                        }
                    }
                    self.inner
                        .passthrough_fallbacks
                        .fetch_add(1, Ordering::Relaxed);
                }
                reply.opened(fuser::FileHandle(fh), resp_flags);
            }
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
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
        let Some(hid) = self.inner.handles.lock().get(&fh.0).copied() else {
            reply.error(fuser::Errno::EBADF);
            return;
        };
        match self.inner.provider.read_at_scoped(
            &self.inner.ws,
            &self.inner.sess,
            hid,
            offset,
            size as usize,
        ) {
            Ok(bytes) => reply.data(&bytes),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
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
        let Some(hid) = self.inner.handles.lock().get(&fh.0).copied() else {
            reply.error(fuser::Errno::EBADF);
            return;
        };
        match self.inner.provider.write_at_scoped(
            &self.inner.ws,
            &self.inner.sess,
            hid,
            offset,
            data,
        ) {
            Ok(n) => reply.written(n as u32),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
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
        let Some(hid) = self.inner.handles.lock().get(&fh.0).copied() else {
            reply.ok();
            return;
        };
        let now = now_unix_ns();
        match self.inner.provider.flush_scoped(
            &self.inner.ws,
            &self.inner.sess,
            hid,
            now,
        ) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn fsync(
        &self,
        _req: &fuser::Request,
        _ino: fuser::INodeNo,
        fh: fuser::FileHandle,
        _datasync: bool,
        reply: fuser::ReplyEmpty,
    ) {
        let Some(hid) = self.inner.handles.lock().get(&fh.0).copied() else {
            reply.error(fuser::Errno::EBADF);
            return;
        };
        let now = now_unix_ns();
        match self.inner.provider.fsync_scoped(
            &self.inner.ws,
            &self.inner.sess,
            hid,
            now,
        ) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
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
        self.inner.backing_cache.lock().release(fh.0);
        if let Some(hid) = self.inner.handles.lock().remove(&fh.0) {
            let _ = self.inner.provider.close_scoped(
                &self.inner.ws,
                &self.inner.sess,
                hid,
                now_unix_ns(),
            );
        }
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
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        let mut all_entries = Vec::new();
        let mut cookie: Option<ReaddirCookie> = None;
        loop {
            match self.inner.provider.readdir_inode(
                &self.inner.ws,
                &self.inner.sess,
                vfs_ino,
                cookie.as_ref(),
                1024,
            ) {
                Ok(page) => {
                    all_entries.extend(page.entries);
                    match page.next_cookie {
                        Some(c) => cookie = Some(c),
                        None => break,
                    }
                }
                Err(e) => {
                    reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e)));
                    return;
                }
            }
        }

        let mut list: Vec<(u64, fuser::FileType, String)> = vec![
            (ino.0, fuser::FileType::Directory, ".".into()),
            (FUSE_ROOT_INO, fuser::FileType::Directory, "..".into()),
        ];
        for d in all_entries {
            if let Ok(st) = self
                .inner
                .provider
                .stat_inode(&self.inner.ws, &self.inner.sess, d.inode_id)
            {
                let ftype = match st.kind {
                    NodeKind::Dir => fuser::FileType::Directory,
                    NodeKind::File => fuser::FileType::RegularFile,
                    NodeKind::Symlink => fuser::FileType::Symlink,
                };
                let f_ino = self.inner.to_fuse_ino(d.inode_id);
                self.inner.record_entry(ino.0, &d.name, f_ino);
                list.push((f_ino, ftype, d.name));
            }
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

    fn fsyncdir(
        &self,
        _req: &fuser::Request,
        ino: fuser::INodeNo,
        _fh: fuser::FileHandle,
        _datasync: bool,
        reply: fuser::ReplyEmpty,
    ) {
        let vfs_ino = self.inner.to_vfs_ino(ino.0);
        match self
            .inner
            .provider
            .fsync_dir_inode(&self.inner.ws, &self.inner.sess, vfs_ino)
        {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuser::Errno::from_i32(fs_err_to_errno(&e))),
        }
    }

    fn statfs(&self, _req: &fuser::Request, _ino: fuser::INodeNo, reply: fuser::ReplyStatfs) {
        let stats = self.inner.core.blob().capacity_stats();
        let bsize = 4096u32;
        let blocks = stats.total_capacity_bytes / (bsize as u64);
        let bavail = stats.user_available_bytes() / (bsize as u64);
        let bfree = (stats.total_capacity_bytes.saturating_sub(stats.used_bytes)) / (bsize as u64);
        reply.statfs(blocks, bfree, bavail, 1_000_000, 1_000_000, bsize, 255, 0);
    }
}

struct FuseRollbackHook {
    branch_id: BranchId,
    notifier: fuser::Notifier,
    known_inodes: Arc<Mutex<HashSet<u64>>>,
    known_entries: Arc<Mutex<HashSet<(u64, String)>>>,
    backing_cache: Arc<Mutex<PassthroughBackingCache>>,
}

impl InvalidationHook for FuseRollbackHook {
    fn on_branch_rollback(&self, branch_id: BranchId, _new_epoch: BranchEpoch) {
        if branch_id != self.branch_id {
            return;
        }
        self.backing_cache.lock().clear();
        let _ = self.notifier.inc_epoch();
        let _ = self.notifier.inval_inode(fuser::INodeNo(FUSE_ROOT_INO), 0, 0);
        let inos: Vec<u64> = self.known_inodes.lock().iter().copied().collect();
        for ino in inos {
            let _ = self.notifier.inval_inode(fuser::INodeNo(ino), 0, 0);
        }
        let entries: Vec<(u64, String)> = self.known_entries.lock().iter().cloned().collect();
        for (parent, name) in entries {
            let _ = self
                .notifier
                .inval_entry(fuser::INodeNo(parent), OsStr::new(&name));
        }
    }
}

/// Active Linux FUSE mount backed by `fuser 0.19+` (`ADR-0011`, `INV-013`, `INV-029`).
pub struct FuserMount {
    mountpoint: PathBuf,
    core: Arc<HoopaCore>,
    inner: Arc<FuseInner>,
    hook: Arc<dyn InvalidationHook>,
    _session: fuser::BackgroundSession,
}

impl FuserMount {
    pub fn mount(
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        cfg: FuseMountConfig,
    ) -> FsResult<Self> {
        let (passthrough_requested, backing_fd_limit) = if let Some(ref pt) = cfg.passthrough {
            let probe = probe_fuse_passthrough();
            let active = pt.resolve_with_probe(&probe)?;
            (active, pt.backing_fd_limit)
        } else {
            (false, 0)
        };
        let mountpoint = cfg.mountpoint.clone();
        let known_inodes = Arc::new(Mutex::new(HashSet::from([FUSE_ROOT_INO])));
        let known_entries = Arc::new(Mutex::new(HashSet::new()));
        let backing_cache = Arc::new(Mutex::new(PassthroughBackingCache::new(backing_fd_limit)));
        let (host_uid, host_gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let branch_id = workspace.branch_id;

        let inner = Arc::new(FuseInner {
            core: Arc::clone(&core),
            provider,
            ws: workspace,
            sess: session,
            cfg: cfg.clone(),
            handles: Mutex::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
            known_inodes: Arc::clone(&known_inodes),
            known_entries: Arc::clone(&known_entries),
            host_uid,
            host_gid,
            mmap_supported: AtomicBool::new(!cfg.coherence.direct_io()),
            passthrough_requested,
            passthrough_active: AtomicBool::new(false),
            backing_cache: Arc::clone(&backing_cache),
            passthrough_opens: AtomicU64::new(0),
            passthrough_fallbacks: AtomicU64::new(0),
        });

        let fs = HoopaFuseFs { inner: Arc::clone(&inner) };
        let mut fcfg = fuser::Config::default();
        fcfg.acl = if cfg.allow_other {
            fuser::SessionACL::All
        } else {
            fuser::SessionACL::Owner
        };
        fcfg.mount_options = vec![
            fuser::MountOption::FSName("hoopafs".into()),
            fuser::MountOption::RW,
            fuser::MountOption::NoAtime,
            fuser::MountOption::DefaultPermissions,
        ];

        let session_handle = fuser::Session::new(fs, &mountpoint, &fcfg)
            .map_err(|e| FsError::Io(format!("fuser session create failed: {}", e)))?;
        let bg = session_handle
            .spawn()
            .map_err(|e| FsError::Io(format!("fuser spawn failed: {}", e)))?;
        let notifier = bg.notifier();

        let hook: Arc<dyn InvalidationHook> = Arc::new(FuseRollbackHook {
            branch_id,
            notifier,
            known_inodes,
            known_entries,
            backing_cache,
        });
        core.ver().register_invalidation_hook(Arc::clone(&hook));

        Ok(Self {
            mountpoint,
            core,
            inner,
            hook,
            _session: bg,
        })
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn mmap_supported(&self) -> bool {
        self.inner.mmap_supported.load(Ordering::Relaxed)
    }

    pub fn passthrough_active(&self) -> bool {
        self.inner.passthrough_active.load(Ordering::Relaxed)
    }

    pub fn passthrough_stats(&self) -> (u64, u64) {
        (
            self.inner.passthrough_opens.load(Ordering::Relaxed),
            self.inner.passthrough_fallbacks.load(Ordering::Relaxed),
        )
    }
}

impl Drop for FuserMount {
    fn drop(&mut self) {
        self.core.ver().unregister_invalidation_hook(&self.hook);
    }
}
