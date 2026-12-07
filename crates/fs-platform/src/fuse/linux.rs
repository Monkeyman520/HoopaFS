use fs_core::{
    BranchEpoch, BranchId, FilesystemProvider, FileStat, FsError, FsResult, HandleId, HoopaCore,
    InodeId, InvalidationHook, NodeKind, OpenFlags as CoreOpenFlags, ReaddirCookie, Session,
    SetAttr, Workspace, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::FuseMountConfig;

const FUSE_ROOT_INO: u64 = 1;

fn fs_err_to_errno(err: &FsError) -> libc::c_int {
    match err {
        FsError::StaleEpoch => libc::ESTALE,
        FsError::NotFound => libc::ENOENT,
        FsError::AlreadyExists => libc::EEXIST,
        FsError::NotEmpty => libc::ENOTEMPTY,
        FsError::NotADirectory => libc::ENOTDIR,
        FsError::IsADirectory => libc::EISDIR,
        FsError::NoSpace => libc::ENOSPC,
        FsError::QuotaExceeded(_) => libc::EDQUOT,
        FsError::PermissionDenied(_)
        | FsError::NamespaceEscape(_)
        | FsError::CapabilityUnsupported(_) => libc::EACCES,
        FsError::NotSupported => libc::ENOTSUP,
        FsError::InvalidArgument(_)
        | FsError::PortabilityViolation(_)
        | FsError::RenameCycle => libc::EINVAL,
        _ => libc::EIO,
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
            blocks: st.size.div_ceil(512),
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
                match self.inner.provider.fast_path().stat_scoped(
                    self.inner.ws.id,
                    self.inner.sess.id,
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
                if let Err(e) = self.inner.provider.fast_path().stat_scoped(
                    self.inner.ws.id,
                    self.inner.sess.id,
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
        _ino: fuser::INodeNo,
        _newparent: fuser::INodeNo,
        _newname: &OsStr,
        reply: fuser::ReplyEntry,
    ) {
        // FS-009 Hardlink deferred to P1 (`ADR-0002`, `CONSTITUTION.md` Art. 3 §1).
        reply.error(fuser::Errno::from_i32(libc::ENOTSUP));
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
                reply.opened(fuser::FileHandle(fh), self.inner.open_response_flags());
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
        match self.inner.provider.fast_path().read_at_scoped(
            self.inner.ws.id,
            self.inner.sess.id,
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
        match self.inner.provider.fast_path().write_at_scoped(
            self.inner.ws.id,
            self.inner.sess.id,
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
        match self.inner.provider.fast_path().flush_scoped(
            self.inner.ws.id,
            self.inner.sess.id,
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
        match self.inner.provider.fast_path().fsync_scoped(
            self.inner.ws.id,
            self.inner.sess.id,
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
}

impl InvalidationHook for FuseRollbackHook {
    fn on_branch_rollback(&self, branch_id: BranchId, _new_epoch: BranchEpoch) {
        if branch_id != self.branch_id {
            return;
        }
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
        if let Some(ref pt) = cfg.passthrough {
            pt.validate()?;
        }
        let mountpoint = cfg.mountpoint.clone();
        let known_inodes = Arc::new(Mutex::new(HashSet::from([FUSE_ROOT_INO])));
        let known_entries = Arc::new(Mutex::new(HashSet::new()));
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
        });

        let fs = HoopaFuseFs { inner };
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
        });
        core.ver().register_invalidation_hook(Arc::clone(&hook));

        Ok(Self {
            mountpoint,
            core,
            hook,
            _session: bg,
        })
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }
}

impl Drop for FuserMount {
    fn drop(&mut self) {
        self.core.ver().unregister_invalidation_hook(&self.hook);
    }
}
