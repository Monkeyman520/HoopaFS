#![cfg(target_os = "linux")]

use std::ffi::{CStr, CString};
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::os::unix::fs::FileExt;
use std::path::Path;

use fs_core::{
    ContainmentLevel, FallocateMode, FsError, FsResult, NodeKind, OpenFlags, ProviderCapabilities,
    SeekWhence, SetAttr, XattrLimits, XattrSetFlags,
};

use super::{HostDirEntry, HostFileId, HostStat, PassthroughConfig};

const RESOLVE_NO_MAGICLINKS: u64 = 0x02;
const RESOLVE_BENEATH: u64 = 0x08;
const RESOLVE_CONTAINED: u64 = RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS;

#[repr(C)]
#[derive(Clone, Copy)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}

struct DirStreamGuard(*mut libc::DIR);

impl Drop for DirStreamGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
}

pub(crate) struct OsBackend {
    root_fd: OwnedFd,
}

impl OsBackend {
    pub(crate) fn open_root(config: &PassthroughConfig) -> FsResult<(Self, HostStat)> {
        let c_root = path_to_cstring(&config.root_path)?;
        let raw = unsafe {
            libc::open(
                c_root.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if raw < 0 {
            let err = std::io::Error::last_os_error();
            return Err(map_io_error(err, "open passthrough root"));
        }
        let root_fd = unsafe { OwnedFd::from_raw_fd(raw) };

        // Probe openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS); fail closed if unsupported (INV-025).
        let how = OpenHow {
            flags: (libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC) as u64,
            mode: 0,
            resolve: RESOLVE_CONTAINED,
        };
        let probe_cstr = CString::new(".").unwrap();
        let probe_res = unsafe {
            libc::syscall(
                libc::SYS_openat2,
                root_fd.as_raw_fd(),
                probe_cstr.as_ptr(),
                &how as *const OpenHow,
                std::mem::size_of::<OpenHow>(),
            )
        };
        if probe_res < 0 {
            let errno = errno_val();
            return Err(FsError::CapabilityUnsupported(format!(
                "Linux openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS) probe failed with errno {} ({})",
                errno,
                std::io::Error::from_raw_os_error(errno)
            )));
        }
        let _probe_fd = unsafe { OwnedFd::from_raw_fd(probe_res as RawFd) };

        let root_stat = fstat_fd(root_fd.as_raw_fd())?;
        if root_stat.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok((Self { root_fd }, root_stat))
    }

    pub(crate) fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            containment_level: ContainmentLevel::KernelAtomicOpenat2,
            supports_hardlink: true,
            supports_sparse: true,
            supports_xattr: true,
            supports_advisory_locks: true,
            supports_mmap_under_strict_coherence: false,
            supports_versioning: false,
        }
    }

    fn openat2_raw(
        dirfd: RawFd,
        rel_path: &str,
        flags: libc::c_int,
        mode: u32,
    ) -> FsResult<OwnedFd> {
        let rel = if rel_path.is_empty() { "." } else { rel_path };
        let c_rel = str_to_cstring(rel)?;
        // Linux openat2(2) fails with EINVAL if mode has bits outside 0o7777 or is non-zero without O_CREAT/O_TMPFILE.
        let sanitized_mode = if (flags & (libc::O_CREAT | libc::O_TMPFILE)) != 0 {
            (mode & 0o7777) as u64
        } else {
            0
        };
        let how = OpenHow {
            flags: (flags | libc::O_CLOEXEC) as u64,
            mode: sanitized_mode,
            resolve: RESOLVE_CONTAINED,
        };
        let fd = unsafe {
            libc::syscall(
                libc::SYS_openat2,
                dirfd,
                c_rel.as_ptr(),
                &how as *const OpenHow,
                std::mem::size_of::<OpenHow>(),
            )
        };
        if fd < 0 {
            return Err(map_errno(errno_val(), rel));
        }
        Ok(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
    }

    fn open_dir_rel(&self, rel_path: &str, expected_id: Option<HostFileId>) -> FsResult<OwnedFd> {
        let fd = Self::openat2_raw(
            self.root_fd.as_raw_fd(),
            rel_path,
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        )?;
        if let Some(exp) = expected_id {
            let st = fstat_fd(fd.as_raw_fd())?;
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        Ok(fd)
    }

    fn open_parent_for_leaf(&self, rel_path: &str) -> FsResult<(OwnedFd, CString)> {
        let trimmed = rel_path.trim_matches('/');
        if trimmed.is_empty() {
            return Err(FsError::InvalidArgument("root has no parent".into()));
        }
        let (parent_rel, leaf) = match trimmed.rsplit_once('/') {
            Some((p, l)) => (p, l),
            None => ("", trimmed),
        };
        if leaf.is_empty() || leaf == "." || leaf == ".." {
            if leaf == ".." {
                // Probe with openat2 so root-escaping `..` maps to NamespaceEscape.
                let _ = Self::openat2_raw(
                    self.root_fd.as_raw_fd(),
                    trimmed,
                    libc::O_PATH | libc::O_NOFOLLOW,
                    0,
                )?;
            }
            return Err(FsError::InvalidArgument(format!("invalid leaf {:?}", leaf)));
        }
        let parent_fd = self.open_dir_rel(parent_rel, None)?;
        let c_leaf = str_to_cstring(leaf)?;
        Ok((parent_fd, c_leaf))
    }

    pub(crate) fn stat_root(&self) -> FsResult<HostStat> {
        fstat_fd(self.root_fd.as_raw_fd())
    }

    pub(crate) fn stat_file(&self, file: &File) -> FsResult<HostStat> {
        fstat_fd(file.as_raw_fd())
    }

    pub(crate) fn stat_path(&self, rel_path: &str, follow_symlinks: bool) -> FsResult<HostStat> {
        let trimmed = rel_path.trim_matches('/');
        if trimmed.is_empty() || trimmed == "." {
            return self.stat_root();
        }
        if follow_symlinks {
            let fd = Self::openat2_raw(self.root_fd.as_raw_fd(), trimmed, libc::O_PATH, 0)?;
            return fstat_fd(fd.as_raw_fd());
        }
        // lstat: if final component is `.` or `..`, resolve via openat2 first.
        let last = trimmed.rsplit('/').next().unwrap_or(trimmed);
        if last == "." || last == ".." {
            let fd = Self::openat2_raw(self.root_fd.as_raw_fd(), trimmed, libc::O_PATH, 0)?;
            return fstat_fd(fd.as_raw_fd());
        }
        let (parent_fd, c_leaf) = self.open_parent_for_leaf(trimmed)?;
        fstatat_fd(parent_fd.as_raw_fd(), &c_leaf, libc::AT_SYMLINK_NOFOLLOW)
    }

    pub(crate) fn readdir_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<Vec<HostDirEntry>> {
        let dir_fd = self.open_dir_rel(rel_path, expected_host_id)?;
        let dup_fd = unsafe { libc::fcntl(dir_fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
        if dup_fd < 0 {
            return Err(map_errno(errno_val(), "dup dirfd"));
        }
        let dir_ptr = unsafe { libc::fdopendir(dup_fd) };
        if dir_ptr.is_null() {
            let err = errno_val();
            unsafe {
                libc::close(dup_fd);
            }
            return Err(map_errno(err, "fdopendir"));
        }
        let _guard = DirStreamGuard(dir_ptr);

        let mut entries = Vec::new();
        loop {
            set_errno(0);
            let dent = unsafe { libc::readdir(dir_ptr) };
            if dent.is_null() {
                let err = errno_val();
                if err != 0 {
                    return Err(map_errno(err, "readdir"));
                }
                break;
            }
            let name_cstr = unsafe { CStr::from_ptr((*dent).d_name.as_ptr()) };
            let Ok(name_str) = name_cstr.to_str() else {
                continue;
            };
            if name_str == "." || name_str == ".." {
                continue;
            }
            let st = fstatat_fd(dir_fd.as_raw_fd(), name_cstr, libc::AT_SYMLINK_NOFOLLOW)?;
            entries.push(HostDirEntry {
                name: name_str.to_string(),
                stat: st,
            });
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    pub(crate) fn mkdir_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
        mode: u32,
    ) -> FsResult<HostStat> {
        let parent_fd = self.open_dir_rel(parent_rel, expected_parent_id)?;
        let c_name = str_to_cstring(name)?;
        let rc = unsafe { libc::mkdirat(parent_fd.as_raw_fd(), c_name.as_ptr(), mode as libc::mode_t) };
        if rc < 0 {
            return Err(map_errno(errno_val(), name));
        }
        fstatat_fd(parent_fd.as_raw_fd(), &c_name, libc::AT_SYMLINK_NOFOLLOW)
    }

    pub(crate) fn create_file_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
        mode: u32,
    ) -> FsResult<HostStat> {
        let parent_fd = self.open_dir_rel(parent_rel, expected_parent_id)?;
        let fd = Self::openat2_raw(
            parent_fd.as_raw_fd(),
            name,
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW,
            mode,
        )?;
        fstat_fd(fd.as_raw_fd())
    }

    pub(crate) fn symlink_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
        target: &str,
    ) -> FsResult<HostStat> {
        let parent_fd = self.open_dir_rel(parent_rel, expected_parent_id)?;
        let c_name = str_to_cstring(name)?;
        let c_target = str_to_cstring(target)?;
        let rc = unsafe {
            libc::symlinkat(c_target.as_ptr(), parent_fd.as_raw_fd(), c_name.as_ptr())
        };
        if rc < 0 {
            return Err(map_errno(errno_val(), name));
        }
        fstatat_fd(parent_fd.as_raw_fd(), &c_name, libc::AT_SYMLINK_NOFOLLOW)
    }

    pub(crate) fn readlink_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<String> {
        let trimmed = rel_path.trim_matches('/');
        if trimmed.is_empty() || trimmed == "." {
            return Err(FsError::InvalidArgument("not a symlink".into()));
        }
        let last = trimmed.rsplit('/').next().unwrap_or(trimmed);
        if last == "." || last == ".." {
            let _ = Self::openat2_raw(self.root_fd.as_raw_fd(), trimmed, libc::O_PATH, 0)?;
            return Err(FsError::InvalidArgument("not a symlink".into()));
        }
        let (parent_fd, c_leaf) = self.open_parent_for_leaf(trimmed)?;
        let st = fstatat_fd(parent_fd.as_raw_fd(), &c_leaf, libc::AT_SYMLINK_NOFOLLOW)?;
        if let Some(exp) = expected_host_id {
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if st.kind != NodeKind::Symlink {
            return Err(FsError::InvalidArgument("not a symlink".into()));
        }
        let mut buf = vec![0u8; 4096];
        loop {
            let n = unsafe {
                libc::readlinkat(
                    parent_fd.as_raw_fd(),
                    c_leaf.as_ptr(),
                    buf.as_mut_ptr() as *mut libc::c_char,
                    buf.len(),
                )
            };
            if n < 0 {
                return Err(map_errno(errno_val(), trimmed));
            }
            let n = n as usize;
            if n < buf.len() {
                buf.truncate(n);
                return String::from_utf8(buf)
                    .map_err(|_| FsError::InvalidArgument("symlink target is not valid UTF-8".into()));
            }
            buf.resize(buf.len() * 2, 0);
        }
    }

    pub(crate) fn link_at(
        &self,
        existing_rel: &str,
        expected_existing_id: Option<HostFileId>,
        new_parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        new_name: &str,
    ) -> FsResult<HostStat> {
        let (src_parent_fd, c_src_leaf) = self.open_parent_for_leaf(existing_rel)?;
        let src_stat = fstatat_fd(
            src_parent_fd.as_raw_fd(),
            &c_src_leaf,
            libc::AT_SYMLINK_NOFOLLOW,
        )?;
        if let Some(exp) = expected_existing_id {
            if src_stat.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if src_stat.kind == NodeKind::Dir {
            return Err(FsError::PermissionDenied(
                "hardlinking directories is forbidden (EPERM)".into(),
            ));
        }

        let dst_parent_fd = self.open_dir_rel(new_parent_rel, expected_parent_id)?;
        let c_dst_name = str_to_cstring(new_name)?;
        let rc = unsafe {
            libc::linkat(
                src_parent_fd.as_raw_fd(),
                c_src_leaf.as_ptr(),
                dst_parent_fd.as_raw_fd(),
                c_dst_name.as_ptr(),
                0,
            )
        };
        if rc < 0 {
            return Err(map_errno(errno_val(), new_name));
        }
        fstatat_fd(
            dst_parent_fd.as_raw_fd(),
            &c_dst_name,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    }

    pub(crate) fn unlink_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<()> {
        let parent_fd = self.open_dir_rel(parent_rel, expected_parent_id)?;
        let c_name = str_to_cstring(name)?;
        let st = fstatat_fd(parent_fd.as_raw_fd(), &c_name, libc::AT_SYMLINK_NOFOLLOW)?;
        if st.kind == NodeKind::Dir {
            return Err(FsError::IsADirectory);
        }
        let rc = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), c_name.as_ptr(), 0) };
        if rc < 0 {
            return Err(map_errno(errno_val(), name));
        }
        Ok(())
    }

    pub(crate) fn rmdir_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<()> {
        let parent_fd = self.open_dir_rel(parent_rel, expected_parent_id)?;
        let c_name = str_to_cstring(name)?;
        let st = fstatat_fd(parent_fd.as_raw_fd(), &c_name, libc::AT_SYMLINK_NOFOLLOW)?;
        if st.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let rc = unsafe {
            libc::unlinkat(parent_fd.as_raw_fd(), c_name.as_ptr(), libc::AT_REMOVEDIR)
        };
        if rc < 0 {
            return Err(map_errno(errno_val(), name));
        }
        Ok(())
    }

    pub(crate) fn rename_at(
        &self,
        src_parent_rel: &str,
        expected_src_parent_id: Option<HostFileId>,
        src_name: &str,
        dst_parent_rel: &str,
        expected_dst_parent_id: Option<HostFileId>,
        dst_name: &str,
    ) -> FsResult<Option<HostFileId>> {
        let src_parent_fd = self.open_dir_rel(src_parent_rel, expected_src_parent_id)?;
        let dst_parent_fd = self.open_dir_rel(dst_parent_rel, expected_dst_parent_id)?;
        let c_src = str_to_cstring(src_name)?;
        let c_dst = str_to_cstring(dst_name)?;

        let src_stat = fstatat_fd(src_parent_fd.as_raw_fd(), &c_src, libc::AT_SYMLINK_NOFOLLOW)?;
        let existing_dst =
            match fstatat_fd(dst_parent_fd.as_raw_fd(), &c_dst, libc::AT_SYMLINK_NOFOLLOW) {
                Ok(st) => Some(st),
                Err(FsError::NotFound) => None,
                Err(e) => return Err(e),
            };

        if src_stat.kind == NodeKind::Dir {
            // Check rename cycle: walk up from dst_parent_fd via `..` anchored check?
            // Linux kernel renameat2 also enforces EINVAL for cycle, which we map to RenameCycle below.
            if src_stat.host_id == fstat_fd(dst_parent_fd.as_raw_fd())?.host_id {
                return Err(FsError::RenameCycle);
            }
        }

        let rc = unsafe {
            libc::renameat(
                src_parent_fd.as_raw_fd(),
                c_src.as_ptr(),
                dst_parent_fd.as_raw_fd(),
                c_dst.as_ptr(),
            )
        };
        if rc < 0 {
            let errno = errno_val();
            if errno == libc::EINVAL && src_stat.kind == NodeKind::Dir {
                return Err(FsError::RenameCycle);
            }
            return Err(map_errno(errno, dst_name));
        }
        Ok(existing_dst.map(|s| s.host_id))
    }

    pub(crate) fn setattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        attr: SetAttr,
        size: Option<u64>,
    ) -> FsResult<HostStat> {
        let open_flags = if size.is_some() {
            libc::O_RDWR | libc::O_NOFOLLOW
        } else {
            libc::O_RDONLY | libc::O_NONBLOCK | libc::O_NOFOLLOW
        };
        let fd = match Self::openat2_raw(self.root_fd.as_raw_fd(), rel_path, open_flags, 0) {
            Ok(fd) => fd,
            Err(e) => {
                // If chmod/chown/utimens on a directory or write-only file, try O_RDONLY.
                if size.is_none() {
                    return Err(e);
                }
                return Err(e);
            }
        };
        let st = fstat_fd(fd.as_raw_fd())?;
        if let Some(exp) = expected_host_id {
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if let Some(new_sz) = size {
            if st.kind == NodeKind::Dir {
                return Err(FsError::IsADirectory);
            }
            let rc = unsafe { libc::ftruncate(fd.as_raw_fd(), new_sz as libc::off_t) };
            if rc < 0 {
                return Err(map_errno(errno_val(), "ftruncate"));
            }
        }
        if let Some(mode) = attr.mode {
            let rc = unsafe { libc::fchmod(fd.as_raw_fd(), (mode & 0o7777) as libc::mode_t) };
            if rc < 0 {
                return Err(map_errno(errno_val(), "fchmod"));
            }
        }
        if attr.uid.is_some() || attr.gid.is_some() {
            let uid = attr.uid.map(|u| u as libc::uid_t).unwrap_or(u32::MAX as libc::uid_t);
            let gid = attr.gid.map(|g| g as libc::gid_t).unwrap_or(u32::MAX as libc::gid_t);
            let rc = unsafe { libc::fchown(fd.as_raw_fd(), uid, gid) };
            if rc < 0 {
                return Err(map_errno(errno_val(), "fchown"));
            }
        }
        if attr.atime_ns.is_some() || attr.mtime_ns.is_some() {
            let times = [
                ns_to_timespec_or_omit(attr.atime_ns),
                ns_to_timespec_or_omit(attr.mtime_ns),
            ];
            let rc = unsafe { libc::futimens(fd.as_raw_fd(), times.as_ptr()) };
            if rc < 0 {
                return Err(map_errno(errno_val(), "futimens"));
            }
        }
        fstat_fd(fd.as_raw_fd())
    }

    pub(crate) fn open_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        flags: OpenFlags,
        mode: u32,
        follow_symlinks: bool,
    ) -> FsResult<(File, HostStat)> {
        if flags.truncate && !flags.write {
            return Err(FsError::PermissionDenied(
                "truncate requires write open flag".into(),
            ));
        }

        let acc_mode = match (flags.read, flags.write) {
            (true, true) => libc::O_RDWR,
            (false, true) => libc::O_WRONLY,
            (true, false) | (false, false) => libc::O_RDONLY,
        };
        let mut base_flags = acc_mode | libc::O_CLOEXEC;
        if flags.append {
            base_flags |= libc::O_APPEND;
        }
        if !follow_symlinks {
            base_flags |= libc::O_NOFOLLOW;
        }

        let trimmed = rel_path.trim_matches('/');
        let fd = if flags.create && flags.exclusive {
            let (parent_fd, c_leaf) = self.open_parent_for_leaf(trimmed)?;
            let leaf_str = c_leaf.to_str().unwrap_or("");
            Self::openat2_raw(
                parent_fd.as_raw_fd(),
                leaf_str,
                base_flags | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW,
                mode,
            )?
        } else {
            let open_existing_flags = if flags.truncate && flags.write {
                base_flags | libc::O_TRUNC
            } else {
                base_flags
            };
            match Self::openat2_raw(self.root_fd.as_raw_fd(), trimmed, open_existing_flags, 0) {
                Ok(fd) => fd,
                Err(FsError::NotFound) if flags.create => {
                    let (parent_fd, c_leaf) = self.open_parent_for_leaf(trimmed)?;
                    let leaf_str = c_leaf.to_str().unwrap_or("");
                    match Self::openat2_raw(
                        parent_fd.as_raw_fd(),
                        leaf_str,
                        base_flags | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW,
                        mode,
                    ) {
                        Ok(fd) => fd,
                        Err(FsError::AlreadyExists) => {
                            Self::openat2_raw(self.root_fd.as_raw_fd(), trimmed, open_existing_flags, 0)?
                        }
                        Err(e) => return Err(e),
                    }
                }
                Err(e) => return Err(e),
            }
        };

        let st = fstat_fd(fd.as_raw_fd())?;
        if let Some(exp) = expected_host_id {
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if st.kind == NodeKind::Dir && flags.write {
            return Err(FsError::IsADirectory);
        }
        let file = unsafe { File::from_raw_fd(fd.into_raw_fd()) };
        Ok((file, st))
    }

    pub(crate) fn fsync_dir_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<()> {
        let dir_fd = self.open_dir_rel(rel_path, expected_host_id)?;
        let rc = unsafe { libc::fsync(dir_fd.as_raw_fd()) };
        if rc < 0 {
            return Err(map_errno(errno_val(), "fsync_dir"));
        }
        Ok(())
    }

    pub(crate) fn fallocate_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        mode: FallocateMode,
        offset: u64,
        len: u64,
    ) -> FsResult<()> {
        let fd = Self::openat2_raw(
            self.root_fd.as_raw_fd(),
            rel_path,
            libc::O_RDWR | libc::O_NOFOLLOW,
            0,
        )?;
        let st = fstat_fd(fd.as_raw_fd())?;
        if let Some(exp) = expected_host_id {
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if st.kind == NodeKind::Dir {
            return Err(FsError::IsADirectory);
        }
        if len == 0 {
            return Ok(());
        }
        let falloc_mode = match mode {
            FallocateMode::Allocate => 0,
            FallocateMode::KeepSize => libc::FALLOC_FL_KEEP_SIZE,
            FallocateMode::PunchHole => libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
        };
        let rc = unsafe {
            libc::fallocate(
                fd.as_raw_fd(),
                falloc_mode,
                offset as libc::off_t,
                len as libc::off_t,
            )
        };
        if rc < 0 {
            return Err(map_errno(errno_val(), "fallocate"));
        }
        Ok(())
    }

    pub(crate) fn lseek_hole_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        offset: u64,
        whence: SeekWhence,
    ) -> FsResult<u64> {
        let fd = Self::openat2_raw(
            self.root_fd.as_raw_fd(),
            rel_path,
            libc::O_RDONLY | libc::O_NOFOLLOW,
            0,
        )?;
        let st = fstat_fd(fd.as_raw_fd())?;
        if let Some(exp) = expected_host_id {
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if st.kind == NodeKind::Dir {
            return Err(FsError::IsADirectory);
        }
        if offset >= st.size {
            return Err(FsError::InvalidArgument("ENXIO: offset past EOF".into()));
        }
        let raw_whence = match whence {
            SeekWhence::Data => libc::SEEK_DATA,
            SeekWhence::Hole => libc::SEEK_HOLE,
        };
        let res = unsafe { libc::lseek(fd.as_raw_fd(), offset as libc::off_t, raw_whence) };
        if res < 0 {
            return Err(map_errno(errno_val(), "lseek_hole"));
        }
        Ok(res as u64)
    }

    fn open_for_xattr(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<OwnedFd> {
        let fd = Self::openat2_raw(
            self.root_fd.as_raw_fd(),
            rel_path,
            libc::O_RDONLY | libc::O_NONBLOCK,
            0,
        )?;
        if let Some(exp) = expected_host_id {
            let st = fstat_fd(fd.as_raw_fd())?;
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        Ok(fd)
    }

    pub(crate) fn getxattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<Vec<u8>> {
        let fd = self.open_for_xattr(rel_path, expected_host_id)?;
        let c_name = str_to_cstring(name)?;
        let mut buf = vec![0u8; 256];
        loop {
            let sz = unsafe {
                libc::fgetxattr(
                    fd.as_raw_fd(),
                    c_name.as_ptr(),
                    std::ptr::null_mut(),
                    0,
                )
            };
            if sz < 0 {
                return Err(map_errno(errno_val(), name));
            }
            let need = sz as usize;
            if need == 0 {
                return Ok(Vec::new());
            }
            buf.resize(need, 0);
            let got = unsafe {
                libc::fgetxattr(
                    fd.as_raw_fd(),
                    c_name.as_ptr(),
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                )
            };
            if got < 0 {
                let err = errno_val();
                if err == libc::ERANGE {
                    continue;
                }
                return Err(map_errno(err, name));
            }
            buf.truncate(got as usize);
            return Ok(buf);
        }
    }

    pub(crate) fn listxattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<Vec<String>> {
        let fd = self.open_for_xattr(rel_path, expected_host_id)?;
        listxattr_fd(fd.as_raw_fd())
    }

    pub(crate) fn setxattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        name: &str,
        value: &[u8],
        flags: XattrSetFlags,
        limits: XattrLimits,
    ) -> FsResult<()> {
        if name.is_empty() || name.contains('\0') || name.len() > limits.max_key_len {
            return Err(FsError::InvalidArgument(format!(
                "xattr key length {} invalid (max {})",
                name.len(),
                limits.max_key_len
            )));
        }
        if value.len() > limits.max_value_len {
            return Err(FsError::QuotaExceeded(format!(
                "xattr value length {} exceeds limit {}",
                value.len(),
                limits.max_value_len
            )));
        }
        let fd = self.open_for_xattr(rel_path, expected_host_id)?;
        let existing = listxattr_fd(fd.as_raw_fd())?;
        if !existing.iter().any(|k| k == name) && existing.len() >= limits.max_attrs_per_inode {
            return Err(FsError::QuotaExceeded(format!(
                "xattr count limit {} reached for inode",
                limits.max_attrs_per_inode
            )));
        }
        let c_name = str_to_cstring(name)?;
        let raw_flags = match flags {
            XattrSetFlags::Default => 0,
            XattrSetFlags::Create => libc::XATTR_CREATE,
            XattrSetFlags::Replace => libc::XATTR_REPLACE,
        };
        let val_ptr = if value.is_empty() {
            std::ptr::null()
        } else {
            value.as_ptr() as *const libc::c_void
        };
        let rc = unsafe {
            libc::fsetxattr(
                fd.as_raw_fd(),
                c_name.as_ptr(),
                val_ptr,
                value.len(),
                raw_flags,
            )
        };
        if rc < 0 {
            return Err(map_errno(errno_val(), name));
        }
        Ok(())
    }

    pub(crate) fn removexattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<()> {
        let fd = self.open_for_xattr(rel_path, expected_host_id)?;
        let c_name = str_to_cstring(name)?;
        let rc = unsafe { libc::fremovexattr(fd.as_raw_fd(), c_name.as_ptr()) };
        if rc < 0 {
            return Err(map_errno(errno_val(), name));
        }
        Ok(())
    }

    pub(crate) fn read_at_file(
        &self,
        file: &File,
        _io_lock: &parking_lot::Mutex<()>,
        offset: u64,
        buf: &mut [u8],
    ) -> FsResult<usize> {
        let mut read_total = 0usize;
        while read_total < buf.len() {
            match file.read_at(&mut buf[read_total..], offset + read_total as u64) {
                Ok(0) => break,
                Ok(n) => read_total += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(map_io_error(e, "read_at")),
            }
        }
        Ok(read_total)
    }

    pub(crate) fn write_at_file(
        &self,
        file: &File,
        _io_lock: &parking_lot::Mutex<()>,
        offset: u64,
        data: &[u8],
    ) -> FsResult<usize> {
        let mut written = 0usize;
        while written < data.len() {
            match file.write_at(&data[written..], offset + written as u64) {
                Ok(0) => {
                    return Err(FsError::Io("write_at returned 0 bytes".into()));
                }
                Ok(n) => written += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(map_io_error(e, "write_at")),
            }
        }
        Ok(written)
    }
}

fn listxattr_fd(fd: RawFd) -> FsResult<Vec<String>> {
    let mut buf = Vec::new();
    loop {
        let sz = unsafe { libc::flistxattr(fd, std::ptr::null_mut(), 0) };
        if sz < 0 {
            return Err(map_errno(errno_val(), "flistxattr"));
        }
        let need = sz as usize;
        if need == 0 {
            return Ok(Vec::new());
        }
        buf.resize(need, 0);
        let got = unsafe {
            libc::flistxattr(fd, buf.as_mut_ptr() as *mut libc::c_char, buf.len())
        };
        if got < 0 {
            let err = errno_val();
            if err == libc::ERANGE {
                continue;
            }
            return Err(map_errno(err, "flistxattr"));
        }
        buf.truncate(got as usize);
        break;
    }
    let mut names = Vec::new();
    for slice in buf.split(|&b| b == 0) {
        if !slice.is_empty() {
            names.push(String::from_utf8_lossy(slice).into_owned());
        }
    }
    names.sort();
    Ok(names)
}

fn fstat_fd(fd: RawFd) -> FsResult<HostStat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::fstat(fd, &mut st) };
    if rc < 0 {
        return Err(map_errno(errno_val(), "fstat"));
    }
    Ok(stat_to_host(&st))
}

fn fstatat_fd(dirfd: RawFd, name: &CStr, flags: libc::c_int) -> FsResult<HostStat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::fstatat(dirfd, name.as_ptr(), &mut st, flags) };
    if rc < 0 {
        return Err(map_errno(errno_val(), &name.to_string_lossy()));
    }
    Ok(stat_to_host(&st))
}

fn stat_to_host(st: &libc::stat) -> HostStat {
    let fmt = st.st_mode & libc::S_IFMT;
    let kind = match fmt {
        libc::S_IFDIR => NodeKind::Dir,
        libc::S_IFLNK => NodeKind::Symlink,
        _ => NodeKind::File,
    };
    HostStat {
        host_id: HostFileId {
            dev: st.st_dev as u64,
            ino: st.st_ino as u64,
        },
        kind,
        mode: (st.st_mode & 0o7777) as u32,
        uid: st.st_uid as u32,
        gid: st.st_gid as u32,
        size: st.st_size.max(0) as u64,
        nlink: st.st_nlink as u32,
        atime_ns: ts_to_ns(st.st_atime, st.st_atime_nsec),
        mtime_ns: ts_to_ns(st.st_mtime, st.st_mtime_nsec),
        ctime_ns: ts_to_ns(st.st_ctime, st.st_ctime_nsec),
        blocks: st.st_blocks.max(0) as u64,
    }
}

fn ts_to_ns(sec: libc::time_t, nsec: libc::c_long) -> u64 {
    if sec < 0 {
        return 0;
    }
    (sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(nsec.max(0) as u64)
}

fn ns_to_timespec_or_omit(ns: Option<u64>) -> libc::timespec {
    match ns {
        Some(v) => libc::timespec {
            tv_sec: (v / 1_000_000_000) as libc::time_t,
            tv_nsec: (v % 1_000_000_000) as libc::c_long,
        },
        None => libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
    }
}

fn path_to_cstring(p: &Path) -> FsResult<CString> {
    use std::os::unix::ffi::OsStrExt;
    CString::new(p.as_os_str().as_bytes())
        .map_err(|_| FsError::InvalidArgument("path contains interior NUL byte".into()))
}

fn str_to_cstring(s: &str) -> FsResult<CString> {
    CString::new(s.as_bytes())
        .map_err(|_| FsError::InvalidArgument("string contains interior NUL byte".into()))
}

fn errno_val() -> i32 {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

fn set_errno(val: i32) {
    unsafe {
        *libc::__errno_location() = val;
    }
}

fn map_io_error(err: std::io::Error, ctx: &str) -> FsError {
    if let Some(code) = err.raw_os_error() {
        return map_errno(code, ctx);
    }
    FsError::Io(format!("{ctx}: {err}"))
}

fn map_errno(errno: i32, ctx: &str) -> FsError {
    let msg = std::io::Error::from_raw_os_error(errno).to_string();
    match errno {
        libc::ENOENT | libc::ENODATA => FsError::NotFound,
        libc::EEXIST => FsError::AlreadyExists,
        libc::ENOTEMPTY => FsError::NotEmpty,
        libc::ENOTDIR => FsError::NotADirectory,
        libc::EISDIR => FsError::IsADirectory,
        libc::ENOSPC => FsError::NoSpace,
        libc::EDQUOT => FsError::QuotaExceeded(format!("{ctx}: {msg}")),
        libc::EXDEV => FsError::NamespaceEscape(format!(
            "path escapes passthrough root or crosses device ({ctx}: EXDEV)"
        )),
        libc::ELOOP => FsError::NamespaceEscape(format!(
            "magiclink or symlink escape/loop blocked ({ctx}: ELOOP)"
        )),
        libc::EACCES | libc::EPERM => FsError::PermissionDenied(format!("{ctx}: {msg}")),
        libc::EMLINK => FsError::TooManyLinks,
        libc::EAGAIN => FsError::WouldBlock(format!("{ctx}: {msg}")),
        libc::ENOTSUP => FsError::NotSupported,
        libc::ENOSYS => FsError::CapabilityUnsupported(format!("{ctx}: {msg}")),
        libc::EINVAL | libc::ERANGE | libc::E2BIG | libc::ENAMETOOLONG => {
            FsError::InvalidArgument(format!("{ctx}: {msg}"))
        }
        libc::ENXIO => FsError::InvalidArgument(format!("ENXIO: {ctx}: {msg}")),
        _ => FsError::Io(format!("{ctx}: {msg} (errno {errno})")),
    }
}
