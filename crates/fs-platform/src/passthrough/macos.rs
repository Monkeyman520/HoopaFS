#![cfg(target_os = "macos")]

use std::ffi::{CStr, CString};
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::os::unix::fs::FileExt;
use std::path::Path;

use fs_core::{
    ContainmentLevel, ContainmentPolicy, FallocateMode, FsError, FsResult, NodeKind, OpenFlags,
    ProviderCapabilities, SeekWhence, SetAttr, XattrLimits, XattrSetFlags,
};

use super::{HostDirEntry, HostFileId, HostStat, PassthroughConfig};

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
    root_canonical: String,
}

impl OsBackend {
    pub(crate) fn open_root(config: &PassthroughConfig) -> FsResult<(Self, HostStat)> {
        if config.containment_policy == ContainmentPolicy::StrictKernelContainment {
            return Err(FsError::CapabilityUnsupported(
                "StrictKernelContainment requires Linux openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS); macOS provides BestEffortHandleVerified only".into(),
            ));
        }
        let c_root = path_to_cstring(&config.root_path)?;
        let raw = unsafe {
            libc::open(
                c_root.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if raw < 0 {
            return Err(map_errno(errno_val(), "open passthrough root"));
        }
        let root_fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let root_canonical = fcntl_getpath(root_fd.as_raw_fd())?;
        let root_stat = fstat_fd(root_fd.as_raw_fd())?;
        if root_stat.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok((
            Self {
                root_fd,
                root_canonical,
            },
            root_stat,
        ))
    }

    pub(crate) fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            containment_level: ContainmentLevel::BestEffortHandleVerified,
            supports_hardlink: true,
            supports_sparse: false,
            supports_xattr: true,
            supports_advisory_locks: true,
            supports_mmap_under_strict_coherence: false,
            supports_versioning: false,
        }
    }

    fn verify_fd_containment(&self, fd: RawFd) -> FsResult<()> {
        let p = fcntl_getpath(fd)?;
        let root = self.root_canonical.trim_end_matches('/');
        let cand = p.trim_end_matches('/');
        if cand == root || cand.starts_with(&format!("{root}/")) {
            Ok(())
        } else {
            Err(FsError::NamespaceEscape(format!(
                "path {:?} escapes macOS passthrough root",
                p
            )))
        }
    }

    fn open_rel(
        &self,
        rel_path: &str,
        flags: libc::c_int,
        follow_last: bool,
    ) -> FsResult<OwnedFd> {
        let trimmed = rel_path.trim_matches('/');
        if trimmed.is_empty() || trimmed == "." {
            let dup = unsafe { libc::fcntl(self.root_fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
            if dup < 0 {
                return Err(map_errno(errno_val(), "dup root_fd"));
            }
            return Ok(unsafe { OwnedFd::from_raw_fd(dup) });
        }

        let parts: Vec<&str> = trimmed
            .split('/')
            .filter(|c| !c.is_empty() && *c != ".")
            .collect();
        let mut stack: Vec<OwnedFd> = Vec::new();
        let mut cur_fd = self.root_fd.as_raw_fd();

        for (idx, comp) in parts.iter().enumerate() {
            if *comp == ".." {
                if stack.is_empty() {
                    return Err(FsError::NamespaceEscape(format!(
                        "path {:?} escapes passthrough root",
                        rel_path
                    )));
                }
                stack.pop();
                cur_fd = stack
                    .last()
                    .map(|f| f.as_raw_fd())
                    .unwrap_or_else(|| self.root_fd.as_raw_fd());
                continue;
            }
            let is_last = idx + 1 == parts.len();
            let c_comp = str_to_cstring(comp)?;
            let step_flags = if is_last {
                let mut f = flags | libc::O_CLOEXEC;
                if !follow_last {
                    f |= libc::O_NOFOLLOW;
                }
                f
            } else {
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC
            };
            let next_raw = unsafe { libc::openat(cur_fd, c_comp.as_ptr(), step_flags) };
            if next_raw < 0 {
                return Err(map_errno(errno_val(), comp));
            }
            let next_fd = unsafe { OwnedFd::from_raw_fd(next_raw) };
            self.verify_fd_containment(next_fd.as_raw_fd())?;
            stack.push(next_fd);
            cur_fd = stack.last().unwrap().as_raw_fd();
        }

        match stack.pop() {
            Some(fd) => Ok(fd),
            None => {
                let dup = unsafe { libc::fcntl(self.root_fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
                if dup < 0 {
                    return Err(map_errno(errno_val(), "dup root_fd"));
                }
                Ok(unsafe { OwnedFd::from_raw_fd(dup) })
            }
        }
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
                let _ = self.open_rel(trimmed, libc::O_RDONLY, false)?;
            }
            return Err(FsError::InvalidArgument(format!("invalid leaf {:?}", leaf)));
        }
        let parent_fd = self.open_rel(parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        Ok((parent_fd, str_to_cstring(leaf)?))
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
            let fd = self.open_rel(trimmed, libc::O_RDONLY, true)?;
            return fstat_fd(fd.as_raw_fd());
        }
        let last = trimmed.rsplit('/').next().unwrap_or(trimmed);
        if last == "." || last == ".." {
            let fd = self.open_rel(trimmed, libc::O_RDONLY, true)?;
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
        let dir_fd = self.open_rel(rel_path, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_host_id {
            let st = fstat_fd(dir_fd.as_raw_fd())?;
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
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
        let parent_fd = self.open_rel(parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_parent_id {
            if fstat_fd(parent_fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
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
        let parent_fd = self.open_rel(parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_parent_id {
            if fstat_fd(parent_fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        let c_name = str_to_cstring(name)?;
        let raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                c_name.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                mode as libc::c_uint,
            )
        };
        if raw < 0 {
            return Err(map_errno(errno_val(), name));
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        fstat_fd(fd.as_raw_fd())
    }

    pub(crate) fn symlink_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
        target: &str,
    ) -> FsResult<HostStat> {
        let parent_fd = self.open_rel(parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_parent_id {
            if fstat_fd(parent_fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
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
        let (parent_fd, c_leaf) = self.open_parent_for_leaf(rel_path)?;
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
        let n = unsafe {
            libc::readlinkat(
                parent_fd.as_raw_fd(),
                c_leaf.as_ptr(),
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
            )
        };
        if n < 0 {
            return Err(map_errno(errno_val(), rel_path));
        }
        buf.truncate(n as usize);
        String::from_utf8(buf)
            .map_err(|_| FsError::InvalidArgument("symlink target is not valid UTF-8".into()))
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
        let src_st = fstatat_fd(src_parent_fd.as_raw_fd(), &c_src_leaf, libc::AT_SYMLINK_NOFOLLOW)?;
        if let Some(exp) = expected_existing_id {
            if src_st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if src_st.kind == NodeKind::Dir {
            return Err(FsError::PermissionDenied(
                "hardlinking directories is forbidden (EPERM)".into(),
            ));
        }
        let dst_parent_fd = self.open_rel(new_parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_parent_id {
            if fstat_fd(dst_parent_fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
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
        fstatat_fd(dst_parent_fd.as_raw_fd(), &c_dst_name, libc::AT_SYMLINK_NOFOLLOW)
    }

    pub(crate) fn unlink_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<()> {
        let parent_fd = self.open_rel(parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_parent_id {
            if fstat_fd(parent_fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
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
        let parent_fd = self.open_rel(parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_parent_id {
            if fstat_fd(parent_fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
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
        let src_parent_fd = self.open_rel(src_parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_src_parent_id {
            if fstat_fd(src_parent_fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        let dst_parent_fd = self.open_rel(dst_parent_rel, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_dst_parent_id {
            if fstat_fd(dst_parent_fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        let c_src = str_to_cstring(src_name)?;
        let c_dst = str_to_cstring(dst_name)?;
        let src_st = fstatat_fd(src_parent_fd.as_raw_fd(), &c_src, libc::AT_SYMLINK_NOFOLLOW)?;
        let existing_dst =
            match fstatat_fd(dst_parent_fd.as_raw_fd(), &c_dst, libc::AT_SYMLINK_NOFOLLOW) {
                Ok(st) => Some(st.host_id),
                Err(FsError::NotFound) => None,
                Err(e) => return Err(e),
            };
        let rc = unsafe {
            libc::renameat(
                src_parent_fd.as_raw_fd(),
                c_src.as_ptr(),
                dst_parent_fd.as_raw_fd(),
                c_dst.as_ptr(),
            )
        };
        if rc < 0 {
            let err = errno_val();
            if err == libc::EINVAL && src_st.kind == NodeKind::Dir {
                return Err(FsError::RenameCycle);
            }
            return Err(map_errno(err, dst_name));
        }
        Ok(existing_dst)
    }

    pub(crate) fn setattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        attr: SetAttr,
        size: Option<u64>,
    ) -> FsResult<HostStat> {
        let flags = if size.is_some() {
            libc::O_RDWR
        } else {
            libc::O_RDONLY | libc::O_NONBLOCK
        };
        let fd = self.open_rel(rel_path, flags, false)?;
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
            if unsafe { libc::ftruncate(fd.as_raw_fd(), new_sz as libc::off_t) } < 0 {
                return Err(map_errno(errno_val(), "ftruncate"));
            }
        }
        if let Some(mode) = attr.mode {
            if unsafe { libc::fchmod(fd.as_raw_fd(), (mode & 0o7777) as libc::mode_t) } < 0 {
                return Err(map_errno(errno_val(), "fchmod"));
            }
        }
        if attr.uid.is_some() || attr.gid.is_some() {
            let uid = attr.uid.map(|u| u as libc::uid_t).unwrap_or(u32::MAX as libc::uid_t);
            let gid = attr.gid.map(|g| g as libc::gid_t).unwrap_or(u32::MAX as libc::gid_t);
            if unsafe { libc::fchown(fd.as_raw_fd(), uid, gid) } < 0 {
                return Err(map_errno(errno_val(), "fchown"));
            }
        }
        if attr.atime_ns.is_some() || attr.mtime_ns.is_some() {
            let times = [
                ns_to_timespec_or_omit(attr.atime_ns),
                ns_to_timespec_or_omit(attr.mtime_ns),
            ];
            if unsafe { libc::futimens(fd.as_raw_fd(), times.as_ptr()) } < 0 {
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
        let acc = match (flags.read, flags.write) {
            (true, true) => libc::O_RDWR,
            (false, true) => libc::O_WRONLY,
            _ => libc::O_RDONLY,
        };
        let mut base = acc;
        if flags.append {
            base |= libc::O_APPEND;
        }
        let fd = if flags.create && flags.exclusive {
            let (pfd, c_leaf) = self.open_parent_for_leaf(rel_path)?;
            let raw = unsafe {
                libc::openat(
                    pfd.as_raw_fd(),
                    c_leaf.as_ptr(),
                    base | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                    mode as libc::c_uint,
                )
            };
            if raw < 0 {
                return Err(map_errno(errno_val(), rel_path));
            }
            unsafe { OwnedFd::from_raw_fd(raw) }
        } else {
            let open_existing = if flags.truncate && flags.write {
                base | libc::O_TRUNC
            } else {
                base
            };
            match self.open_rel(rel_path, open_existing, follow_symlinks) {
                Ok(fd) => fd,
                Err(FsError::NotFound) if flags.create => {
                    let (pfd, c_leaf) = self.open_parent_for_leaf(rel_path)?;
                    let raw = unsafe {
                        libc::openat(
                            pfd.as_raw_fd(),
                            c_leaf.as_ptr(),
                            base | libc::O_CREAT | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                            mode as libc::c_uint,
                        )
                    };
                    if raw < 0 {
                        return Err(map_errno(errno_val(), rel_path));
                    }
                    unsafe { OwnedFd::from_raw_fd(raw) }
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
        let fd = self.open_rel(rel_path, libc::O_RDONLY | libc::O_DIRECTORY, true)?;
        if let Some(exp) = expected_host_id {
            if fstat_fd(fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if unsafe { libc::fsync(fd.as_raw_fd()) } < 0 {
            return Err(map_errno(errno_val(), "fsync_dir"));
        }
        Ok(())
    }

    pub(crate) fn fallocate_path(
        &self,
        _rel_path: &str,
        _expected_host_id: Option<HostFileId>,
        _mode: FallocateMode,
        _offset: u64,
        _len: u64,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    pub(crate) fn lseek_hole_path(
        &self,
        _rel_path: &str,
        _expected_host_id: Option<HostFileId>,
        _offset: u64,
        _whence: SeekWhence,
    ) -> FsResult<u64> {
        Err(FsError::NotSupported)
    }

    pub(crate) fn getxattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<Vec<u8>> {
        let fd = self.open_rel(rel_path, libc::O_RDONLY | libc::O_NONBLOCK, false)?;
        if let Some(exp) = expected_host_id {
            if fstat_fd(fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        let c_name = str_to_cstring(name)?;
        let sz = unsafe {
            libc::fgetxattr(fd.as_raw_fd(), c_name.as_ptr(), std::ptr::null_mut(), 0, 0, 0)
        };
        if sz < 0 {
            return Err(map_errno(errno_val(), name));
        }
        let mut buf = vec![0u8; sz as usize];
        let got = unsafe {
            libc::fgetxattr(
                fd.as_raw_fd(),
                c_name.as_ptr(),
                buf.as_mut_ptr() as *mut libc::c_void,
                buf.len(),
                0,
                0,
            )
        };
        if got < 0 {
            return Err(map_errno(errno_val(), name));
        }
        buf.truncate(got as usize);
        Ok(buf)
    }

    pub(crate) fn listxattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<Vec<String>> {
        let fd = self.open_rel(rel_path, libc::O_RDONLY | libc::O_NONBLOCK, false)?;
        if let Some(exp) = expected_host_id {
            if fstat_fd(fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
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
            return Err(FsError::InvalidArgument("invalid xattr key".into()));
        }
        if value.len() > limits.max_value_len {
            return Err(FsError::QuotaExceeded("xattr value exceeds limit".into()));
        }
        let fd = self.open_rel(rel_path, libc::O_RDONLY | libc::O_NONBLOCK, false)?;
        if let Some(exp) = expected_host_id {
            if fstat_fd(fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        let existing = listxattr_fd(fd.as_raw_fd())?;
        if !existing.iter().any(|k| k == name) && existing.len() >= limits.max_attrs_per_inode {
            return Err(FsError::QuotaExceeded("xattr count limit reached".into()));
        }
        let c_name = str_to_cstring(name)?;
        let raw_flags = match flags {
            XattrSetFlags::Default => 0,
            XattrSetFlags::Create => libc::XATTR_CREATE,
            XattrSetFlags::Replace => libc::XATTR_REPLACE,
        };
        let ptr = if value.is_empty() {
            std::ptr::null()
        } else {
            value.as_ptr() as *const libc::c_void
        };
        let rc = unsafe {
            libc::fsetxattr(fd.as_raw_fd(), c_name.as_ptr(), ptr, value.len(), 0, raw_flags)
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
        let fd = self.open_rel(rel_path, libc::O_RDONLY | libc::O_NONBLOCK, false)?;
        if let Some(exp) = expected_host_id {
            if fstat_fd(fd.as_raw_fd())?.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        let c_name = str_to_cstring(name)?;
        let rc = unsafe { libc::fremovexattr(fd.as_raw_fd(), c_name.as_ptr(), 0) };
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
        let mut total = 0usize;
        while total < buf.len() {
            match file.read_at(&mut buf[total..], offset + total as u64) {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(map_errno(e.raw_os_error().unwrap_or(0), "read_at")),
            }
        }
        Ok(total)
    }

    pub(crate) fn write_at_file(
        &self,
        file: &File,
        _io_lock: &parking_lot::Mutex<()>,
        offset: u64,
        data: &[u8],
    ) -> FsResult<usize> {
        let mut total = 0usize;
        while total < data.len() {
            match file.write_at(&data[total..], offset + total as u64) {
                Ok(0) => return Err(FsError::Io("write_at returned 0".into())),
                Ok(n) => total += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(map_errno(e.raw_os_error().unwrap_or(0), "write_at")),
            }
        }
        Ok(total)
    }
}

fn listxattr_fd(fd: RawFd) -> FsResult<Vec<String>> {
    let sz = unsafe { libc::flistxattr(fd, std::ptr::null_mut(), 0, 0) };
    if sz < 0 {
        return Err(map_errno(errno_val(), "flistxattr"));
    }
    if sz == 0 {
        return Ok(Vec::new());
    }
    let mut buf = vec![0u8; sz as usize];
    let got = unsafe { libc::flistxattr(fd, buf.as_mut_ptr() as *mut libc::c_char, buf.len(), 0) };
    if got < 0 {
        return Err(map_errno(errno_val(), "flistxattr"));
    }
    buf.truncate(got as usize);
    let mut out = Vec::new();
    for s in buf.split(|&b| b == 0) {
        if !s.is_empty() {
            out.push(String::from_utf8_lossy(s).into_owned());
        }
    }
    out.sort();
    Ok(out)
}

fn fcntl_getpath(fd: RawFd) -> FsResult<String> {
    let mut buf = vec![0u8; libc::PATH_MAX as usize];
    let rc = unsafe { libc::fcntl(fd, libc::F_GETPATH, buf.as_mut_ptr()) };
    if rc < 0 {
        return Err(map_errno(errno_val(), "fcntl(F_GETPATH)"));
    }
    let cstr = unsafe { CStr::from_ptr(buf.as_ptr() as *const libc::c_char) };
    Ok(cstr.to_string_lossy().into_owned())
}

fn fstat_fd(fd: RawFd) -> FsResult<HostStat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut st) } < 0 {
        return Err(map_errno(errno_val(), "fstat"));
    }
    Ok(stat_to_host(&st))
}

fn fstatat_fd(dirfd: RawFd, name: &CStr, flags: libc::c_int) -> FsResult<HostStat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatat(dirfd, name.as_ptr(), &mut st, flags) } < 0 {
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
        .map_err(|_| FsError::InvalidArgument("path contains NUL".into()))
}

fn str_to_cstring(s: &str) -> FsResult<CString> {
    CString::new(s.as_bytes()).map_err(|_| FsError::InvalidArgument("string contains NUL".into()))
}

fn errno_val() -> i32 {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

fn set_errno(val: i32) {
    unsafe {
        *libc::__error() = val;
    }
}

fn map_errno(errno: i32, ctx: &str) -> FsError {
    let msg = std::io::Error::from_raw_os_error(errno).to_string();
    match errno {
        libc::ENOENT | libc::ENOATTR => FsError::NotFound,
        libc::EEXIST => FsError::AlreadyExists,
        libc::ENOTEMPTY => FsError::NotEmpty,
        libc::ENOTDIR => FsError::NotADirectory,
        libc::EISDIR => FsError::IsADirectory,
        libc::ENOSPC => FsError::NoSpace,
        libc::EDQUOT => FsError::QuotaExceeded(format!("{ctx}: {msg}")),
        libc::EXDEV | libc::ELOOP => FsError::NamespaceEscape(format!("{ctx}: {msg}")),
        libc::EACCES | libc::EPERM => FsError::PermissionDenied(format!("{ctx}: {msg}")),
        libc::EMLINK => FsError::TooManyLinks,
        libc::EAGAIN => FsError::WouldBlock(format!("{ctx}: {msg}")),
        libc::ENOTSUP => FsError::NotSupported,
        libc::EINVAL | libc::ERANGE | libc::E2BIG | libc::ENAMETOOLONG => {
            FsError::InvalidArgument(format!("{ctx}: {msg}"))
        }
        _ => FsError::Io(format!("{ctx}: {msg} (errno {errno})")),
    }
}
