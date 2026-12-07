#![cfg(target_os = "windows")]

use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::fs::{FileExt, OpenOptionsExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle, RawHandle};
use std::path::{Path, PathBuf};

use fs_core::{
    ContainmentLevel, ContainmentPolicy, FallocateMode, FsError, FsResult, NodeKind, OpenFlags,
    ProviderCapabilities, SeekWhence, SetAttr, XattrLimits, XattrSetFlags,
};

use super::{HostDirEntry, HostFileId, HostStat, PassthroughConfig};

type HANDLE = *mut core::ffi::c_void;
type BOOL = i32;
type DWORD = u32;

const INVALID_HANDLE_VALUE: HANDLE = -1isize as HANDLE;
const INVALID_FILE_ATTRIBUTES: DWORD = u32::MAX;

const FILE_ATTRIBUTE_READONLY: DWORD = 0x0000_0001;
const FILE_ATTRIBUTE_DIRECTORY: DWORD = 0x0000_0010;
const FILE_ATTRIBUTE_REPARSE_POINT: DWORD = 0x0000_0400;

const IO_REPARSE_TAG_SYMLINK: DWORD = 0xA000_000C;

const FILE_READ_ATTRIBUTES: DWORD = 0x0080;
const FILE_WRITE_ATTRIBUTES: DWORD = 0x0100;
const FILE_LIST_DIRECTORY: DWORD = 0x0001;
const GENERIC_READ: DWORD = 0x8000_0000;
const GENERIC_WRITE: DWORD = 0x4000_0000;

const FILE_SHARE_READ: DWORD = 0x0000_0001;
const FILE_SHARE_WRITE: DWORD = 0x0000_0002;
const FILE_SHARE_DELETE: DWORD = 0x0000_0004;
const FILE_SHARE_ALL: DWORD = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;

const OPEN_EXISTING: DWORD = 3;
const CREATE_NEW: DWORD = 1;

const FILE_FLAG_BACKUP_SEMANTICS: DWORD = 0x0200_0000;
const FILE_FLAG_OPEN_REPARSE_POINT: DWORD = 0x0020_0000;

const MOVEFILE_REPLACE_EXISTING: DWORD = 0x0000_0001;

const FSCTL_SET_SPARSE: DWORD = 0x0009_00C4;
const FSCTL_SET_ZERO_DATA: DWORD = 0x0009_80C8;
const FSCTL_QUERY_ALLOCATED_RANGES: DWORD = 0x0009_40CF;

const FILE_STANDARD_INFO_CLASS: u32 = 1;

const ERROR_FILE_NOT_FOUND: i32 = 2;
const ERROR_PATH_NOT_FOUND: i32 = 3;
const ERROR_ACCESS_DENIED: i32 = 5;
const ERROR_INVALID_HANDLE: i32 = 6;
const ERROR_NOT_SAME_DEVICE: i32 = 17;
const ERROR_SHARING_VIOLATION: i32 = 32;
const ERROR_FILE_EXISTS: i32 = 80;
const ERROR_INVALID_PARAMETER: i32 = 87;
const ERROR_DISK_FULL: i32 = 112;
const ERROR_INSUFFICIENT_BUFFER: i32 = 122;
const ERROR_DIR_NOT_EMPTY: i32 = 145;
const ERROR_ALREADY_EXISTS: i32 = 183;
const ERROR_MORE_DATA: i32 = 234;
const ERROR_DIRECTORY: i32 = 267;
const ERROR_TOO_MANY_LINKS: i32 = 1142;
const ERROR_PRIVILEGE_NOT_HELD: i32 = 1314;

const MAX_SYMLINK_DEPTH: usize = 40;

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FILETIME {
    dw_low_date_time: u32,
    dw_high_date_time: u32,
}

#[repr(C)]
struct BY_HANDLE_FILE_INFORMATION {
    dw_file_attributes: u32,
    ft_creation_time: FILETIME,
    ft_last_access_time: FILETIME,
    ft_last_write_time: FILETIME,
    dw_volume_serial_number: u32,
    n_file_size_high: u32,
    n_file_size_low: u32,
    n_number_of_links: u32,
    n_file_index_high: u32,
    n_file_index_low: u32,
}

#[repr(C)]
struct FILE_STANDARD_INFO {
    allocation_size: i64,
    end_of_file: i64,
    number_of_links: u32,
    delete_pending: u8,
    directory: u8,
}

#[repr(C)]
struct WIN32_FIND_DATAW {
    dw_file_attributes: u32,
    ft_creation_time: FILETIME,
    ft_last_access_time: FILETIME,
    ft_last_write_time: FILETIME,
    n_file_size_high: u32,
    n_file_size_low: u32,
    dw_reserved0: u32,
    dw_reserved1: u32,
    c_file_name: [u16; 260],
    c_alternate_file_name: [u16; 14],
}

#[repr(C)]
struct FILE_ZERO_DATA_INFORMATION {
    file_offset: i64,
    beyond_final_zero: i64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FILE_ALLOCATED_RANGE_BUFFER {
    file_offset: i64,
    length: i64,
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateFileW(
        lp_file_name: *const u16,
        dw_desired_access: DWORD,
        dw_share_mode: DWORD,
        lp_security_attributes: *const core::ffi::c_void,
        dw_creation_disposition: DWORD,
        dw_flags_and_attributes: DWORD,
        h_template_file: HANDLE,
    ) -> HANDLE;
    fn CloseHandle(h_object: HANDLE) -> BOOL;
    fn GetFinalPathNameByHandleW(
        h_file: HANDLE,
        lpsz_file_path: *mut u16,
        cch_file_path: DWORD,
        dw_flags: DWORD,
    ) -> DWORD;
    fn GetFileAttributesW(lp_file_name: *const u16) -> DWORD;
    fn FindFirstFileW(lp_file_name: *const u16, lp_find_file_data: *mut WIN32_FIND_DATAW) -> HANDLE;
    fn FindClose(h_find_file: HANDLE) -> BOOL;
    fn GetFileInformationByHandle(
        h_file: HANDLE,
        lp_file_information: *mut BY_HANDLE_FILE_INFORMATION,
    ) -> BOOL;
    fn GetFileInformationByHandleEx(
        h_file: HANDLE,
        file_information_class: u32,
        lp_file_information: *mut core::ffi::c_void,
        dw_buffer_size: DWORD,
    ) -> BOOL;
    fn CreateHardLinkW(
        lp_file_name: *const u16,
        lp_existing_file_name: *const u16,
        lp_security_attributes: *const core::ffi::c_void,
    ) -> BOOL;
    fn MoveFileExW(
        lp_existing_file_name: *const u16,
        lp_new_file_name: *const u16,
        dw_flags: DWORD,
    ) -> BOOL;
    fn DeviceIoControl(
        h_device: HANDLE,
        dw_io_control_code: DWORD,
        lp_in_buffer: *const core::ffi::c_void,
        n_in_buffer_size: DWORD,
        lp_out_buffer: *mut core::ffi::c_void,
        n_out_buffer_size: DWORD,
        lp_bytes_returned: *mut DWORD,
        lp_overlapped: *mut core::ffi::c_void,
    ) -> BOOL;
    fn SetFileTime(
        h_file: HANDLE,
        lp_creation_time: *const FILETIME,
        lp_last_access_time: *const FILETIME,
        lp_last_write_time: *const FILETIME,
    ) -> BOOL;
    fn SetEndOfFile(h_file: HANDLE) -> BOOL;
    fn SetFilePointerEx(
        h_file: HANDLE,
        li_distance_to_move: i64,
        lp_new_file_pointer: *mut i64,
        dw_move_method: DWORD,
    ) -> BOOL;
}

struct OwnedWinHandle(HANDLE);

unsafe impl Send for OwnedWinHandle {}
unsafe impl Sync for OwnedWinHandle {}

impl OwnedWinHandle {
    fn open(
        path: &Path,
        desired_access: DWORD,
        share_mode: DWORD,
        creation: DWORD,
        flags: DWORD,
    ) -> FsResult<Self> {
        let wide = to_wide_null(path.as_os_str());
        let h = unsafe {
            CreateFileW(
                wide.as_ptr(),
                desired_access,
                share_mode,
                std::ptr::null(),
                creation,
                flags,
                std::ptr::null_mut(),
            )
        };
        if h == INVALID_HANDLE_VALUE || h.is_null() {
            return Err(map_last_win_error(&path.to_string_lossy()));
        }
        Ok(Self(h))
    }

    fn as_raw(&self) -> HANDLE {
        self.0
    }
}

impl Drop for OwnedWinHandle {
    fn drop(&mut self) {
        if self.0 != INVALID_HANDLE_VALUE && !self.0.is_null() {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

pub(crate) struct OsBackend {
    _root_handle: OwnedWinHandle,
    root_final_path: String,
    root_final_lower: String,
}

impl OsBackend {
    pub(crate) fn open_root(config: &PassthroughConfig) -> FsResult<(Self, HostStat)> {
        if config.containment_policy == ContainmentPolicy::StrictKernelContainment {
            return Err(FsError::CapabilityUnsupported(
                "StrictKernelContainment requires Linux openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS); Windows provides BestEffortHandleVerified only".into(),
            ));
        }

        let attrs = get_attributes(&config.root_path)?;
        if (attrs & FILE_ATTRIBUTE_DIRECTORY) == 0 {
            return Err(FsError::NotADirectory);
        }
        let root_handle = OwnedWinHandle::open(
            &config.root_path,
            FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES,
            FILE_SHARE_ALL,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS,
        )?;
        let root_final_path = get_final_path_by_handle(root_handle.as_raw())?;
        let root_final_lower = normalize_win_prefix(&root_final_path);
        let root_stat = stat_handle(root_handle.as_raw(), false)?;
        Ok((
            Self {
                _root_handle: root_handle,
                root_final_path,
                root_final_lower,
            },
            root_stat,
        ))
    }

    pub(crate) fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            containment_level: ContainmentLevel::BestEffortHandleVerified,
            supports_hardlink: true,
            supports_sparse: true,
            supports_xattr: false,
            supports_advisory_locks: true,
            supports_mmap_under_strict_coherence: false,
            supports_versioning: false,
        }
    }

    fn verify_handle_containment(&self, handle: HANDLE) -> FsResult<String> {
        let final_path = get_final_path_by_handle(handle)?;
        if !is_within_root(&final_path, &self.root_final_lower) {
            return Err(FsError::NamespaceEscape(format!(
                "handle path {:?} escapes passthrough root",
                final_path
            )));
        }
        Ok(final_path)
    }

    fn validate_vfs_rel(rel_path: &str) -> FsResult<Vec<String>> {
        if rel_path.contains('\0') {
            return Err(FsError::InvalidArgument("path contains NUL byte".into()));
        }
        if rel_path.starts_with("\\\\") || rel_path.starts_with("//") {
            return Err(FsError::NamespaceEscape(
                "UNC/device path not permitted inside passthrough root".into(),
            ));
        }
        let normalized = rel_path.replace('\\', "/");
        if normalized.contains(':') {
            return Err(FsError::NamespaceEscape(
                "drive letter or stream colon not permitted inside passthrough root".into(),
            ));
        }
        let parts = normalized
            .split('/')
            .filter(|c| !c.is_empty() && *c != ".")
            .map(str::to_string)
            .collect();
        Ok(parts)
    }

    fn resolve_verified(&self, rel_path: &str, follow_last: bool) -> FsResult<PathBuf> {
        let parts = Self::validate_vfs_rel(rel_path)?;
        let mut queue: std::collections::VecDeque<String> = parts.into();
        let mut stack: Vec<String> = Vec::new();
        let mut symlink_depth = 0usize;

        while let Some(comp) = queue.pop_front() {
            if comp.is_empty() || comp == "." {
                continue;
            }
            if comp == ".." {
                if stack.is_empty() {
                    return Err(FsError::NamespaceEscape(format!(
                        "path {:?} escapes passthrough root",
                        rel_path
                    )));
                }
                stack.pop();
                continue;
            }

            stack.push(comp);
            let candidate = self.build_path_from_stack(&stack);
            let attrs = get_attributes(&candidate)?;
            let is_last = queue.is_empty();

            if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                let tag = query_reparse_tag(&candidate)?;
                if tag != IO_REPARSE_TAG_SYMLINK {
                    return Err(FsError::NamespaceEscape(format!(
                        "reparse point / junction blocked at {:?}",
                        candidate
                    )));
                }
                if !is_last || follow_last {
                    symlink_depth += 1;
                    if symlink_depth > MAX_SYMLINK_DEPTH {
                        return Err(FsError::NamespaceEscape(
                            "symlink loop exceeded max depth".into(),
                        ));
                    }
                    let target = std::fs::read_link(&candidate)
                        .map_err(|e| map_io_error(e, "read_link"))?;
                    if target.is_absolute() {
                        return Err(FsError::NamespaceEscape(
                            "absolute symlink target escapes passthrough root".into(),
                        ));
                    }
                    // Also open handle following the symlink to verify canonical path stays in root.
                    let h = OwnedWinHandle::open(
                        &candidate,
                        FILE_READ_ATTRIBUTES,
                        FILE_SHARE_ALL,
                        OPEN_EXISTING,
                        FILE_FLAG_BACKUP_SEMANTICS,
                    )?;
                    let final_path = self.verify_handle_containment(h.as_raw())?;
                    let suffix = strip_root_prefix(&final_path, &self.root_final_path)?;
                    stack = suffix
                        .split('\\')
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                }
            }
        }

        let resolved = self.build_path_from_stack(&stack);
        if !is_within_root(&resolved.to_string_lossy(), &self.root_final_lower) {
            return Err(FsError::NamespaceEscape(
                "resolved path outside passthrough root".into(),
            ));
        }
        Ok(resolved)
    }

    fn resolve_parent_and_leaf(&self, rel_path: &str) -> FsResult<(PathBuf, String)> {
        let parts = Self::validate_vfs_rel(rel_path)?;
        if parts.is_empty() {
            return Err(FsError::InvalidArgument("root has no parent".into()));
        }
        let leaf = parts.last().unwrap().clone();
        if leaf == "." || leaf == ".." {
            if leaf == ".." {
                let _ = self.resolve_verified(rel_path, false)?;
            }
            return Err(FsError::InvalidArgument(format!("invalid leaf {:?}", leaf)));
        }
        let parent_rel = parts[..parts.len() - 1].join("/");
        let parent_path = self.resolve_verified(&parent_rel, true)?;
        let p_attrs = get_attributes(&parent_path)?;
        if (p_attrs & FILE_ATTRIBUTE_DIRECTORY) == 0 {
            return Err(FsError::NotADirectory);
        }
        Ok((parent_path, leaf))
    }

    fn build_path_from_stack(&self, stack: &[String]) -> PathBuf {
        let mut p = PathBuf::from(&self.root_final_path);
        for seg in stack {
            p.push(seg);
        }
        p
    }

    fn open_verified_handle(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        desired_access: DWORD,
        follow_symlinks: bool,
    ) -> FsResult<(OwnedWinHandle, PathBuf, HostStat)> {
        let path = self.resolve_verified(rel_path, follow_symlinks)?;
        let attrs = get_attributes(&path)?;
        let is_reparse = (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        let mut open_flags = FILE_FLAG_BACKUP_SEMANTICS;
        if !follow_symlinks {
            open_flags |= FILE_FLAG_OPEN_REPARSE_POINT;
        }
        let handle = OwnedWinHandle::open(&path, desired_access, FILE_SHARE_ALL, OPEN_EXISTING, open_flags)?;
        if follow_symlinks || !is_reparse {
            let _ = self.verify_handle_containment(handle.as_raw())?;
        }
        let st = stat_handle(handle.as_raw(), is_reparse && !follow_symlinks)?;
        if let Some(exp) = expected_host_id {
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        Ok((handle, path, st))
    }

    pub(crate) fn stat_root(&self) -> FsResult<HostStat> {
        let h = OwnedWinHandle::open(
            Path::new(&self.root_final_path),
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_ALL,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS,
        )?;
        stat_handle(h.as_raw(), false)
    }

    pub(crate) fn stat_file(&self, file: &File) -> FsResult<HostStat> {
        stat_handle(file.as_raw_handle() as HANDLE, false)
    }

    pub(crate) fn stat_path(&self, rel_path: &str, follow_symlinks: bool) -> FsResult<HostStat> {
        let (_h, _p, st) =
            self.open_verified_handle(rel_path, None, FILE_READ_ATTRIBUTES, follow_symlinks)?;
        Ok(st)
    }

    pub(crate) fn readdir_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<Vec<HostDirEntry>> {
        let (_h, dir_path, dir_st) =
            self.open_verified_handle(rel_path, expected_host_id, FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES, true)?;
        if dir_st.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let mut entries = Vec::new();
        for item in std::fs::read_dir(&dir_path).map_err(|e| map_io_error(e, "read_dir"))? {
            let item = item.map_err(|e| map_io_error(e, "read_dir entry"))?;
            let name = item.file_name().to_string_lossy().into_owned();
            let child_path = item.path();
            let attrs = match get_attributes(&child_path) {
                Ok(a) => a,
                Err(_) => continue,
            };
            let is_reparse = (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
            let mut flags = FILE_FLAG_BACKUP_SEMANTICS;
            if is_reparse {
                flags |= FILE_FLAG_OPEN_REPARSE_POINT;
            }
            let Ok(ch) = OwnedWinHandle::open(&child_path, FILE_READ_ATTRIBUTES, FILE_SHARE_ALL, OPEN_EXISTING, flags) else {
                continue;
            };
            if let Ok(st) = stat_handle(ch.as_raw(), is_reparse) {
                entries.push(HostDirEntry { name, stat: st });
            }
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    pub(crate) fn mkdir_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
        _mode: u32,
    ) -> FsResult<HostStat> {
        let (_h, parent_path, pst) =
            self.open_verified_handle(parent_rel, expected_parent_id, FILE_READ_ATTRIBUTES, true)?;
        if pst.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let child = parent_path.join(name);
        std::fs::create_dir(&child).map_err(|e| map_io_error(e, name))?;
        let ch = OwnedWinHandle::open(
            &child,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_ALL,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS,
        )?;
        let _ = self.verify_handle_containment(ch.as_raw())?;
        stat_handle(ch.as_raw(), false)
    }

    pub(crate) fn create_file_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
        _mode: u32,
    ) -> FsResult<HostStat> {
        let (_h, parent_path, pst) =
            self.open_verified_handle(parent_rel, expected_parent_id, FILE_READ_ATTRIBUTES, true)?;
        if pst.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let child = parent_path.join(name);
        let h = OwnedWinHandle::open(
            &child,
            GENERIC_READ | GENERIC_WRITE | FILE_READ_ATTRIBUTES,
            FILE_SHARE_ALL,
            CREATE_NEW,
            0,
        )?;
        let _ = self.verify_handle_containment(h.as_raw())?;
        stat_handle(h.as_raw(), false)
    }

    pub(crate) fn symlink_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
        target: &str,
    ) -> FsResult<HostStat> {
        let (_h, parent_path, pst) =
            self.open_verified_handle(parent_rel, expected_parent_id, FILE_READ_ATTRIBUTES, true)?;
        if pst.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let link_path = parent_path.join(name);
        let is_dir_target = if !Path::new(target).is_absolute() {
            let candidate = parent_path.join(target);
            get_attributes(&candidate)
                .map(|a| (a & FILE_ATTRIBUTE_DIRECTORY) != 0)
                .unwrap_or(false)
        } else {
            false
        };
        let res = if is_dir_target {
            std::os::windows::fs::symlink_dir(target, &link_path)
        } else {
            std::os::windows::fs::symlink_file(target, &link_path)
        };
        res.map_err(|e| map_io_error(e, name))?;
        let ch = OwnedWinHandle::open(
            &link_path,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_ALL,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
        )?;
        stat_handle(ch.as_raw(), true)
    }

    pub(crate) fn readlink_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<String> {
        let (_h, path, st) =
            self.open_verified_handle(rel_path, expected_host_id, FILE_READ_ATTRIBUTES, false)?;
        if st.kind != NodeKind::Symlink {
            return Err(FsError::InvalidArgument("not a symlink".into()));
        }
        let target = std::fs::read_link(&path).map_err(|e| map_io_error(e, "read_link"))?;
        Ok(target.to_string_lossy().replace('\\', "/"))
    }

    pub(crate) fn link_at(
        &self,
        existing_rel: &str,
        expected_existing_id: Option<HostFileId>,
        new_parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        new_name: &str,
    ) -> FsResult<HostStat> {
        let (_sh, existing_path, src_st) = self.open_verified_handle(
            existing_rel,
            expected_existing_id,
            FILE_READ_ATTRIBUTES,
            false,
        )?;
        if src_st.kind == NodeKind::Dir {
            return Err(FsError::PermissionDenied(
                "hardlinking directories is forbidden (EPERM)".into(),
            ));
        }
        let (_ph, dst_parent_path, pst) =
            self.open_verified_handle(new_parent_rel, expected_parent_id, FILE_READ_ATTRIBUTES, true)?;
        if pst.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let dst_path = dst_parent_path.join(new_name);
        let dst_w = to_wide_null(dst_path.as_os_str());
        let src_w = to_wide_null(existing_path.as_os_str());
        let ok = unsafe { CreateHardLinkW(dst_w.as_ptr(), src_w.as_ptr(), std::ptr::null()) };
        if ok == 0 {
            return Err(map_last_win_error(new_name));
        }
        let ch = OwnedWinHandle::open(
            &dst_path,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_ALL,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
        )?;
        stat_handle(ch.as_raw(), src_st.kind == NodeKind::Symlink)
    }

    pub(crate) fn unlink_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<()> {
        let (_h, parent_path, pst) =
            self.open_verified_handle(parent_rel, expected_parent_id, FILE_READ_ATTRIBUTES, true)?;
        if pst.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let target = parent_path.join(name);
        let attrs = get_attributes(&target)?;
        if (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 && (attrs & FILE_ATTRIBUTE_REPARSE_POINT) == 0 {
            return Err(FsError::IsADirectory);
        }
        if (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 && (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            std::fs::remove_dir(&target).map_err(|e| map_io_error(e, name))?;
        } else {
            std::fs::remove_file(&target).map_err(|e| map_io_error(e, name))?;
        }
        Ok(())
    }

    pub(crate) fn rmdir_at(
        &self,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<()> {
        let (_h, parent_path, pst) =
            self.open_verified_handle(parent_rel, expected_parent_id, FILE_READ_ATTRIBUTES, true)?;
        if pst.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let target = parent_path.join(name);
        let attrs = get_attributes(&target)?;
        if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 || (attrs & FILE_ATTRIBUTE_DIRECTORY) == 0 {
            return Err(FsError::NotADirectory);
        }
        std::fs::remove_dir(&target).map_err(|e| map_io_error(e, name))?;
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
        let (_sh, src_parent_path, spst) = self.open_verified_handle(
            src_parent_rel,
            expected_src_parent_id,
            FILE_READ_ATTRIBUTES,
            true,
        )?;
        if spst.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let (_dh, dst_parent_path, dpst) = self.open_verified_handle(
            dst_parent_rel,
            expected_dst_parent_id,
            FILE_READ_ATTRIBUTES,
            true,
        )?;
        if dpst.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }

        let src_path = src_parent_path.join(src_name);
        let dst_path = dst_parent_path.join(dst_name);

        let src_attrs = get_attributes(&src_path)?;
        let src_is_dir =
            (src_attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 && (src_attrs & FILE_ATTRIBUTE_REPARSE_POINT) == 0;
        let src_h = OwnedWinHandle::open(
            &src_path,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_ALL,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
        )?;
        let src_st = stat_handle(src_h.as_raw(), (src_attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0)?;

        if src_is_dir {
            let src_final = normalize_win_prefix(&get_final_path_by_handle(src_h.as_raw())?);
            let dst_parent_final = normalize_win_prefix(&dst_parent_path.to_string_lossy());
            if dst_parent_final == src_final
                || dst_parent_final.starts_with(&format!("{src_final}\\"))
            {
                return Err(FsError::RenameCycle);
            }
        }
        drop(src_h);

        let overwritten = match get_attributes(&dst_path) {
            Ok(dst_attrs) => {
                let dst_is_dir = (dst_attrs & FILE_ATTRIBUTE_DIRECTORY) != 0
                    && (dst_attrs & FILE_ATTRIBUTE_REPARSE_POINT) == 0;
                if src_is_dir && !dst_is_dir {
                    return Err(FsError::NotADirectory);
                }
                if !src_is_dir && dst_is_dir {
                    return Err(FsError::IsADirectory);
                }
                let dh = OwnedWinHandle::open(
                    &dst_path,
                    FILE_READ_ATTRIBUTES,
                    FILE_SHARE_ALL,
                    OPEN_EXISTING,
                    FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                )?;
                let dst_st = stat_handle(dh.as_raw(), (dst_attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0)?;
                if dst_st.host_id == src_st.host_id {
                    return Ok(None);
                }
                if dst_is_dir {
                    let empty = std::fs::read_dir(&dst_path)
                        .map_err(|e| map_io_error(e, dst_name))?
                        .next()
                        .is_none();
                    if !empty {
                        return Err(FsError::NotEmpty);
                    }
                    // Windows MoveFileExW fails replacing an existing directory even when empty; remove it first.
                    std::fs::remove_dir(&dst_path).map_err(|e| map_io_error(e, dst_name))?;
                }
                Some(dst_st.host_id)
            }
            Err(FsError::NotFound) => None,
            Err(e) => return Err(e),
        };

        let src_w = to_wide_null(src_path.as_os_str());
        let dst_w = to_wide_null(dst_path.as_os_str());
        let ok = unsafe { MoveFileExW(src_w.as_ptr(), dst_w.as_ptr(), MOVEFILE_REPLACE_EXISTING) };
        if ok == 0 {
            return Err(map_last_win_error(dst_name));
        }
        Ok(overwritten)
    }

    pub(crate) fn setattr_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        attr: SetAttr,
        size: Option<u64>,
    ) -> FsResult<HostStat> {
        let mut access = FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES;
        if size.is_some() {
            access |= GENERIC_WRITE;
        }
        let (h, path, st) = self.open_verified_handle(rel_path, expected_host_id, access, false)?;
        if let Some(new_sz) = size {
            if st.kind == NodeKind::Dir {
                return Err(FsError::IsADirectory);
            }
            let mut new_pos: i64 = 0;
            let ok = unsafe { SetFilePointerEx(h.as_raw(), new_sz as i64, &mut new_pos, 0) };
            if ok == 0 {
                return Err(map_last_win_error("SetFilePointerEx"));
            }
            let ok2 = unsafe { SetEndOfFile(h.as_raw()) };
            if ok2 == 0 {
                return Err(map_last_win_error("SetEndOfFile"));
            }
        }
        if let Some(mode) = attr.mode {
            let mut perms = std::fs::metadata(&path)
                .map_err(|e| map_io_error(e, "metadata"))?
                .permissions();
            perms.set_readonly((mode & 0o222) == 0);
            std::fs::set_permissions(&path, perms)
                .map_err(|e| map_io_error(e, "set_permissions"))?;
        }
        if attr.atime_ns.is_some() || attr.mtime_ns.is_some() {
            let at = attr.atime_ns.map(ns_to_filetime);
            let mt = attr.mtime_ns.map(ns_to_filetime);
            let ok = unsafe {
                SetFileTime(
                    h.as_raw(),
                    std::ptr::null(),
                    at.as_ref().map(|x| x as *const FILETIME).unwrap_or(std::ptr::null()),
                    mt.as_ref().map(|x| x as *const FILETIME).unwrap_or(std::ptr::null()),
                )
            };
            if ok == 0 {
                return Err(map_last_win_error("SetFileTime"));
            }
        }
        stat_handle(h.as_raw(), st.kind == NodeKind::Symlink)
    }

    pub(crate) fn open_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        flags: OpenFlags,
        _mode: u32,
        follow_symlinks: bool,
    ) -> FsResult<(File, HostStat)> {
        if flags.truncate && !flags.write {
            return Err(FsError::PermissionDenied(
                "truncate requires write open flag".into(),
            ));
        }

        let parts = Self::validate_vfs_rel(rel_path)?;
        let resolved_path = if parts.is_empty() {
            PathBuf::from(&self.root_final_path)
        } else if flags.create {
            match self.resolve_verified(rel_path, follow_symlinks) {
                Ok(p) => {
                    if flags.exclusive {
                        return Err(FsError::AlreadyExists);
                    }
                    p
                }
                Err(FsError::NotFound) => {
                    let (parent_path, leaf) = self.resolve_parent_and_leaf(rel_path)?;
                    parent_path.join(leaf)
                }
                Err(e) => return Err(e),
            }
        } else {
            self.resolve_verified(rel_path, follow_symlinks)?
        };

        let existing_attrs = get_attributes(&resolved_path).ok();
        let is_dir = existing_attrs
            .map(|a| (a & FILE_ATTRIBUTE_DIRECTORY) != 0 && (a & FILE_ATTRIBUTE_REPARSE_POINT) == 0)
            .unwrap_or(false);
        if is_dir && flags.write {
            return Err(FsError::IsADirectory);
        }

        if is_dir {
            let h = OwnedWinHandle::open(
                &resolved_path,
                FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES,
                FILE_SHARE_ALL,
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS,
            )?;
            let _ = self.verify_handle_containment(h.as_raw())?;
            let st = stat_handle(h.as_raw(), false)?;
            if let Some(exp) = expected_host_id {
                if st.host_id != exp {
                    return Err(FsError::StaleEpoch);
                }
            }
            let raw = h.0;
            core::mem::forget(h);
            let file = unsafe { File::from_raw_handle(raw as RawHandle) };
            return Ok((file, st));
        }

        let mut opts = OpenOptions::new();
        opts.read(flags.read || !flags.write);
        opts.write(flags.write);
        if flags.create && flags.exclusive {
            opts.create_new(true);
        } else if flags.create {
            opts.create(true);
        }
        // Defer truncation until AFTER verify_handle_containment(raw) succeeds so a
        // concurrent symlink-swap TOCTOU race can never truncate an external target.
        opts.share_mode(FILE_SHARE_ALL);
        if !follow_symlinks {
            opts.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        }

        let file = opts
            .open(&resolved_path)
            .map_err(|e| map_io_error(e, rel_path))?;
        let raw = file.as_raw_handle() as HANDLE;
        let _ = self.verify_handle_containment(raw)?;
        let mut st = stat_handle(raw, false)?;
        if let Some(exp) = expected_host_id {
            if st.host_id != exp {
                return Err(FsError::StaleEpoch);
            }
        }
        if flags.truncate && flags.write {
            file.set_len(0).map_err(|e| map_io_error(e, rel_path))?;
            st = stat_handle(raw, false)?;
        }
        Ok((file, st))
    }

    pub(crate) fn fsync_dir_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
    ) -> FsResult<()> {
        let (_h, _p, st) =
            self.open_verified_handle(rel_path, expected_host_id, FILE_READ_ATTRIBUTES, true)?;
        if st.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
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
        let (h, path, st) = self.open_verified_handle(
            rel_path,
            expected_host_id,
            GENERIC_READ | GENERIC_WRITE | FILE_READ_ATTRIBUTES,
            false,
        )?;
        if st.kind == NodeKind::Dir {
            return Err(FsError::IsADirectory);
        }
        if len == 0 {
            return Ok(());
        }
        let end = offset.saturating_add(len);
        match mode {
            FallocateMode::Allocate => {
                if end > st.size {
                    let mut new_pos = 0i64;
                    if unsafe { SetFilePointerEx(h.as_raw(), end as i64, &mut new_pos, 0) } == 0 {
                        return Err(map_last_win_error("SetFilePointerEx"));
                    }
                    if unsafe { SetEndOfFile(h.as_raw()) } == 0 {
                        return Err(map_last_win_error("SetEndOfFile"));
                    }
                }
                Ok(())
            }
            FallocateMode::KeepSize => Ok(()),
            FallocateMode::PunchHole => {
                let mut bytes_ret = 0u32;
                let sparse_ok = unsafe {
                    DeviceIoControl(
                        h.as_raw(),
                        FSCTL_SET_SPARSE,
                        std::ptr::null(),
                        0,
                        std::ptr::null_mut(),
                        0,
                        &mut bytes_ret,
                        std::ptr::null_mut(),
                    )
                };
                if sparse_ok != 0 {
                    let zero_info = FILE_ZERO_DATA_INFORMATION {
                        file_offset: offset as i64,
                        beyond_final_zero: end as i64,
                    };
                    let zero_ok = unsafe {
                        DeviceIoControl(
                            h.as_raw(),
                            FSCTL_SET_ZERO_DATA,
                            &zero_info as *const FILE_ZERO_DATA_INFORMATION as *const _,
                            std::mem::size_of::<FILE_ZERO_DATA_INFORMATION>() as DWORD,
                            std::ptr::null_mut(),
                            0,
                            &mut bytes_ret,
                            std::ptr::null_mut(),
                        )
                    };
                    if zero_ok != 0 {
                        return Ok(());
                    }
                }
                // Fallback if FSCTL sparse zeroing is unsupported on volume: zero-fill within EOF.
                drop(h);
                if offset < st.size {
                    let clip_end = end.min(st.size);
                    let to_zero = (clip_end - offset) as usize;
                    let file = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .share_mode(FILE_SHARE_ALL)
                        .open(&path)
                        .map_err(|e| map_io_error(e, "open for zero fill"))?;
                    let zeros = vec![0u8; to_zero.min(64 * 1024)];
                    let mut cur = offset;
                    let mut rem = to_zero;
                    while rem > 0 {
                        let chunk = rem.min(zeros.len());
                        let n = file
                            .seek_write(&zeros[..chunk], cur)
                            .map_err(|e| map_io_error(e, "zero fill"))?;
                        cur += n as u64;
                        rem -= n;
                    }
                }
                Ok(())
            }
        }
    }

    pub(crate) fn lseek_hole_path(
        &self,
        rel_path: &str,
        expected_host_id: Option<HostFileId>,
        offset: u64,
        whence: SeekWhence,
    ) -> FsResult<u64> {
        let (h, _p, st) = self.open_verified_handle(
            rel_path,
            expected_host_id,
            GENERIC_READ | FILE_READ_ATTRIBUTES,
            false,
        )?;
        if st.kind == NodeKind::Dir {
            return Err(FsError::IsADirectory);
        }
        if offset >= st.size {
            return Err(FsError::InvalidArgument("ENXIO: offset past EOF".into()));
        }

        let query = FILE_ALLOCATED_RANGE_BUFFER {
            file_offset: offset as i64,
            length: (st.size - offset) as i64,
        };
        let mut ranges = vec![FILE_ALLOCATED_RANGE_BUFFER::default(); 64];
        loop {
            let mut bytes_ret = 0u32;
            let ok = unsafe {
                DeviceIoControl(
                    h.as_raw(),
                    FSCTL_QUERY_ALLOCATED_RANGES,
                    &query as *const FILE_ALLOCATED_RANGE_BUFFER as *const _,
                    std::mem::size_of::<FILE_ALLOCATED_RANGE_BUFFER>() as DWORD,
                    ranges.as_mut_ptr() as *mut _,
                    (ranges.len() * std::mem::size_of::<FILE_ALLOCATED_RANGE_BUFFER>()) as DWORD,
                    &mut bytes_ret,
                    std::ptr::null_mut(),
                )
            };
            let count = (bytes_ret as usize) / std::mem::size_of::<FILE_ALLOCATED_RANGE_BUFFER>();
            if ok != 0 {
                ranges.truncate(count);
                break;
            }
            let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            if err == ERROR_MORE_DATA {
                ranges.resize(ranges.len() * 2, FILE_ALLOCATED_RANGE_BUFFER::default());
                continue;
            }
            // Fallback when volume doesn't support FSCTL_QUERY_ALLOCATED_RANGES: treat entire file as data.
            return match whence {
                SeekWhence::Data => Ok(offset),
                SeekWhence::Hole => Ok(st.size),
            };
        }

        match whence {
            SeekWhence::Data => {
                if let Some(first) = ranges.first() {
                    let s = first.file_offset.max(0) as u64;
                    Ok(offset.max(s))
                } else {
                    Err(FsError::InvalidArgument(
                        "ENXIO: no data at or after offset".into(),
                    ))
                }
            }
            SeekWhence::Hole => {
                let mut cur = offset;
                for r in &ranges {
                    let rs = r.file_offset.max(0) as u64;
                    let re = rs.saturating_add(r.length.max(0) as u64);
                    if rs > cur {
                        return Ok(cur);
                    }
                    cur = cur.max(re);
                }
                Ok(cur.min(st.size))
            }
        }
    }

    pub(crate) fn getxattr_path(
        &self,
        _rel_path: &str,
        _expected_host_id: Option<HostFileId>,
        _name: &str,
    ) -> FsResult<Vec<u8>> {
        Err(FsError::NotSupported)
    }

    pub(crate) fn setxattr_path(
        &self,
        _rel_path: &str,
        _expected_host_id: Option<HostFileId>,
        _name: &str,
        _value: &[u8],
        _flags: XattrSetFlags,
        _limits: XattrLimits,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    pub(crate) fn listxattr_path(
        &self,
        _rel_path: &str,
        _expected_host_id: Option<HostFileId>,
    ) -> FsResult<Vec<String>> {
        Err(FsError::NotSupported)
    }

    pub(crate) fn removexattr_path(
        &self,
        _rel_path: &str,
        _expected_host_id: Option<HostFileId>,
        _name: &str,
    ) -> FsResult<()> {
        Err(FsError::NotSupported)
    }

    pub(crate) fn read_at_file(
        &self,
        file: &File,
        io_lock: &parking_lot::Mutex<()>,
        offset: u64,
        buf: &mut [u8],
    ) -> FsResult<usize> {
        let _g = io_lock.lock();
        let mut read_total = 0usize;
        while read_total < buf.len() {
            match file.seek_read(&mut buf[read_total..], offset + read_total as u64) {
                Ok(0) => break,
                Ok(n) => read_total += n,
                Err(e) => return Err(map_io_error(e, "seek_read")),
            }
        }
        Ok(read_total)
    }

    pub(crate) fn write_at_file(
        &self,
        file: &File,
        io_lock: &parking_lot::Mutex<()>,
        offset: u64,
        data: &[u8],
    ) -> FsResult<usize> {
        let _g = io_lock.lock();
        let mut written = 0usize;
        while written < data.len() {
            match file.seek_write(&data[written..], offset + written as u64) {
                Ok(0) => return Err(FsError::Io("seek_write returned 0 bytes".into())),
                Ok(n) => written += n,
                Err(e) => return Err(map_io_error(e, "seek_write")),
            }
        }
        Ok(written)
    }
}

fn to_wide_null(s: &OsStr) -> Vec<u16> {
    let mut v: Vec<u16> = s.encode_wide().collect();
    v.push(0);
    v
}

fn get_attributes(path: &Path) -> FsResult<DWORD> {
    let w = to_wide_null(path.as_os_str());
    let attrs = unsafe { GetFileAttributesW(w.as_ptr()) };
    if attrs == INVALID_FILE_ATTRIBUTES {
        return Err(map_last_win_error(&path.to_string_lossy()));
    }
    Ok(attrs)
}

fn query_reparse_tag(path: &Path) -> FsResult<DWORD> {
    let w = to_wide_null(path.as_os_str());
    let mut data: WIN32_FIND_DATAW = unsafe { core::mem::zeroed() };
    let h = unsafe { FindFirstFileW(w.as_ptr(), &mut data) };
    if h == INVALID_HANDLE_VALUE || h.is_null() {
        return Err(map_last_win_error(&path.to_string_lossy()));
    }
    unsafe {
        FindClose(h);
    }
    Ok(data.dw_reserved0)
}

fn get_final_path_by_handle(handle: HANDLE) -> FsResult<String> {
    let mut buf = vec![0u16; 512];
    loop {
        let len = unsafe { GetFinalPathNameByHandleW(handle, buf.as_mut_ptr(), buf.len() as DWORD, 0) };
        if len == 0 {
            return Err(map_last_win_error("GetFinalPathNameByHandleW"));
        }
        let len = len as usize;
        if len < buf.len() {
            let os = std::ffi::OsString::from_wide(&buf[..len]);
            return Ok(os.to_string_lossy().into_owned());
        }
        buf.resize(len + 1, 0);
    }
}

fn stat_handle(handle: HANDLE, is_symlink: bool) -> FsResult<HostStat> {
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { core::mem::zeroed() };
    let ok = unsafe { GetFileInformationByHandle(handle, &mut info) };
    if ok == 0 {
        return Err(map_last_win_error("GetFileInformationByHandle"));
    }
    let mut std_info: FILE_STANDARD_INFO = unsafe { core::mem::zeroed() };
    let std_ok = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FILE_STANDARD_INFO_CLASS,
            &mut std_info as *mut FILE_STANDARD_INFO as *mut _,
            std::mem::size_of::<FILE_STANDARD_INFO>() as DWORD,
        )
    };

    let kind = if is_symlink {
        NodeKind::Symlink
    } else if (info.dw_file_attributes & FILE_ATTRIBUTE_DIRECTORY) != 0 {
        NodeKind::Dir
    } else {
        NodeKind::File
    };
    let size = ((info.n_file_size_high as u64) << 32) | (info.n_file_size_low as u64);
    let blocks = if std_ok != 0 && std_info.allocation_size >= 0 {
        (std_info.allocation_size as u64).div_ceil(512)
    } else {
        size.div_ceil(512)
    };
    let mode = match kind {
        NodeKind::Dir => 0o755,
        NodeKind::Symlink => 0o777,
        NodeKind::File => {
            if (info.dw_file_attributes & FILE_ATTRIBUTE_READONLY) != 0 {
                0o444
            } else {
                0o644
            }
        }
    };
    let ino = ((info.n_file_index_high as u64) << 32) | (info.n_file_index_low as u64);
    Ok(HostStat {
        host_id: HostFileId {
            dev: info.dw_volume_serial_number as u64,
            ino,
        },
        kind,
        mode,
        uid: 0,
        gid: 0,
        size,
        nlink: info.n_number_of_links.max(1),
        atime_ns: filetime_to_ns(info.ft_last_access_time),
        mtime_ns: filetime_to_ns(info.ft_last_write_time),
        ctime_ns: filetime_to_ns(info.ft_creation_time),
        blocks,
    })
}

fn filetime_to_ns(ft: FILETIME) -> u64 {
    const WINDOWS_TICK_TO_UNIX_EPOCH: u64 = 116_444_736_000_000_000;
    let ticks = ((ft.dw_high_date_time as u64) << 32) | (ft.dw_low_date_time as u64);
    ticks.saturating_sub(WINDOWS_TICK_TO_UNIX_EPOCH).saturating_mul(100)
}

fn ns_to_filetime(ns: u64) -> FILETIME {
    const WINDOWS_TICK_TO_UNIX_EPOCH: u64 = 116_444_736_000_000_000;
    let ticks = (ns / 100).saturating_add(WINDOWS_TICK_TO_UNIX_EPOCH);
    FILETIME {
        dw_low_date_time: (ticks & 0xFFFF_FFFF) as u32,
        dw_high_date_time: (ticks >> 32) as u32,
    }
}

fn normalize_win_prefix(p: &str) -> String {
    p.trim_end_matches('\\').to_lowercase()
}

fn is_within_root(candidate: &str, root_lower: &str) -> bool {
    let c_lower = normalize_win_prefix(candidate);
    c_lower == root_lower || c_lower.starts_with(&format!("{root_lower}\\"))
}

fn strip_root_prefix<'a>(final_path: &'a str, root_path: &str) -> FsResult<&'a str> {
    let root_trim = root_path.trim_end_matches('\\');
    let fp_trim = final_path.trim_end_matches('\\');
    if fp_trim.len() < root_trim.len() {
        return Err(FsError::NamespaceEscape("path outside root".into()));
    }
    if fp_trim.eq_ignore_ascii_case(root_trim) {
        return Ok("");
    }
    let root_lower = normalize_win_prefix(root_trim);
    let fp_lower = normalize_win_prefix(fp_trim);
    if !fp_lower.starts_with(&format!("{root_lower}\\")) {
        return Err(FsError::NamespaceEscape("path outside root".into()));
    }
    Ok(&fp_trim[root_trim.len() + 1..])
}

fn map_last_win_error(ctx: &str) -> FsError {
    map_io_error(std::io::Error::last_os_error(), ctx)
}

fn map_io_error(err: std::io::Error, ctx: &str) -> FsError {
    match err.raw_os_error() {
        Some(ERROR_FILE_NOT_FOUND | ERROR_PATH_NOT_FOUND) => FsError::NotFound,
        Some(ERROR_ALREADY_EXISTS | ERROR_FILE_EXISTS) => FsError::AlreadyExists,
        Some(ERROR_DIR_NOT_EMPTY) => FsError::NotEmpty,
        Some(ERROR_DIRECTORY) => FsError::NotADirectory,
        Some(ERROR_ACCESS_DENIED | ERROR_PRIVILEGE_NOT_HELD) => {
            FsError::PermissionDenied(format!("{ctx}: {err}"))
        }
        Some(ERROR_DISK_FULL) => FsError::NoSpace,
        Some(ERROR_TOO_MANY_LINKS) => FsError::TooManyLinks,
        Some(ERROR_NOT_SAME_DEVICE) => {
            FsError::InvalidArgument(format!("{ctx}: cross-device link/rename not allowed"))
        }
        Some(ERROR_INVALID_PARAMETER | ERROR_INVALID_HANDLE | ERROR_INSUFFICIENT_BUFFER) => {
            FsError::InvalidArgument(format!("{ctx}: {err}"))
        }
        Some(ERROR_SHARING_VIOLATION) => FsError::Io(format!("{ctx}: {err}")),
        _ => FsError::Io(format!("{ctx}: {err}")),
    }
}
