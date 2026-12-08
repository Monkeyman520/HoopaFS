#![cfg(target_os = "windows")]

use core::ffi::c_void;
use fs_core::{
    BranchEpoch, BranchId, DesktopMountCapabilities, FilesystemProvider, FsError, FsResult,
    HoopaCore, InvalidationHook, MountDescriptor, MountKind, Session, Workspace, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use windows_sys::Win32::Foundation::{FreeLibrary, HMODULE};
use windows_sys::Win32::System::LibraryLoader::{GetProcAddress, LoadLibraryW};

use super::dispatcher::{
    STATUS_INVALID_PARAMETER, STATUS_NOT_SUPPORTED, STATUS_SUCCESS, STATUS_UNSUCCESSFUL,
    WinFspDispatcher, WinFspError, WinFspFileInfo,
};
use crate::mount::{MountAdapter, MountRequest};

fn to_wide_null(s: &str) -> Vec<u16> {
    OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

unsafe fn wide_ptr_to_string(ptr: *const u16) -> String {
    if ptr.is_null() {
        return String::new();
    }
    let mut len = 0usize;
    unsafe {
        while *ptr.add(len) != 0 {
            len += 1;
        }
        String::from_utf16_lossy(std::slice::from_raw_parts(ptr, len))
    }
}

#[repr(C)]
struct FspFsctlVolumeParams {
    version: u16,
    sector_size: u16,
    sectors_per_allocation_unit: u16,
    max_component_length: u16,
    volume_creation_time: u64,
    volume_serial_number: u32,
    transact_timeout: u32,
    irp_timeout: u32,
    irp_capacity: u32,
    file_info_timeout: u32,
    flags: u32,
    prefix: [u16; 192],
    file_system_name: [u16; 16],
    flags2: u32,
    _reserved: [u32; 7],
}

impl Default for FspFsctlVolumeParams {
    fn default() -> Self {
        unsafe { std::mem::zeroed() }
    }
}

#[repr(C)]
struct FspFsctlVolumeInfo {
    total_size: u64,
    free_size: u64,
    volume_label_length: u16,
    volume_label: [u16; 32],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FspFsctlFileInfo {
    file_attributes: u32,
    reparse_tag: u32,
    allocation_size: u64,
    file_size: u64,
    creation_time: u64,
    last_access_time: u64,
    last_write_time: u64,
    change_time: u64,
    index_number: u64,
    hard_links: u32,
    ea_size: u32,
}

impl From<WinFspFileInfo> for FspFsctlFileInfo {
    fn from(info: WinFspFileInfo) -> Self {
        Self {
            file_attributes: info.file_attributes,
            reparse_tag: info.reparse_tag,
            allocation_size: info.allocation_size,
            file_size: info.file_size,
            creation_time: info.creation_time,
            last_access_time: info.last_access_time,
            last_write_time: info.last_write_time,
            change_time: info.change_time,
            index_number: info.index_number,
            hard_links: info.hard_links,
            ea_size: info.ea_size,
        }
    }
}

#[repr(C)]
struct FspFileSystemHeader {
    version: u16,
    user_context: *mut c_void,
}

#[repr(C)]
struct FspFileSystemInterface {
    get_volume_info: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            volume_info: *mut FspFsctlVolumeInfo,
        ) -> i32,
    >,
    set_volume_label: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            volume_label: *const u16,
            volume_info: *mut FspFsctlVolumeInfo,
        ) -> i32,
    >,
    get_security_by_name: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_name: *const u16,
            pfile_attributes: *mut u32,
            security_descriptor: *mut c_void,
            psecurity_descriptor_size: *mut usize,
        ) -> i32,
    >,
    create: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_name: *const u16,
            create_options: u32,
            granted_access: u32,
            file_attributes: u32,
            security_descriptor: *mut c_void,
            allocation_size: u64,
            pfile_context: *mut *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> i32,
    >,
    open: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_name: *const u16,
            create_options: u32,
            granted_access: u32,
            pfile_context: *mut *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> i32,
    >,
    overwrite: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            file_attributes: u32,
            replace_file_attributes: u8,
            allocation_size: u64,
            file_info: *mut FspFsctlFileInfo,
        ) -> i32,
    >,
    cleanup: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            file_name: *const u16,
            flags: u32,
        ),
    >,
    close: Option<unsafe extern "system" fn(fs: *mut c_void, file_context: *mut c_void)>,
    read: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            buffer: *mut c_void,
            offset: u64,
            length: u32,
            pbytes_transferred: *mut u32,
        ) -> i32,
    >,
    write: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            buffer: *const c_void,
            offset: u64,
            length: u32,
            write_to_end_of_file: u8,
            constrained_io: u8,
            pbytes_transferred: *mut u32,
            file_info: *mut FspFsctlFileInfo,
        ) -> i32,
    >,
    flush: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> i32,
    >,
    get_file_info: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> i32,
    >,
    set_basic_info: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            file_attributes: u32,
            creation_time: u64,
            last_access_time: u64,
            last_write_time: u64,
            change_time: u64,
            file_info: *mut FspFsctlFileInfo,
        ) -> i32,
    >,
    set_file_size: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            new_size: u64,
            set_allocation_size: u8,
            file_info: *mut FspFsctlFileInfo,
        ) -> i32,
    >,
    can_delete: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            file_name: *const u16,
        ) -> i32,
    >,
    rename: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            file_name: *const u16,
            new_file_name: *const u16,
            replace_if_exists: u8,
        ) -> i32,
    >,
    get_security: Option<*const c_void>,
    set_security: Option<*const c_void>,
    read_directory: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            pattern: *const u16,
            marker: *const u16,
            buffer: *mut c_void,
            length: u32,
            pbytes_transferred: *mut u32,
        ) -> i32,
    >,
    resolve_reparse_points: Option<*const c_void>,
    get_reparse_point: Option<*const c_void>,
    set_reparse_point: Option<*const c_void>,
    delete_reparse_point: Option<*const c_void>,
    get_stream_info: Option<*const c_void>,
    get_dir_info_by_name: Option<*const c_void>,
    control: Option<*const c_void>,
    set_delete: Option<
        unsafe extern "system" fn(
            fs: *mut c_void,
            file_context: *mut c_void,
            file_name: *const u16,
            delete_file: u8,
        ) -> i32,
    >,
    create_ex: Option<*const c_void>,
    overwrite_ex: Option<*const c_void>,
    get_ea: Option<*const c_void>,
    set_ea: Option<*const c_void>,
    obsolete0: Option<*const c_void>,
    dispatcher_stopped: Option<*const c_void>,
    _reserved: [*const c_void; 31],
}

type FnFspFileSystemCreate = unsafe extern "system" fn(
    device_path: *const u16,
    volume_params: *const FspFsctlVolumeParams,
    interface: *const FspFileSystemInterface,
    pfile_system: *mut *mut c_void,
) -> i32;
type FnFspFileSystemDelete = unsafe extern "system" fn(file_system: *mut c_void);
type FnFspFileSystemSetMountPoint =
    unsafe extern "system" fn(file_system: *mut c_void, mount_point: *const u16) -> i32;
type FnFspFileSystemRemoveMountPoint = unsafe extern "system" fn(file_system: *mut c_void);
type FnFspFileSystemStartDispatcher =
    unsafe extern "system" fn(file_system: *mut c_void, thread_count: u32) -> i32;
type FnFspFileSystemStopDispatcher = unsafe extern "system" fn(file_system: *mut c_void);

#[repr(C)]
struct FspFsctlDirInfoHeader {
    size: u16,
    file_info: FspFsctlFileInfo,
    padding: [u8; 24],
}

pub struct WinFspLibrary {
    module: HMODULE,
    loaded_path: String,
    fsp_create: FnFspFileSystemCreate,
    fsp_delete: FnFspFileSystemDelete,
    fsp_set_mount_point: FnFspFileSystemSetMountPoint,
    fsp_remove_mount_point: FnFspFileSystemRemoveMountPoint,
    fsp_start_dispatcher: FnFspFileSystemStartDispatcher,
    fsp_stop_dispatcher: FnFspFileSystemStopDispatcher,
}

// WinFsp DLL function pointers are process-wide and thread-safe.
unsafe impl Send for WinFspLibrary {}
unsafe impl Sync for WinFspLibrary {}

impl Drop for WinFspLibrary {
    fn drop(&mut self) {
        if !self.module.is_null() {
            unsafe {
                FreeLibrary(self.module);
            }
        }
    }
}

impl WinFspLibrary {
    pub fn candidate_paths() -> Vec<String> {
        let mut out = vec!["winfsp-x64.dll".to_string()];
        if let Ok(pf86) = std::env::var("ProgramFiles(x86)") {
            out.push(format!("{}\\WinFsp\\bin\\winfsp-x64.dll", pf86));
        }
        if let Ok(pf) = std::env::var("ProgramFiles") {
            out.push(format!("{}\\WinFsp\\bin\\winfsp-x64.dll", pf));
        }
        out
    }

    pub fn load() -> Result<Self, String> {
        let mut last_err = String::from("winfsp-x64.dll not found in DLL search path or WinFsp ProgramFiles directory");
        for candidate in Self::candidate_paths() {
            let wide = to_wide_null(&candidate);
            let module = unsafe { LoadLibraryW(wide.as_ptr()) };
            if module.is_null() {
                continue;
            }
            match unsafe { Self::resolve_symbols(module, candidate) } {
                Ok(lib) => return Ok(lib),
                Err(e) => {
                    unsafe { FreeLibrary(module) };
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    unsafe fn resolve_symbols(module: HMODULE, loaded_path: String) -> Result<Self, String> {
        unsafe fn sym<T>(module: HMODULE, name: &[u8]) -> Result<T, String> {
            let proc = unsafe { GetProcAddress(module, name.as_ptr()) };
            let Some(p) = proc else {
                return Err(format!(
                    "missing WinFsp symbol {}",
                    String::from_utf8_lossy(&name[..name.len().saturating_sub(1)])
                ));
            };
            Ok(unsafe { std::mem::transmute_copy(&p) })
        }

        Ok(Self {
            module,
            loaded_path,
            fsp_create: unsafe { sym(module, b"FspFileSystemCreate\0")? },
            fsp_delete: unsafe { sym(module, b"FspFileSystemDelete\0")? },
            fsp_set_mount_point: unsafe { sym(module, b"FspFileSystemSetMountPoint\0")? },
            fsp_remove_mount_point: unsafe { sym(module, b"FspFileSystemRemoveMountPoint\0")? },
            fsp_start_dispatcher: unsafe { sym(module, b"FspFileSystemStartDispatcher\0")? },
            fsp_stop_dispatcher: unsafe { sym(module, b"FspFileSystemStopDispatcher\0")? },
        })
    }

    pub fn loaded_path(&self) -> &str {
        &self.loaded_path
    }
}

pub fn probe_winfsp() -> DesktopMountCapabilities {
    match WinFspLibrary::load() {
        Ok(lib) => DesktopMountCapabilities {
            kind: MountKind::WinFsp,
            supported: true,
            reason: Some(format!("WinFsp runtime loaded ({})", lib.loaded_path())),
        },
        Err(reason) => DesktopMountCapabilities {
            kind: MountKind::WinFsp,
            supported: false,
            reason: Some(format!("WinFsp unavailable: {} (ENOTSUP)", reason)),
        },
    }
}

unsafe fn dispatcher_from_fs<'a>(fs: *mut c_void) -> Option<&'a WinFspDispatcher> {
    if fs.is_null() {
        return None;
    }
    let hdr = unsafe { &*(fs as *const FspFileSystemHeader) };
    if hdr.user_context.is_null() {
        return None;
    }
    Some(unsafe { &*(hdr.user_context as *const WinFspDispatcher) })
}

unsafe extern "system" fn cb_get_volume_info(
    fs: *mut c_void,
    volume_info: *mut FspFsctlVolumeInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    if volume_info.is_null() {
        return STATUS_INVALID_PARAMETER;
    }
    match disp.get_volume_info() {
        Ok(vi) => unsafe {
            let out = &mut *volume_info;
            out.total_size = vi.total_size;
            out.free_size = vi.free_size;
            let wide: Vec<u16> = OsStr::new(&vi.volume_label).encode_wide().take(32).collect();
            out.volume_label_length = (wide.len() * 2) as u16;
            out.volume_label = [0; 32];
            out.volume_label[..wide.len()].copy_from_slice(&wide);
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_get_security_by_name(
    fs: *mut c_void,
    file_name: *const u16,
    pfile_attributes: *mut u32,
    _security_descriptor: *mut c_void,
    psecurity_descriptor_size: *mut usize,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let name = unsafe { wide_ptr_to_string(file_name) };
    match disp.get_security_by_name(&name) {
        Ok((attrs, _)) => unsafe {
            if !pfile_attributes.is_null() {
                *pfile_attributes = attrs;
            }
            if !psecurity_descriptor_size.is_null() {
                *psecurity_descriptor_size = 0;
            }
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_create(
    fs: *mut c_void,
    file_name: *const u16,
    create_options: u32,
    granted_access: u32,
    file_attributes: u32,
    _security_descriptor: *mut c_void,
    allocation_size: u64,
    pfile_context: *mut *mut c_void,
    file_info: *mut FspFsctlFileInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let name = unsafe { wide_ptr_to_string(file_name) };
    match disp.create(
        &name,
        create_options,
        granted_access,
        file_attributes,
        allocation_size,
    ) {
        Ok((ctx_id, info)) => unsafe {
            if !pfile_context.is_null() {
                *pfile_context = ctx_id as usize as *mut c_void;
            }
            if !file_info.is_null() {
                *file_info = info.into();
            }
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_open(
    fs: *mut c_void,
    file_name: *const u16,
    create_options: u32,
    granted_access: u32,
    pfile_context: *mut *mut c_void,
    file_info: *mut FspFsctlFileInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let name = unsafe { wide_ptr_to_string(file_name) };
    match disp.open(&name, create_options, granted_access) {
        Ok((ctx_id, info)) => unsafe {
            if !pfile_context.is_null() {
                *pfile_context = ctx_id as usize as *mut c_void;
            }
            if !file_info.is_null() {
                *file_info = info.into();
            }
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_overwrite(
    fs: *mut c_void,
    file_context: *mut c_void,
    file_attributes: u32,
    replace_file_attributes: u8,
    allocation_size: u64,
    file_info: *mut FspFsctlFileInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let ctx_id = file_context as usize as u64;
    match disp.overwrite(
        ctx_id,
        file_attributes,
        replace_file_attributes != 0,
        allocation_size,
    ) {
        Ok(info) => unsafe {
            if !file_info.is_null() {
                *file_info = info.into();
            }
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_cleanup(
    fs: *mut c_void,
    file_context: *mut c_void,
    file_name: *const u16,
    flags: u32,
) {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return;
    };
    let ctx_id = file_context as usize as u64;
    let name = if file_name.is_null() {
        None
    } else {
        Some(unsafe { wide_ptr_to_string(file_name) })
    };
    let _ = disp.cleanup(ctx_id, name.as_deref(), flags);
}

unsafe extern "system" fn cb_close(fs: *mut c_void, file_context: *mut c_void) {
    if let Some(disp) = unsafe { dispatcher_from_fs(fs) } {
        let _ = disp.close(file_context as usize as u64);
    }
}

unsafe extern "system" fn cb_read(
    fs: *mut c_void,
    file_context: *mut c_void,
    buffer: *mut c_void,
    offset: u64,
    length: u32,
    pbytes_transferred: *mut u32,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let ctx_id = file_context as usize as u64;
    match disp.read(ctx_id, offset, length as usize) {
        Ok(bytes) => {
            if bytes.is_empty() {
                return super::dispatcher::STATUS_END_OF_FILE;
            }
            let n = bytes.len().min(length as usize);
            unsafe {
                if !buffer.is_null() && n > 0 {
                    std::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer as *mut u8, n);
                }
                if !pbytes_transferred.is_null() {
                    *pbytes_transferred = n as u32;
                }
            }
            STATUS_SUCCESS
        }
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_write(
    fs: *mut c_void,
    file_context: *mut c_void,
    buffer: *const c_void,
    offset: u64,
    length: u32,
    write_to_end_of_file: u8,
    constrained_io: u8,
    pbytes_transferred: *mut u32,
    file_info: *mut FspFsctlFileInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let ctx_id = file_context as usize as u64;
    let slice = if buffer.is_null() || length == 0 {
        &[][..]
    } else {
        unsafe { std::slice::from_raw_parts(buffer as *const u8, length as usize) }
    };
    match disp.write(
        ctx_id,
        offset,
        slice,
        write_to_end_of_file != 0,
        constrained_io != 0,
    ) {
        Ok((written, info)) => unsafe {
            if !pbytes_transferred.is_null() {
                *pbytes_transferred = written as u32;
            }
            if !file_info.is_null() {
                *file_info = info.into();
            }
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_flush(
    fs: *mut c_void,
    file_context: *mut c_void,
    file_info: *mut FspFsctlFileInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let ctx_id = if file_context.is_null() {
        None
    } else {
        Some(file_context as usize as u64)
    };
    match disp.flush(ctx_id) {
        Ok(Some(info)) => unsafe {
            if !file_info.is_null() {
                *file_info = info.into();
            }
            STATUS_SUCCESS
        },
        Ok(None) => STATUS_SUCCESS,
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_get_file_info(
    fs: *mut c_void,
    file_context: *mut c_void,
    file_info: *mut FspFsctlFileInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    match disp.get_file_info(file_context as usize as u64) {
        Ok(info) => unsafe {
            if !file_info.is_null() {
                *file_info = info.into();
            }
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_set_basic_info(
    fs: *mut c_void,
    file_context: *mut c_void,
    file_attributes: u32,
    creation_time: u64,
    last_access_time: u64,
    last_write_time: u64,
    change_time: u64,
    file_info: *mut FspFsctlFileInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    match disp.set_basic_info(
        file_context as usize as u64,
        file_attributes,
        creation_time,
        last_access_time,
        last_write_time,
        change_time,
    ) {
        Ok(info) => unsafe {
            if !file_info.is_null() {
                *file_info = info.into();
            }
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_set_file_size(
    fs: *mut c_void,
    file_context: *mut c_void,
    new_size: u64,
    set_allocation_size: u8,
    file_info: *mut FspFsctlFileInfo,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    match disp.set_file_size(
        file_context as usize as u64,
        new_size,
        set_allocation_size != 0,
    ) {
        Ok(info) => unsafe {
            if !file_info.is_null() {
                *file_info = info.into();
            }
            STATUS_SUCCESS
        },
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_can_delete(
    fs: *mut c_void,
    file_context: *mut c_void,
    file_name: *const u16,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let name = unsafe { wide_ptr_to_string(file_name) };
    match disp.can_delete(file_context as usize as u64, &name) {
        Ok(()) => STATUS_SUCCESS,
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_rename(
    fs: *mut c_void,
    file_context: *mut c_void,
    file_name: *const u16,
    new_file_name: *const u16,
    replace_if_exists: u8,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let src = unsafe { wide_ptr_to_string(file_name) };
    let dst = unsafe { wide_ptr_to_string(new_file_name) };
    match disp.rename(
        file_context as usize as u64,
        &src,
        &dst,
        replace_if_exists != 0,
    ) {
        Ok(()) => STATUS_SUCCESS,
        Err(e) => e.nt_status,
    }
}

unsafe extern "system" fn cb_read_directory(
    fs: *mut c_void,
    file_context: *mut c_void,
    pattern: *const u16,
    marker: *const u16,
    buffer: *mut c_void,
    length: u32,
    pbytes_transferred: *mut u32,
) -> i32 {
    let Some(disp) = (unsafe { dispatcher_from_fs(fs) }) else {
        return STATUS_INVALID_PARAMETER;
    };
    let pat = if pattern.is_null() {
        None
    } else {
        Some(unsafe { wide_ptr_to_string(pattern) })
    };
    let mk = if marker.is_null() {
        None
    } else {
        Some(unsafe { wide_ptr_to_string(marker) })
    };
    match disp.read_directory(
        file_context as usize as u64,
        pat.as_deref(),
        mk.as_deref(),
        0,
    ) {
        Ok(entries) => {
            if buffer.is_null() {
                return STATUS_INVALID_PARAMETER;
            }
            let mut written: usize = 0;
            let hdr_size = std::mem::size_of::<FspFsctlDirInfoHeader>();
            for entry in entries {
                let name_wide: Vec<u16> = OsStr::new(&entry.name).encode_wide().collect();
                let raw_size = hdr_size + name_wide.len() * 2;
                let aligned_size = (raw_size + 7) & !7;
                if written + aligned_size > length as usize {
                    break;
                }
                unsafe {
                    let dst = (buffer as *mut u8).add(written);
                    std::ptr::write_bytes(dst, 0, aligned_size);
                    let hdr = dst as *mut FspFsctlDirInfoHeader;
                    (*hdr).size = raw_size as u16;
                    (*hdr).file_info = entry.info.into();
                    let name_dst = dst.add(hdr_size) as *mut u16;
                    std::ptr::copy_nonoverlapping(name_wide.as_ptr(), name_dst, name_wide.len());
                }
                written += aligned_size;
            }
            unsafe {
                if !pbytes_transferred.is_null() {
                    *pbytes_transferred = written as u32;
                }
            }
            STATUS_SUCCESS
        }
        Err(e) => e.nt_status,
    }
}

struct WinFspRollbackHook {
    branch_id: BranchId,
    dispatcher: Arc<WinFspDispatcher>,
}

impl InvalidationHook for WinFspRollbackHook {
    fn on_branch_rollback(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        if branch_id == self.branch_id {
            self.dispatcher.invalidate_branch(branch_id, new_epoch);
        }
    }
}

/// Active Windows WinFsp mount backed by dynamically loaded `winfsp-x64.dll`.
pub struct WinFspMount {
    mountpoint: PathBuf,
    core: Arc<HoopaCore>,
    dispatcher: Arc<WinFspDispatcher>,
    hook: Arc<dyn InvalidationHook>,
    lib: WinFspLibrary,
    fs_ptr: *mut c_void,
    _interface: Box<FspFileSystemInterface>,
}

unsafe impl Send for WinFspMount {}
unsafe impl Sync for WinFspMount {}

impl WinFspMount {
    pub fn mount(
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        mountpoint: impl Into<PathBuf>,
        volume_label: impl Into<String>,
        read_only: bool,
    ) -> FsResult<Self> {
        let mountpoint = mountpoint.into();
        let lib = WinFspLibrary::load().map_err(|reason| {
            FsError::CapabilityUnsupported(format!(
                "WinFsp runtime unavailable ({}); cannot mount {:?} (ENOTSUP)",
                reason, mountpoint
            ))
        })?;

        let label = volume_label.into();
        let dispatcher = Arc::new(WinFspDispatcher::new(
            Arc::clone(&core),
            provider,
            workspace.clone(),
            session,
            label,
            read_only,
        ));

        let mut params = FspFsctlVolumeParams::default();
        params.sector_size = 4096;
        params.sectors_per_allocation_unit = 1;
        params.max_component_length = 255;
        params.volume_creation_time = super::dispatcher::unix_ns_to_filetime(now_unix_ns());
        params.volume_serial_number = 0x484F_4F50;
        params.file_info_timeout = 0; // StrictCoherence: zero cache TTL
        params.flags = (1 << 0) // CaseSensitiveSearch (or 0 for Win32)
            | (1 << 1) // CasePreservedNames
            | (1 << 2) // UnicodeOnDisk
            | if read_only { 1 << 9 } else { 0 }
            | (1 << 11) // PassQueryDirectoryPattern
            | (1 << 13); // PassQueryDirectoryFileName
        let fs_name: Vec<u16> = OsStr::new("HoopaFS").encode_wide().take(15).collect();
        params.file_system_name[..fs_name.len()].copy_from_slice(&fs_name);

        let interface = Box::new(FspFileSystemInterface {
            get_volume_info: Some(cb_get_volume_info),
            set_volume_label: None,
            get_security_by_name: Some(cb_get_security_by_name),
            create: Some(cb_create),
            open: Some(cb_open),
            overwrite: Some(cb_overwrite),
            cleanup: Some(cb_cleanup),
            close: Some(cb_close),
            read: Some(cb_read),
            write: Some(cb_write),
            flush: Some(cb_flush),
            get_file_info: Some(cb_get_file_info),
            set_basic_info: Some(cb_set_basic_info),
            set_file_size: Some(cb_set_file_size),
            can_delete: Some(cb_can_delete),
            rename: Some(cb_rename),
            get_security: None,
            set_security: None,
            read_directory: Some(cb_read_directory),
            resolve_reparse_points: None,
            get_reparse_point: None,
            set_reparse_point: None,
            delete_reparse_point: None,
            get_stream_info: None,
            get_dir_info_by_name: None,
            control: None,
            set_delete: None,
            create_ex: None,
            overwrite_ex: None,
            get_ea: None,
            set_ea: None,
            obsolete0: None,
            dispatcher_stopped: None,
            _reserved: [std::ptr::null(); 31],
        });

        let device_path = to_wide_null("WinFsp.Disk");
        let mut fs_ptr: *mut c_void = std::ptr::null_mut();
        let status = unsafe {
            (lib.fsp_create)(
                device_path.as_ptr(),
                &params,
                &*interface,
                &mut fs_ptr,
            )
        };
        if status != STATUS_SUCCESS || fs_ptr.is_null() {
            return Err(FsError::Io(format!(
                "FspFileSystemCreate failed with NTSTATUS 0x{:08x}",
                status as u32
            )));
        }

        unsafe {
            let hdr = &mut *(fs_ptr as *mut FspFileSystemHeader);
            hdr.user_context = Arc::as_ptr(&dispatcher) as *mut c_void;
        }

        let mount_wide = to_wide_null(&mountpoint.to_string_lossy());
        let mp_status = unsafe { (lib.fsp_set_mount_point)(fs_ptr, mount_wide.as_ptr()) };
        if mp_status != STATUS_SUCCESS {
            unsafe { (lib.fsp_delete)(fs_ptr) };
            return Err(FsError::Io(format!(
                "FspFileSystemSetMountPoint({:?}) failed with NTSTATUS 0x{:08x}",
                mountpoint, mp_status as u32
            )));
        }

        let start_status = unsafe { (lib.fsp_start_dispatcher)(fs_ptr, 0) };
        if start_status != STATUS_SUCCESS {
            unsafe {
                (lib.fsp_remove_mount_point)(fs_ptr);
                (lib.fsp_delete)(fs_ptr);
            }
            return Err(FsError::Io(format!(
                "FspFileSystemStartDispatcher failed with NTSTATUS 0x{:08x}",
                start_status as u32
            )));
        }

        let hook: Arc<dyn InvalidationHook> = Arc::new(WinFspRollbackHook {
            branch_id: workspace.branch_id,
            dispatcher: Arc::clone(&dispatcher),
        });
        core.ver().register_invalidation_hook(Arc::clone(&hook));

        Ok(Self {
            mountpoint,
            core,
            dispatcher,
            hook,
            lib,
            fs_ptr,
            _interface: interface,
        })
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn dispatcher(&self) -> &Arc<WinFspDispatcher> {
        &self.dispatcher
    }
}

impl Drop for WinFspMount {
    fn drop(&mut self) {
        self.core.ver().unregister_invalidation_hook(&self.hook);
        if !self.fs_ptr.is_null() {
            unsafe {
                (self.lib.fsp_stop_dispatcher)(self.fs_ptr);
                (self.lib.fsp_remove_mount_point)(self.fs_ptr);
                (self.lib.fsp_delete)(self.fs_ptr);
            }
            self.fs_ptr = std::ptr::null_mut();
        }
    }
}

pub struct WinFspAdapter {
    mounts: Mutex<HashMap<String, WinFspMount>>,
    next_id: AtomicU64,
}

impl Default for WinFspAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl WinFspAdapter {
    pub fn new() -> Self {
        Self {
            mounts: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }
}

impl MountAdapter for WinFspAdapter {
    fn kind(&self) -> MountKind {
        MountKind::WinFsp
    }

    fn probe(&self) -> DesktopMountCapabilities {
        probe_winfsp()
    }

    fn mount(
        &self,
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        req: &MountRequest,
    ) -> FsResult<MountDescriptor> {
        if let Some(ref pt) = req.passthrough {
            pt.validate()?;
        }
        let mount_id = req
            .mount_id
            .clone()
            .unwrap_or_else(|| format!("winfsp-{}", self.next_id.fetch_add(1, Ordering::Relaxed)));
        let mnt = WinFspMount::mount(
            core,
            provider,
            workspace.clone(),
            session,
            &req.target,
            &req.volume_label,
            req.read_only,
        )?;
        let epoch = mnt.dispatcher().current_epoch();
        let desc = MountDescriptor {
            mount_id: mount_id.clone(),
            kind: MountKind::WinFsp,
            workspace_id: workspace.id,
            branch_id: workspace.branch_id,
            epoch,
            target: req.target.clone(),
            read_only: req.read_only,
        };
        self.mounts.lock().insert(mount_id, mnt);
        Ok(desc)
    }

    fn unmount(&self, mount_id: &str) -> FsResult<()> {
        self.mounts
            .lock()
            .remove(mount_id)
            .map(|_| ())
            .ok_or(FsError::NotFound)
    }

    fn invalidate_branch(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        let guard = self.mounts.lock();
        for m in guard.values() {
            m.dispatcher().invalidate_branch(branch_id, new_epoch);
        }
    }
}

#[allow(dead_code)]
fn _unused_status_check() -> i32 {
    STATUS_NOT_SUPPORTED + STATUS_UNSUCCESSFUL + std::mem::size_of::<WinFspError>() as i32
}
