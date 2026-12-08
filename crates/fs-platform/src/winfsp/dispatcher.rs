use fs_core::{
    BranchEpoch, BranchId, FileStat, FilesystemProvider, FsError, FsResult, HandleId, HoopaCore,
    InodeId, NodeKind, OpenFlags, ReaddirCookie, Session, SetAttr, Workspace, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub const STATUS_SUCCESS: i32 = 0x0000_0000u32 as i32;
pub const STATUS_UNSUCCESSFUL: i32 = 0xC000_0001u32 as i32;
pub const STATUS_INVALID_HANDLE: i32 = 0xC000_0008u32 as i32;
pub const STATUS_INVALID_PARAMETER: i32 = 0xC000_000Du32 as i32;
pub const STATUS_END_OF_FILE: i32 = 0xC000_0011u32 as i32;
pub const STATUS_ACCESS_DENIED: i32 = 0xC000_0022u32 as i32;
pub const STATUS_OBJECT_NAME_NOT_FOUND: i32 = 0xC000_0034u32 as i32;
pub const STATUS_OBJECT_NAME_COLLISION: i32 = 0xC000_0035u32 as i32;
pub const STATUS_OBJECT_PATH_NOT_FOUND: i32 = 0xC000_003Au32 as i32;
pub const STATUS_DISK_FULL: i32 = 0xC000_007Fu32 as i32;
pub const STATUS_FILE_INVALID: i32 = 0xC000_0098u32 as i32;
pub const STATUS_MEDIA_WRITE_PROTECTED: i32 = 0xC000_00A2u32 as i32;
pub const STATUS_FILE_IS_A_DIRECTORY: i32 = 0xC000_00BAu32 as i32;
pub const STATUS_NOT_SUPPORTED: i32 = 0xC000_00BBu32 as i32;
pub const STATUS_DIRECTORY_NOT_EMPTY: i32 = 0xC000_0101u32 as i32;
pub const STATUS_NOT_A_DIRECTORY: i32 = 0xC000_0103u32 as i32;
pub const STATUS_CANNOT_DELETE: i32 = 0xC000_0121u32 as i32;

pub const FILE_ATTRIBUTE_READONLY: u32 = 0x0000_0001;
pub const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0000_0010;
pub const FILE_ATTRIBUTE_ARCHIVE: u32 = 0x0000_0020;
pub const FILE_ATTRIBUTE_NORMAL: u32 = 0x0000_0080;
pub const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;

pub const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
pub const FILE_NON_DIRECTORY_FILE: u32 = 0x0000_0040;
pub const FILE_DELETE_ON_CLOSE: u32 = 0x0000_1000;

pub const FILE_READ_DATA: u32 = 0x0000_0001;
pub const FILE_WRITE_DATA: u32 = 0x0000_0002;
pub const FILE_APPEND_DATA: u32 = 0x0000_0004;
pub const GENERIC_WRITE: u32 = 0x4000_0000;
pub const GENERIC_ALL: u32 = 0x1000_0000;

pub const FSP_CLEANUP_DELETE: u32 = 0x01;
pub const FSP_CLEANUP_SET_ALLOCATION_SIZE: u32 = 0x02;
pub const FSP_CLEANUP_SET_ARCHIVE_BIT: u32 = 0x10;
pub const FSP_CLEANUP_SET_LAST_ACCESS_TIME: u32 = 0x20;
pub const FSP_CLEANUP_SET_LAST_WRITE_TIME: u32 = 0x40;
pub const FSP_CLEANUP_SET_CHANGE_TIME: u32 = 0x80;

const WINDOWS_EPOCH_DIFF_100NS: u64 = 116_444_736_000_000_000;

pub fn unix_ns_to_filetime(ns: u64) -> u64 {
    WINDOWS_EPOCH_DIFF_100NS.saturating_add(ns / 100)
}

pub fn filetime_to_unix_ns(ft: u64) -> u64 {
    ft.saturating_sub(WINDOWS_EPOCH_DIFF_100NS).saturating_mul(100)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinFspError {
    pub fs_error: FsError,
    pub nt_status: i32,
}

impl WinFspError {
    pub fn new(fs_error: FsError, nt_status: i32) -> Self {
        Self {
            fs_error,
            nt_status,
        }
    }
}

impl From<FsError> for WinFspError {
    fn from(fs_error: FsError) -> Self {
        let nt_status = fs_err_to_ntstatus(&fs_error);
        Self {
            fs_error,
            nt_status,
        }
    }
}

pub fn fs_err_to_ntstatus(err: &FsError) -> i32 {
    match err {
        FsError::StaleEpoch => STATUS_FILE_INVALID,
        FsError::NotFound => STATUS_OBJECT_NAME_NOT_FOUND,
        FsError::AlreadyExists => STATUS_OBJECT_NAME_COLLISION,
        FsError::NotEmpty => STATUS_DIRECTORY_NOT_EMPTY,
        FsError::NotADirectory => STATUS_NOT_A_DIRECTORY,
        FsError::IsADirectory => STATUS_FILE_IS_A_DIRECTORY,
        FsError::NoSpace | FsError::QuotaExceeded(_) => STATUS_DISK_FULL,
        FsError::PermissionDenied(_)
        | FsError::NamespaceEscape(_)
        | FsError::CapabilityUnsupported(_) => STATUS_ACCESS_DENIED,
        FsError::NotSupported => STATUS_NOT_SUPPORTED,
        FsError::InvalidArgument(_)
        | FsError::PortabilityViolation(_)
        | FsError::RenameCycle => STATUS_INVALID_PARAMETER,
        _ => STATUS_UNSUCCESSFUL,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinFspVolumeInfo {
    pub total_size: u64,
    pub free_size: u64,
    pub volume_label: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WinFspFileInfo {
    pub file_attributes: u32,
    pub reparse_tag: u32,
    pub allocation_size: u64,
    pub file_size: u64,
    pub creation_time: u64,
    pub last_access_time: u64,
    pub last_write_time: u64,
    pub change_time: u64,
    pub index_number: u64,
    pub hard_links: u32,
    pub ea_size: u32,
}

impl WinFspFileInfo {
    pub fn from_stat(st: &FileStat, read_only_fs: bool) -> Self {
        let mut attrs = match st.kind {
            NodeKind::Dir => FILE_ATTRIBUTE_DIRECTORY,
            NodeKind::File => FILE_ATTRIBUTE_ARCHIVE,
            NodeKind::Symlink => FILE_ATTRIBUTE_REPARSE_POINT,
        };
        if read_only_fs || (st.mode & 0o222) == 0 {
            attrs |= FILE_ATTRIBUTE_READONLY;
        }
        let alloc = if st.kind == NodeKind::Dir {
            0
        } else {
            let raw = st.blocks.saturating_mul(512).max(st.size);
            raw.div_ceil(4096).saturating_mul(4096)
        };
        let ctime = unix_ns_to_filetime(st.ctime_ns);
        let atime = unix_ns_to_filetime(st.atime_ns);
        let mtime = unix_ns_to_filetime(st.mtime_ns);
        Self {
            file_attributes: attrs,
            reparse_tag: 0,
            allocation_size: alloc,
            file_size: if st.kind == NodeKind::Dir { 0 } else { st.size },
            creation_time: ctime,
            last_access_time: atime,
            last_write_time: mtime,
            change_time: ctime,
            index_number: st.id.0,
            hard_links: st.nlink.max(1),
            ea_size: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinFspDirEntry {
    pub name: String,
    pub info: WinFspFileInfo,
}

#[derive(Debug)]
struct WinFspContext {
    inode_id: InodeId,
    is_dir: bool,
    path: String,
    handle_id: Option<HandleId>,
    opened_epoch: BranchEpoch,
    delete_on_close: bool,
    writable: bool,
}

/// Cross-platform WinFsp filesystem dispatcher bridging Windows file operations
/// directly onto `FilesystemProvider` / `HandleFastPath` with `BranchEpoch` `ESTALE` tracking.
pub struct WinFspDispatcher {
    core: Arc<HoopaCore>,
    provider: Arc<dyn FilesystemProvider>,
    ws: Workspace,
    sess: Session,
    volume_label: String,
    read_only: bool,
    current_epoch: AtomicU64,
    next_ctx: AtomicU64,
    contexts: Mutex<HashMap<u64, WinFspContext>>,
    invalidation_count: AtomicU64,
}

impl WinFspDispatcher {
    pub fn new(
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        ws: Workspace,
        sess: Session,
        volume_label: impl Into<String>,
        read_only: bool,
    ) -> Self {
        let epoch = core
            .meta()
            .get_branch(ws.branch_id)
            .ok()
            .flatten()
            .map(|b| b.epoch.0)
            .unwrap_or(1);
        Self {
            core,
            provider,
            ws,
            sess,
            volume_label: volume_label.into(),
            read_only,
            current_epoch: AtomicU64::new(epoch),
            next_ctx: AtomicU64::new(1),
            contexts: Mutex::new(HashMap::new()),
            invalidation_count: AtomicU64::new(0),
        }
    }

    pub fn workspace(&self) -> &Workspace {
        &self.ws
    }

    pub fn session(&self) -> &Session {
        &self.sess
    }

    pub fn current_epoch(&self) -> BranchEpoch {
        BranchEpoch(self.current_epoch.load(Ordering::Acquire))
    }

    pub fn invalidation_count(&self) -> u64 {
        self.invalidation_count.load(Ordering::Relaxed)
    }

    /// Notifies the dispatcher that a branch rolled back to `new_epoch`.
    /// Existing open contexts retain their `opened_epoch` and fail with `StaleEpoch` (`STATUS_FILE_INVALID`),
    /// while subsequent new opens resolve against the updated branch epoch.
    pub fn invalidate_branch(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        if branch_id == self.ws.branch_id {
            self.current_epoch.store(new_epoch.0, Ordering::Release);
            self.invalidation_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn live_branch_epoch(&self) -> Result<BranchEpoch, WinFspError> {
        let b = self
            .core
            .meta()
            .get_branch(self.ws.branch_id)?
            .ok_or_else(|| WinFspError::from(FsError::NotFound))?;
        Ok(b.epoch)
    }

    fn verify_context_epoch(&self, opened_epoch: BranchEpoch) -> Result<(), WinFspError> {
        let live = self.live_branch_epoch()?;
        if live != opened_epoch {
            return Err(WinFspError::from(FsError::StaleEpoch));
        }
        Ok(())
    }

    pub fn normalize_winfsp_path(raw: &str) -> FsResult<String> {
        if raw.contains('\0') {
            return Err(FsError::InvalidArgument("path contains NUL byte".into()));
        }
        let replaced = raw.replace('\\', "/");
        let trimmed = replaced.trim_matches('/');
        if trimmed.is_empty() {
            return Ok("/".to_string());
        }
        let mut parts = Vec::new();
        for seg in trimmed.split('/') {
            if seg.is_empty() || seg == "." {
                continue;
            }
            if seg == ".." {
                return Err(FsError::NamespaceEscape(format!(
                    "parent traversal '..' rejected in WinFsp path {:?}",
                    raw
                )));
            }
            parts.push(seg);
        }
        if parts.is_empty() {
            Ok("/".to_string())
        } else {
            Ok(format!("/{}", parts.join("/")))
        }
    }

    fn is_write_access(granted_access: u32) -> bool {
        (granted_access & (FILE_WRITE_DATA | FILE_APPEND_DATA | GENERIC_WRITE | GENERIC_ALL)) != 0
    }

    pub fn get_volume_info(&self) -> Result<WinFspVolumeInfo, WinFspError> {
        let stats = self.core.blob().capacity_stats();
        Ok(WinFspVolumeInfo {
            total_size: stats.total_capacity_bytes,
            free_size: stats.user_available_bytes(),
            volume_label: self.volume_label.clone(),
        })
    }

    pub fn get_security_by_name(&self, file_name: &str) -> Result<(u32, u64), WinFspError> {
        let path = Self::normalize_winfsp_path(file_name)?;
        let st = self.provider.lstat(&self.ws, &self.sess, &path)?;
        let info = WinFspFileInfo::from_stat(&st, self.read_only);
        Ok((info.file_attributes, st.id.0))
    }

    pub fn open(
        &self,
        file_name: &str,
        create_options: u32,
        granted_access: u32,
    ) -> Result<(u64, WinFspFileInfo), WinFspError> {
        let path = Self::normalize_winfsp_path(file_name)?;
        let want_write = Self::is_write_access(granted_access);
        if self.read_only && want_write {
            return Err(WinFspError::new(
                FsError::PermissionDenied("filesystem mounted read-only".into()),
                STATUS_MEDIA_WRITE_PROTECTED,
            ));
        }
        let st = self.provider.lstat(&self.ws, &self.sess, &path)?;
        let is_dir = st.kind == NodeKind::Dir;
        if (create_options & FILE_DIRECTORY_FILE) != 0 && !is_dir {
            return Err(WinFspError::from(FsError::NotADirectory));
        }
        if (create_options & FILE_NON_DIRECTORY_FILE) != 0 && is_dir {
            return Err(WinFspError::from(FsError::IsADirectory));
        }

        let live_epoch = self.live_branch_epoch()?;
        let handle_id = if !is_dir && st.kind == NodeKind::File {
            let flags = OpenFlags {
                read: true,
                write: want_write,
                create: false,
                exclusive: false,
                truncate: false,
                append: (granted_access & FILE_APPEND_DATA) != 0 && (granted_access & FILE_WRITE_DATA) == 0,
            };
            let h = self
                .provider
                .open_inode(&self.ws, &self.sess, st.id, flags, now_unix_ns())?;
            Some(h.id)
        } else {
            None
        };

        let ctx_id = self.next_ctx.fetch_add(1, Ordering::Relaxed);
        self.contexts.lock().insert(
            ctx_id,
            WinFspContext {
                inode_id: st.id,
                is_dir,
                path,
                handle_id,
                opened_epoch: live_epoch,
                delete_on_close: (create_options & FILE_DELETE_ON_CLOSE) != 0,
                writable: want_write,
            },
        );
        Ok((ctx_id, WinFspFileInfo::from_stat(&st, self.read_only)))
    }

    pub fn create(
        &self,
        file_name: &str,
        create_options: u32,
        granted_access: u32,
        file_attributes: u32,
        _allocation_size: u64,
    ) -> Result<(u64, WinFspFileInfo), WinFspError> {
        if self.read_only {
            return Err(WinFspError::new(
                FsError::PermissionDenied("filesystem mounted read-only".into()),
                STATUS_MEDIA_WRITE_PROTECTED,
            ));
        }
        let path = Self::normalize_winfsp_path(file_name)?;
        let is_dir = (create_options & FILE_DIRECTORY_FILE) != 0
            || (file_attributes & FILE_ATTRIBUTE_DIRECTORY) != 0;
        let now = now_unix_ns();
        let mode = if (file_attributes & FILE_ATTRIBUTE_READONLY) != 0 {
            if is_dir { 0o555 } else { 0o444 }
        } else if is_dir {
            0o755
        } else {
            0o644
        };

        let ino = if is_dir {
            self.provider.mkdir(&self.ws, &self.sess, &path, mode, now)?
        } else {
            self.provider
                .create_file(&self.ws, &self.sess, &path, mode, now)?
        };
        let live_epoch = self.live_branch_epoch()?;
        let st = self.provider.stat_inode(&self.ws, &self.sess, ino)?;
        let want_write = !is_dir && (Self::is_write_access(granted_access) || !self.read_only);
        let handle_id = if !is_dir {
            let flags = OpenFlags {
                read: true,
                write: want_write,
                create: false,
                exclusive: false,
                truncate: false,
                append: false,
            };
            Some(
                self.provider
                    .open_inode(&self.ws, &self.sess, ino, flags, now)?
                    .id,
            )
        } else {
            None
        };

        let ctx_id = self.next_ctx.fetch_add(1, Ordering::Relaxed);
        self.contexts.lock().insert(
            ctx_id,
            WinFspContext {
                inode_id: ino,
                is_dir,
                path,
                handle_id,
                opened_epoch: live_epoch,
                delete_on_close: (create_options & FILE_DELETE_ON_CLOSE) != 0,
                writable: want_write,
            },
        );
        Ok((ctx_id, WinFspFileInfo::from_stat(&st, self.read_only)))
    }

    pub fn overwrite(
        &self,
        ctx_id: u64,
        file_attributes: u32,
        replace_file_attributes: bool,
        _allocation_size: u64,
    ) -> Result<WinFspFileInfo, WinFspError> {
        if self.read_only {
            return Err(WinFspError::new(
                FsError::PermissionDenied("filesystem mounted read-only".into()),
                STATUS_MEDIA_WRITE_PROTECTED,
            ));
        }
        let (ino, opened_epoch, is_dir) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.inode_id, ctx.opened_epoch, ctx.is_dir)
        };
        self.verify_context_epoch(opened_epoch)?;
        if is_dir {
            return Err(WinFspError::from(FsError::IsADirectory));
        }
        let now = now_unix_ns();
        let attr = if replace_file_attributes && file_attributes != 0 {
            let mode = if (file_attributes & FILE_ATTRIBUTE_READONLY) != 0 {
                Some(0o444)
            } else {
                Some(0o644)
            };
            SetAttr {
                mode,
                mtime_ns: Some(now),
                ..Default::default()
            }
        } else {
            SetAttr {
                mtime_ns: Some(now),
                ..Default::default()
            }
        };
        let st = self
            .provider
            .setattr_inode(&self.ws, &self.sess, ino, attr, Some(0), now)?;
        Ok(WinFspFileInfo::from_stat(&st, self.read_only))
    }

    pub fn cleanup(
        &self,
        ctx_id: u64,
        file_name: Option<&str>,
        flags: u32,
    ) -> Result<(), WinFspError> {
        let (ino, is_dir, path, handle_id, opened_epoch, delete_on_close) = {
            let mut guard = self.contexts.lock();
            let ctx = guard
                .get_mut(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            let do_delete = (flags & FSP_CLEANUP_DELETE) != 0 || ctx.delete_on_close;
            let hid = if do_delete { ctx.handle_id.take() } else { ctx.handle_id };
            (
                ctx.inode_id,
                ctx.is_dir,
                ctx.path.clone(),
                hid,
                ctx.opened_epoch,
                do_delete,
            )
        };
        self.verify_context_epoch(opened_epoch)?;

        let now = now_unix_ns();
        if delete_on_close {
            if self.read_only {
                return Err(WinFspError::new(
                    FsError::PermissionDenied("filesystem mounted read-only".into()),
                    STATUS_MEDIA_WRITE_PROTECTED,
                ));
            }
            if let Some(hid) = handle_id {
                let _ = self.provider.close_scoped(&self.ws, &self.sess, hid, now);
            }
            let target_path = match file_name {
                Some(raw) if !raw.is_empty() => Self::normalize_winfsp_path(raw)?,
                _ => path,
            };
            if target_path == "/" {
                return Err(WinFspError::new(
                    FsError::PermissionDenied("cannot delete root directory".into()),
                    STATUS_CANNOT_DELETE,
                ));
            }
            if is_dir {
                self.provider.rmdir(&self.ws, &self.sess, &target_path)?;
            } else {
                self.provider.unlink(&self.ws, &self.sess, &target_path)?;
            }
            return Ok(());
        }

        if let Some(hid) = handle_id {
            self.provider.flush_scoped(&self.ws, &self.sess, hid, now)?;
        }

        if (flags
            & (FSP_CLEANUP_SET_LAST_ACCESS_TIME
                | FSP_CLEANUP_SET_LAST_WRITE_TIME
                | FSP_CLEANUP_SET_CHANGE_TIME
                | FSP_CLEANUP_SET_ARCHIVE_BIT
                | FSP_CLEANUP_SET_ALLOCATION_SIZE))
            != 0
        {
            let mut attr = SetAttr::default();
            if (flags & FSP_CLEANUP_SET_LAST_ACCESS_TIME) != 0 {
                attr.atime_ns = Some(now);
            }
            if (flags & FSP_CLEANUP_SET_LAST_WRITE_TIME) != 0 {
                attr.mtime_ns = Some(now);
            }
            let _ = self
                .provider
                .setattr_inode(&self.ws, &self.sess, ino, attr, None, now)?;
        }
        Ok(())
    }

    pub fn close(&self, ctx_id: u64) -> Result<(), WinFspError> {
        let ctx = self.contexts.lock().remove(&ctx_id);
        if let Some(ctx) = ctx {
            if let Some(hid) = ctx.handle_id {
                let _ = self
                    .provider
                    .close_scoped(&self.ws, &self.sess, hid, now_unix_ns());
            }
        }
        Ok(())
    }

    pub fn read(&self, ctx_id: u64, offset: u64, len: usize) -> Result<Vec<u8>, WinFspError> {
        let (handle_id, opened_epoch, is_dir) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.handle_id, ctx.opened_epoch, ctx.is_dir)
        };
        self.verify_context_epoch(opened_epoch)?;
        if is_dir {
            return Err(WinFspError::from(FsError::IsADirectory));
        }
        let hid = handle_id.ok_or_else(|| {
            WinFspError::new(FsError::InvalidArgument("missing handle".into()), STATUS_INVALID_HANDLE)
        })?;
        let bytes = self
            .provider
            .read_at_scoped(&self.ws, &self.sess, hid, offset, len)?;
        Ok(bytes.to_vec())
    }

    pub fn write(
        &self,
        ctx_id: u64,
        offset: u64,
        buf: &[u8],
        write_to_eof: bool,
        constrained_io: bool,
    ) -> Result<(usize, WinFspFileInfo), WinFspError> {
        if self.read_only {
            return Err(WinFspError::new(
                FsError::PermissionDenied("filesystem mounted read-only".into()),
                STATUS_MEDIA_WRITE_PROTECTED,
            ));
        }
        let (handle_id, opened_epoch, is_dir, writable) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.handle_id, ctx.opened_epoch, ctx.is_dir, ctx.writable)
        };
        self.verify_context_epoch(opened_epoch)?;
        if is_dir {
            return Err(WinFspError::from(FsError::IsADirectory));
        }
        if !writable {
            return Err(WinFspError::from(FsError::PermissionDenied(
                "handle not opened for write".into(),
            )));
        }
        let hid = handle_id.ok_or_else(|| {
            WinFspError::new(FsError::InvalidArgument("missing handle".into()), STATUS_INVALID_HANDLE)
        })?;

        let cur_stat = self.provider.stat_handle_scoped(&self.ws, &self.sess, hid)?;
        let actual_offset = if write_to_eof { cur_stat.size } else { offset };

        let slice = if constrained_io {
            if actual_offset >= cur_stat.size {
                &[][..]
            } else {
                let avail = (cur_stat.size - actual_offset) as usize;
                &buf[..buf.len().min(avail)]
            }
        } else {
            buf
        };

        let written = if slice.is_empty() {
            0
        } else {
            self.provider
                .write_at_scoped(&self.ws, &self.sess, hid, actual_offset, slice)?
        };
        let post_stat = self.provider.stat_handle_scoped(&self.ws, &self.sess, hid)?;
        Ok((written, WinFspFileInfo::from_stat(&post_stat, self.read_only)))
    }

    pub fn flush(&self, ctx_id: Option<u64>) -> Result<Option<WinFspFileInfo>, WinFspError> {
        let now = now_unix_ns();
        let Some(cid) = ctx_id else {
            let durable = self.core.meta().capabilities().durable_persistence;
            self.core
                .fast_path()
                .flush_branch(self.ws.branch_id, durable, now)?;
            return Ok(None);
        };
        let (handle_id, opened_epoch, ino) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&cid)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.handle_id, ctx.opened_epoch, ctx.inode_id)
        };
        self.verify_context_epoch(opened_epoch)?;
        if let Some(hid) = handle_id {
            self.provider.flush_scoped(&self.ws, &self.sess, hid, now)?;
            if self.core.meta().capabilities().durable_persistence {
                self.provider.fsync_scoped(&self.ws, &self.sess, hid, now)?;
            }
            let st = self.provider.stat_handle_scoped(&self.ws, &self.sess, hid)?;
            Ok(Some(WinFspFileInfo::from_stat(&st, self.read_only)))
        } else {
            let st = self.provider.stat_inode(&self.ws, &self.sess, ino)?;
            Ok(Some(WinFspFileInfo::from_stat(&st, self.read_only)))
        }
    }

    pub fn get_file_info(&self, ctx_id: u64) -> Result<WinFspFileInfo, WinFspError> {
        let (ino, handle_id, opened_epoch) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.inode_id, ctx.handle_id, ctx.opened_epoch)
        };
        self.verify_context_epoch(opened_epoch)?;
        let st = if let Some(hid) = handle_id {
            self.provider.stat_handle_scoped(&self.ws, &self.sess, hid)?
        } else {
            self.provider.stat_inode(&self.ws, &self.sess, ino)?
        };
        Ok(WinFspFileInfo::from_stat(&st, self.read_only))
    }

    pub fn set_basic_info(
        &self,
        ctx_id: u64,
        file_attributes: u32,
        _creation_time: u64,
        last_access_time: u64,
        last_write_time: u64,
        _change_time: u64,
    ) -> Result<WinFspFileInfo, WinFspError> {
        if self.read_only {
            return Err(WinFspError::new(
                FsError::PermissionDenied("filesystem mounted read-only".into()),
                STATUS_MEDIA_WRITE_PROTECTED,
            ));
        }
        let (ino, is_dir, opened_epoch) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.inode_id, ctx.is_dir, ctx.opened_epoch)
        };
        self.verify_context_epoch(opened_epoch)?;

        let mut attr = SetAttr::default();
        if file_attributes != 0 && file_attributes != u32::MAX {
            let base = if is_dir { 0o755 } else { 0o644 };
            if (file_attributes & FILE_ATTRIBUTE_READONLY) != 0 {
                attr.mode = Some(base & !0o222);
            } else {
                attr.mode = Some(base);
            }
        }
        if last_access_time != 0 && last_access_time != u64::MAX {
            attr.atime_ns = Some(filetime_to_unix_ns(last_access_time));
        }
        if last_write_time != 0 && last_write_time != u64::MAX {
            attr.mtime_ns = Some(filetime_to_unix_ns(last_write_time));
        }

        let st = self.provider.setattr_inode(
            &self.ws,
            &self.sess,
            ino,
            attr,
            None,
            now_unix_ns(),
        )?;
        Ok(WinFspFileInfo::from_stat(&st, self.read_only))
    }

    pub fn set_file_size(
        &self,
        ctx_id: u64,
        new_size: u64,
        set_allocation_size: bool,
    ) -> Result<WinFspFileInfo, WinFspError> {
        if self.read_only {
            return Err(WinFspError::new(
                FsError::PermissionDenied("filesystem mounted read-only".into()),
                STATUS_MEDIA_WRITE_PROTECTED,
            ));
        }
        let (ino, is_dir, opened_epoch) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.inode_id, ctx.is_dir, ctx.opened_epoch)
        };
        self.verify_context_epoch(opened_epoch)?;
        if is_dir {
            return Err(WinFspError::from(FsError::IsADirectory));
        }

        let cur = self.provider.stat_inode(&self.ws, &self.sess, ino)?;
        let effective_new_size = if set_allocation_size && new_size >= cur.size {
            None
        } else {
            Some(new_size)
        };
        let st = self.provider.setattr_inode(
            &self.ws,
            &self.sess,
            ino,
            SetAttr::default(),
            effective_new_size,
            now_unix_ns(),
        )?;
        Ok(WinFspFileInfo::from_stat(&st, self.read_only))
    }

    pub fn can_delete(&self, ctx_id: u64, file_name: &str) -> Result<(), WinFspError> {
        if self.read_only {
            return Err(WinFspError::new(
                FsError::PermissionDenied("filesystem mounted read-only".into()),
                STATUS_MEDIA_WRITE_PROTECTED,
            ));
        }
        let (opened_epoch, fallback_path) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.opened_epoch, ctx.path.clone())
        };
        self.verify_context_epoch(opened_epoch)?;

        let path = if file_name.is_empty() {
            fallback_path
        } else {
            Self::normalize_winfsp_path(file_name)?
        };
        if path == "/" {
            return Err(WinFspError::new(
                FsError::PermissionDenied("cannot delete root".into()),
                STATUS_CANNOT_DELETE,
            ));
        }
        let st = self.provider.lstat(&self.ws, &self.sess, &path)?;
        if st.kind == NodeKind::Dir {
            let page = self
                .provider
                .readdir_inode(&self.ws, &self.sess, st.id, None, 1)?;
            if !page.entries.is_empty() {
                return Err(WinFspError::from(FsError::NotEmpty));
            }
        }
        Ok(())
    }

    pub fn rename(
        &self,
        ctx_id: u64,
        file_name: &str,
        new_file_name: &str,
        replace_if_exists: bool,
    ) -> Result<(), WinFspError> {
        if self.read_only {
            return Err(WinFspError::new(
                FsError::PermissionDenied("filesystem mounted read-only".into()),
                STATUS_MEDIA_WRITE_PROTECTED,
            ));
        }
        let (opened_epoch, fallback_src) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.opened_epoch, ctx.path.clone())
        };
        self.verify_context_epoch(opened_epoch)?;

        let src = if file_name.is_empty() {
            fallback_src
        } else {
            Self::normalize_winfsp_path(file_name)?
        };
        let dst = Self::normalize_winfsp_path(new_file_name)?;
        if src == dst {
            return Ok(());
        }
        if !replace_if_exists {
            match self.provider.lstat(&self.ws, &self.sess, &dst) {
                Ok(_) => return Err(WinFspError::from(FsError::AlreadyExists)),
                Err(FsError::NotFound) => {}
                Err(e) => return Err(WinFspError::from(e)),
            }
        }
        self.provider.rename(&self.ws, &self.sess, &src, &dst)?;
        let mut guard = self.contexts.lock();
        if let Some(ctx) = guard.get_mut(&ctx_id) {
            ctx.path = dst;
        }
        Ok(())
    }

    pub fn read_directory(
        &self,
        ctx_id: u64,
        pattern: Option<&str>,
        marker: Option<&str>,
        max_entries: usize,
    ) -> Result<Vec<WinFspDirEntry>, WinFspError> {
        let (ino, is_dir, opened_epoch) = {
            let guard = self.contexts.lock();
            let ctx = guard
                .get(&ctx_id)
                .ok_or_else(|| WinFspError::new(FsError::InvalidArgument("bad context".into()), STATUS_INVALID_HANDLE))?;
            (ctx.inode_id, ctx.is_dir, ctx.opened_epoch)
        };
        self.verify_context_epoch(opened_epoch)?;
        if !is_dir {
            return Err(WinFspError::from(FsError::NotADirectory));
        }

        let dir_stat = self.provider.stat_inode(&self.ws, &self.sess, ino)?;
        let dir_info = WinFspFileInfo::from_stat(&dir_stat, self.read_only);
        let root_stat = self
            .provider
            .stat_inode(&self.ws, &self.sess, self.ws.namespace.root_inode)?;
        let root_info = WinFspFileInfo::from_stat(&root_stat, self.read_only);

        let mut all = Vec::new();
        all.push(WinFspDirEntry {
            name: ".".to_string(),
            info: dir_info,
        });
        all.push(WinFspDirEntry {
            name: "..".to_string(),
            info: root_info,
        });

        let mut cookie: Option<ReaddirCookie> = None;
        loop {
            let page = self.provider.readdir_inode(
                &self.ws,
                &self.sess,
                ino,
                cookie.as_ref(),
                1024,
            )?;
            for d in page.entries {
                if let Ok(st) = self.provider.stat_inode(&self.ws, &self.sess, d.inode_id) {
                    all.push(WinFspDirEntry {
                        name: d.name,
                        info: WinFspFileInfo::from_stat(&st, self.read_only),
                    });
                }
            }
            match page.next_cookie {
                Some(c) => cookie = Some(c),
                None => break,
            }
        }

        let pat = pattern.filter(|p| !p.is_empty() && *p != "*");
        let mut out = Vec::new();
        let mut past_marker = marker.is_none();
        for entry in all {
            if !past_marker {
                if Some(entry.name.as_str()) == marker {
                    past_marker = true;
                }
                continue;
            }
            if let Some(p) = pat {
                if !win_wildcard_match(p, &entry.name) {
                    continue;
                }
            }
            out.push(entry);
            if max_entries > 0 && out.len() >= max_entries {
                break;
            }
        }
        Ok(out)
    }
}

fn win_wildcard_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.to_ascii_lowercase().chars().collect();
    let t: Vec<char> = text.to_ascii_lowercase().chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_pi, mut star_ti) = (None, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}
