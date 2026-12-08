#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "windows")]
mod windows;

#[cfg(target_os = "linux")]
use linux::OsBackend;
#[cfg(target_os = "macos")]
use macos::OsBackend;
#[cfg(target_os = "windows")]
use windows::OsBackend;

use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub use fs_core::{ContainmentLevel, ContainmentPolicy};
use fs_core::{
    AdvisoryLockKind, BatchOp, BranchEpoch, BranchId, CapabilityRegistry, CapabilitySet,
    ContentRevision, Dentry, DualTrackQuota, FallocateMode, FileStat, FilesystemProvider, FsError,
    FsResult, Generation, HandleFastPath, HandleId, HandleRegistry, HoopaCore, InodeId, IoThrottle,
    NodeKind, OpPermitGuard, OpenFlags, OpenHandle, PassthroughBackingInfo, PortabilityProfile,
    PosixLockRange, ProviderCapabilities, ROOT_INODE_ID, ReaddirCookie, ReaddirPage, RequiredCap,
    SeekWhence, Session, SessionId, SetAttr, ThrottleBuckets, Workspace, WorkspaceId, XattrLimits,
    XattrSetFlags,
};

const PASSTHROUGH_HANDLE_BASE: u64 = 1u64 << 56;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PassthroughConfig {
    pub root_path: PathBuf,
    pub containment_policy: ContainmentPolicy,
    pub xattr_limits: XattrLimits,
}

impl Default for PassthroughConfig {
    fn default() -> Self {
        Self {
            root_path: PathBuf::new(),
            containment_policy: ContainmentPolicy::default(),
            xattr_limits: XattrLimits::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct HostFileId {
    pub dev: u64,
    pub ino: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct HostStat {
    pub host_id: HostFileId,
    pub kind: NodeKind,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub nlink: u32,
    pub atime_ns: u64,
    pub mtime_ns: u64,
    pub ctime_ns: u64,
    pub blocks: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct HostDirEntry {
    pub name: String,
    pub stat: HostStat,
}

#[derive(Debug, Clone)]
struct InodeEntry {
    host_id: HostFileId,
    kind: NodeKind,
    rel_paths: Vec<String>,
}

struct InodeTableInner {
    host_to_ino: HashMap<HostFileId, InodeId>,
    ino_to_entry: HashMap<InodeId, InodeEntry>,
}

struct InodeTable {
    next_id: AtomicU64,
    inner: Mutex<InodeTableInner>,
}

impl InodeTable {
    fn new(root_host_id: HostFileId) -> Self {
        let mut host_to_ino = HashMap::new();
        let mut ino_to_entry = HashMap::new();
        host_to_ino.insert(root_host_id, ROOT_INODE_ID);
        ino_to_entry.insert(
            ROOT_INODE_ID,
            InodeEntry {
                host_id: root_host_id,
                kind: NodeKind::Dir,
                rel_paths: vec![String::new()],
            },
        );
        Self {
            next_id: AtomicU64::new(ROOT_INODE_ID.0 + 1),
            inner: Mutex::new(InodeTableInner {
                host_to_ino,
                ino_to_entry,
            }),
        }
    }

    fn register(&self, host_id: HostFileId, kind: NodeKind, rel_path: String, add_alias: bool) -> InodeId {
        let mut g = self.inner.lock();
        if let Some(&ino) = g.host_to_ino.get(&host_id) {
            if let Some(entry) = g.ino_to_entry.get_mut(&ino) {
                entry.kind = kind;
                if add_alias && !entry.rel_paths.contains(&rel_path) {
                    entry.rel_paths.push(rel_path);
                }
            }
            return ino;
        }
        let ino = InodeId(self.next_id.fetch_add(1, Ordering::Relaxed));
        g.host_to_ino.insert(host_id, ino);
        g.ino_to_entry.insert(
            ino,
            InodeEntry {
                host_id,
                kind,
                rel_paths: vec![rel_path],
            },
        );
        ino
    }

    fn resolve(&self, ino: InodeId) -> FsResult<(HostFileId, NodeKind, Vec<String>)> {
        let g = self.inner.lock();
        let entry = g.ino_to_entry.get(&ino).ok_or(FsError::NotFound)?;
        Ok((entry.host_id, entry.kind, entry.rel_paths.clone()))
    }

    fn on_unlink_rel(&self, rel_path: &str) {
        let trimmed = rel_path.trim_matches('/');
        if trimmed.is_empty() {
            return;
        }
        let mut g = self.inner.lock();
        let mut dead_inos = Vec::new();
        for (ino, entry) in g.ino_to_entry.iter_mut() {
            if *ino == ROOT_INODE_ID {
                continue;
            }
            entry.rel_paths.retain(|p| p != trimmed);
            if entry.rel_paths.is_empty() {
                dead_inos.push((*ino, entry.host_id));
            }
        }
        for (ino, hid) in dead_inos {
            g.ino_to_entry.remove(&ino);
            g.host_to_ino.remove(&hid);
        }
    }

    fn on_rename_rel(
        &self,
        old_rel: &str,
        new_rel: &str,
        overwritten_host_id: Option<HostFileId>,
    ) {
        let old_trim = old_rel.trim_matches('/');
        let new_trim = new_rel.trim_matches('/');
        let old_prefix = format!("{old_trim}/");
        let mut g = self.inner.lock();
        let mut dead_inos = Vec::new();

        for (ino, entry) in g.ino_to_entry.iter_mut() {
            if *ino == ROOT_INODE_ID {
                continue;
            }
            if Some(entry.host_id) == overwritten_host_id {
                entry.rel_paths.retain(|p| p != new_trim);
                if entry.rel_paths.is_empty() {
                    dead_inos.push((*ino, entry.host_id));
                }
                continue;
            }
            for p in &mut entry.rel_paths {
                if p == old_trim {
                    *p = new_trim.to_string();
                } else if let Some(rest) = p.strip_prefix(&old_prefix) {
                    *p = format!("{new_trim}/{rest}");
                }
            }
            entry.rel_paths.sort();
            entry.rel_paths.dedup();
        }
        for (ino, hid) in dead_inos {
            g.ino_to_entry.remove(&ino);
            g.host_to_ino.remove(&hid);
        }
    }
}

#[derive(Clone)]
struct PassthroughHandle {
    id: HandleId,
    workspace_id: WorkspaceId,
    session_id: SessionId,
    branch_id: BranchId,
    inode_id: InodeId,
    flags: OpenFlags,
    caps: CapabilitySet,
    file: Arc<File>,
    io_lock: Arc<Mutex<()>>,
    is_dir: bool,
    throttle_bucket: Option<Arc<ThrottleBuckets>>,
    throttle_epoch: u64,
}

/// Host-OS Passthrough Filesystem Provider (`ADR-0001`, `ADR-0015`, `INV-011`, `INV-012`, `INV-021`, `INV-025`).
///
/// - On Linux, anchors all lookups and mutations on an open root directory `OwnedFd` via
///   `openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS)` and `*at` syscalls, declaring
///   `ContainmentLevel::KernelAtomicOpenat2` (or failing closed with `CapabilityUnsupported` if absent).
/// - On Windows/macOS, verifies root-handle containment (`BestEffortHandleVerified`) and fails
///   closed with `CapabilityUnsupported` when `ContainmentPolicy::StrictKernelContainment` is requested.
pub struct PassthroughProvider {
    config: PassthroughConfig,
    backend: OsBackend,
    fast_path: Arc<HandleFastPath>,
    caps: Arc<CapabilityRegistry>,
    quota: Arc<DualTrackQuota>,
    throttle: Arc<IoThrottle>,
    handles: Arc<HandleRegistry>,
    inodes: InodeTable,
    pt_handles: Mutex<HashMap<HandleId, PassthroughHandle>>,
    next_handle_id: AtomicU64,
}

impl PassthroughProvider {
    pub fn open(
        config: PassthroughConfig,
        fast_path: Arc<HandleFastPath>,
        caps: Arc<CapabilityRegistry>,
        quota: Arc<DualTrackQuota>,
        throttle: Arc<IoThrottle>,
        handles: Arc<HandleRegistry>,
    ) -> FsResult<Self> {
        let (backend, root_stat) = OsBackend::open_root(&config)?;
        let inodes = InodeTable::new(root_stat.host_id);
        Ok(Self {
            config,
            backend,
            fast_path,
            caps,
            quota,
            throttle,
            handles,
            inodes,
            pt_handles: Mutex::new(HashMap::new()),
            next_handle_id: AtomicU64::new(PASSTHROUGH_HANDLE_BASE),
        })
    }

    pub fn open_with_core(config: PassthroughConfig, core: &HoopaCore) -> FsResult<Self> {
        Self::open(
            config,
            core.fast_path().clone(),
            core.caps().clone(),
            core.quota().clone(),
            core.throttle().clone(),
            core.handles().clone(),
        )
    }

    pub fn config(&self) -> &PassthroughConfig {
        &self.config
    }

    fn authorize_and_permit(
        &self,
        ws: &Workspace,
        sess: &Session,
        req: RequiredCap,
        is_write_io: bool,
        io_bytes: usize,
    ) -> FsResult<OpPermitGuard> {
        fs_core::Namespace::check_session_workspace(ws, sess)?;
        self.caps.check(ws.id, sess.id, &ws.capabilities, req)?;
        let permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_sync(ws.id, is_write_io, io_bytes)?;
        Ok(permit)
    }

    fn validate_handle(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        req: RequiredCap,
    ) -> FsResult<PassthroughHandle> {
        fs_core::Namespace::check_session_workspace(ws, sess)?;
        let h = self
            .pt_handles
            .lock()
            .get(&handle_id)
            .cloned()
            .ok_or(FsError::NotFound)?;
        if h.workspace_id != ws.id || h.session_id != sess.id {
            return Err(FsError::PermissionDenied(format!(
                "handle {:?} belongs to ({:?}, {:?}), not ({:?}, {:?})",
                handle_id, h.workspace_id, h.session_id, ws.id, sess.id
            )));
        }
        self.caps.check(ws.id, sess.id, &h.caps, req)?;
        if req == RequiredCap::Read && !h.flags.read {
            return Err(FsError::PermissionDenied(
                "handle not opened for read".into(),
            ));
        }
        if req == RequiredCap::Write && !h.flags.write {
            return Err(FsError::PermissionDenied(
                "handle not opened for write".into(),
            ));
        }
        Ok(h)
    }

    fn normalize_rel(path: &str) -> FsResult<String> {
        if path.contains('\0') {
            return Err(FsError::InvalidArgument("path contains NUL byte".into()));
        }
        let trimmed = path.trim_matches('/');
        if trimmed.is_empty() || trimmed == "." {
            return Ok(String::new());
        }
        Ok(trimmed.to_string())
    }

    fn split_parent_leaf(rel: &str) -> FsResult<(String, String)> {
        let trimmed = rel.trim_matches('/');
        if trimmed.is_empty() {
            return Err(FsError::InvalidArgument("root has no parent".into()));
        }
        let (parent, leaf) = match trimmed.rsplit_once('/') {
            Some((p, l)) => (p.to_string(), l.to_string()),
            None => (String::new(), trimmed.to_string()),
        };
        Ok((parent, leaf))
    }

    fn join_rel(parent: &str, name: &str) -> String {
        if parent.is_empty() {
            name.to_string()
        } else {
            format!("{parent}/{name}")
        }
    }

    fn validate_new_name(
        &self,
        ws: &Workspace,
        parent_rel: &str,
        expected_parent_id: Option<HostFileId>,
        name: &str,
    ) -> FsResult<()> {
        ws.namespace.validate_name_syntax(name)?;
        if ws.namespace.portability == PortabilityProfile::Portable {
            let entries = self.backend.readdir_path(parent_rel, expected_parent_id)?;
            let lower = name.to_ascii_lowercase();
            for e in entries {
                if e.name != name && e.name.to_ascii_lowercase() == lower {
                    return Err(FsError::PortabilityViolation(format!(
                        "portable profile detected case-insensitive collision between {:?} and {:?}",
                        name, e.name
                    )));
                }
            }
        }
        Ok(())
    }

    fn with_inode_rel<T>(
        &self,
        ino: InodeId,
        mut f: impl FnMut(&str, HostFileId, NodeKind) -> FsResult<T>,
    ) -> FsResult<T> {
        let (host_id, kind, rel_paths) = self.inodes.resolve(ino)?;
        let mut last_err = FsError::NotFound;
        for rel in &rel_paths {
            match f(rel, host_id, kind) {
                Ok(v) => return Ok(v),
                Err(e @ (FsError::NotFound | FsError::StaleEpoch)) => {
                    last_err = e;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err)
    }

    fn host_stat_to_file_stat(
        ino: InodeId,
        st: &HostStat,
        symlink_target: Option<String>,
    ) -> FileStat {
        FileStat {
            id: ino,
            gen: Generation(1),
            kind: st.kind,
            mode: st.mode,
            uid: st.uid,
            gid: st.gid,
            size: st.size,
            nlink: st.nlink,
            content_rev: ContentRevision(1),
            attr_rev: 1,
            atime_ns: st.atime_ns,
            mtime_ns: st.mtime_ns,
            ctime_ns: st.ctime_ns,
            symlink_target,
            blocks: st.blocks,
        }
    }

    fn register_open_handle(
        &self,
        ws: &Workspace,
        sess: &Session,
        inode_id: InodeId,
        flags: OpenFlags,
        file: File,
        is_dir: bool,
    ) -> OpenHandle {
        let id = HandleId(self.next_handle_id.fetch_add(1, Ordering::Relaxed));
        let throttle_bucket = self.throttle.resolve_workspace_bucket(ws.id);
        let throttle_epoch = self.throttle.epoch();
        let pt_h = PassthroughHandle {
            id,
            workspace_id: ws.id,
            session_id: sess.id,
            branch_id: ws.branch_id,
            inode_id,
            flags,
            caps: ws.capabilities,
            file: Arc::new(file),
            io_lock: Arc::new(Mutex::new(())),
            is_dir,
            throttle_bucket: throttle_bucket.clone(),
            throttle_epoch,
        };
        self.pt_handles.lock().insert(id, pt_h);
        OpenHandle {
            id,
            workspace_id: ws.id,
            session_id: sess.id,
            branch_id: ws.branch_id,
            branch_epoch: BranchEpoch(1),
            inode_id,
            generation: Generation(1),
            flags,
            caps: ws.capabilities,
            throttle_bucket,
            throttle_epoch,
        }
    }
}

enum UndoStep {
    Unlink(String),
    Rmdir(String),
    RestoreFile { path: String, data: Vec<u8> },
    Rename { from: String, to: String },
}

impl PassthroughProvider {
    fn rollback_batch(&self, undo: Vec<UndoStep>) {
        for step in undo.into_iter().rev() {
            match step {
                UndoStep::Unlink(rel) => {
                    if let Ok((p, l)) = Self::split_parent_leaf(&rel) {
                        let _ = self.backend.unlink_at(&p, None, &l);
                        self.inodes.on_unlink_rel(&rel);
                    }
                }
                UndoStep::Rmdir(rel) => {
                    if let Ok((p, l)) = Self::split_parent_leaf(&rel) {
                        let _ = self.backend.rmdir_at(&p, None, &l);
                        self.inodes.on_unlink_rel(&rel);
                    }
                }
                UndoStep::RestoreFile { path, data } => {
                    let flags = OpenFlags {
                        read: true,
                        write: true,
                        create: true,
                        exclusive: false,
                        truncate: true,
                        append: false,
                    };
                    if let Ok((file, st)) = self.backend.open_path(&path, None, flags, 0o644, true) {
                        let lock = parking_lot::Mutex::new(());
                        let _ = self.backend.write_at_file(&file, &lock, 0, &data);
                        self.inodes.register(st.host_id, st.kind, path, true);
                    }
                }
                UndoStep::Rename { from, to } => {
                    if let (Ok((sp, sn)), Ok((dp, dn))) =
                        (Self::split_parent_leaf(&from), Self::split_parent_leaf(&to))
                    {
                        if let Ok(over) = self.backend.rename_at(&sp, None, &sn, &dp, None, &dn) {
                            self.inodes.on_rename_rel(&from, &to, over);
                        }
                    }
                }
            }
        }
    }
}

impl FilesystemProvider for PassthroughProvider {
    fn fast_path(&self) -> &Arc<HandleFastPath> {
        &self.fast_path
    }

    fn capabilities(&self) -> ProviderCapabilities {
        self.backend.capabilities()
    }

    fn stat_handle_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
    ) -> FsResult<FileStat> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_sync(ws.id, false, 0)?;
        let st = self.backend.stat_file(&h.file)?;
        Ok(Self::host_stat_to_file_stat(h.inode_id, &st, None))
    }

    fn read_at_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_handle_sync(
            ws.id,
            h.throttle_bucket.as_ref(),
            h.throttle_epoch,
            false,
            len,
        )?;
        if h.is_dir {
            return Err(FsError::IsADirectory);
        }
        if len == 0 {
            return Ok(Bytes::new());
        }
        let mut buf = vec![0u8; len];
        let n = self.backend.read_at_file(&h.file, &h.io_lock, offset, &mut buf)?;
        buf.truncate(n);
        Ok(Bytes::from(buf))
    }

    fn write_at_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        offset: u64,
        data: &[u8],
    ) -> FsResult<usize> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Write)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_handle_sync(
            ws.id,
            h.throttle_bucket.as_ref(),
            h.throttle_epoch,
            true,
            data.len(),
        )?;
        if h.is_dir {
            return Err(FsError::IsADirectory);
        }
        let write_off = if h.flags.append {
            self.backend.stat_file(&h.file)?.size
        } else {
            offset
        };
        if data.is_empty() {
            return Ok(0);
        }
        self.backend.write_at_file(&h.file, &h.io_lock, write_off, data)
    }

    fn readv_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        ranges: &[(u64, usize)],
    ) -> FsResult<Vec<Bytes>> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        let total_bytes: usize = ranges.iter().map(|&(_, l)| l).sum();
        self.throttle.check_handle_sync(
            ws.id,
            h.throttle_bucket.as_ref(),
            h.throttle_epoch,
            false,
            total_bytes,
        )?;
        if h.is_dir {
            return Err(FsError::IsADirectory);
        }
        let mut out = Vec::with_capacity(ranges.len());
        for &(off, len) in ranges {
            if len == 0 {
                out.push(Bytes::new());
                continue;
            }
            let mut buf = vec![0u8; len];
            let n = self.backend.read_at_file(&h.file, &h.io_lock, off, &mut buf)?;
            buf.truncate(n);
            out.push(Bytes::from(buf));
        }
        Ok(out)
    }

    fn writev_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        offset: u64,
        iovecs: &[Bytes],
    ) -> FsResult<usize> {
        let total_len: usize = iovecs.iter().map(|b| b.len()).sum();
        let mut combined = BytesMut::with_capacity(total_len);
        for slice in iovecs {
            combined.extend_from_slice(slice);
        }
        self.write_at_scoped(ws, sess, handle_id, offset, &combined)
    }

    fn flush_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_sync(ws.id, true, 0)?;
        Ok(())
    }

    fn fsync_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        _now_ns: u64,
    ) -> FsResult<()> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_sync(ws.id, true, 0)?;
        h.file
            .sync_all()
            .map_err(|e| FsError::Io(format!("fsync: {e}")))?;
        Ok(())
    }

    fn lookup(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<InodeId> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let rel = Self::normalize_rel(path)?;
        if rel.is_empty() {
            return Ok(ROOT_INODE_ID);
        }
        let st = self.backend.stat_path(&rel, true)?;
        let is_non_symlink = self
            .backend
            .stat_path(&rel, false)
            .map(|lst| lst.kind != NodeKind::Symlink)
            .unwrap_or(false);
        Ok(self.inodes.register(st.host_id, st.kind, rel, is_non_symlink))
    }

    fn stat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let rel = Self::normalize_rel(path)?;
        let st = self.backend.stat_path(&rel, true)?;
        let is_non_symlink = if rel.is_empty() {
            true
        } else {
            self.backend
                .stat_path(&rel, false)
                .map(|lst| lst.kind != NodeKind::Symlink)
                .unwrap_or(false)
        };
        let ino = if rel.is_empty() {
            ROOT_INODE_ID
        } else {
            self.inodes.register(st.host_id, st.kind, rel, is_non_symlink)
        };
        Ok(Self::host_stat_to_file_stat(ino, &st, None))
    }

    fn lstat(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<FileStat> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let rel = Self::normalize_rel(path)?;
        let st = self.backend.stat_path(&rel, false)?;
        let ino = if rel.is_empty() {
            ROOT_INODE_ID
        } else {
            self.inodes.register(st.host_id, st.kind, rel.clone(), true)
        };
        let target = if st.kind == NodeKind::Symlink {
            self.backend.readlink_path(&rel, Some(st.host_id)).ok()
        } else {
            None
        };
        Ok(Self::host_stat_to_file_stat(ino, &st, target))
    }

    fn readdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let rel = Self::normalize_rel(path)?;
        let entries = self.backend.readdir_path(&rel, None)?;
        Ok(self.paginate_dir_entries(&rel, entries, cookie, limit))
    }

    fn mkdir(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        _now_ns: u64,
    ) -> FsResult<InodeId> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Create, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        let (parent_rel, leaf) = Self::split_parent_leaf(&rel)?;
        self.validate_new_name(ws, &parent_rel, None, &leaf)?;
        let st = self.backend.mkdir_at(&parent_rel, None, &leaf, mode)?;
        let full_rel = Self::join_rel(&parent_rel, &leaf);
        Ok(self.inodes.register(st.host_id, st.kind, full_rel, true))
    }

    fn create_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        mode: u32,
        _now_ns: u64,
    ) -> FsResult<InodeId> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Create, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        let (parent_rel, leaf) = Self::split_parent_leaf(&rel)?;
        self.validate_new_name(ws, &parent_rel, None, &leaf)?;
        let st = self.backend.create_file_at(&parent_rel, None, &leaf, mode)?;
        let full_rel = Self::join_rel(&parent_rel, &leaf);
        Ok(self.inodes.register(st.host_id, st.kind, full_rel, true))
    }

    fn symlink(
        &self,
        ws: &Workspace,
        sess: &Session,
        link_path: &str,
        target: &str,
        _now_ns: u64,
    ) -> FsResult<InodeId> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Create, true, 0)?;
        ws.namespace.validate_symlink_target(target)?;
        let rel = Self::normalize_rel(link_path)?;
        let (parent_rel, leaf) = Self::split_parent_leaf(&rel)?;
        self.validate_new_name(ws, &parent_rel, None, &leaf)?;
        let st = self.backend.symlink_at(&parent_rel, None, &leaf, target)?;
        let full_rel = Self::join_rel(&parent_rel, &leaf);
        Ok(self.inodes.register(st.host_id, st.kind, full_rel, true))
    }

    fn readlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<String> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let rel = Self::normalize_rel(path)?;
        self.backend.readlink_path(&rel, None)
    }

    fn link(
        &self,
        ws: &Workspace,
        sess: &Session,
        existing_path: &str,
        new_path: &str,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Create, true, 0)?;
        let existing_rel = Self::normalize_rel(existing_path)?;
        let new_rel = Self::normalize_rel(new_path)?;
        let (dst_parent_rel, dst_leaf) = Self::split_parent_leaf(&new_rel)?;
        self.validate_new_name(ws, &dst_parent_rel, None, &dst_leaf)?;
        let st = self
            .backend
            .link_at(&existing_rel, None, &dst_parent_rel, None, &dst_leaf)?;
        let full_dst = Self::join_rel(&dst_parent_rel, &dst_leaf);
        self.inodes.register(st.host_id, st.kind, full_dst, true);
        Ok(())
    }

    fn unlink(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Delete, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        let (parent_rel, leaf) = Self::split_parent_leaf(&rel)?;
        ws.namespace.validate_name_syntax(&leaf)?;
        self.backend.unlink_at(&parent_rel, None, &leaf)?;
        self.inodes.on_unlink_rel(&Self::join_rel(&parent_rel, &leaf));
        Ok(())
    }

    fn rmdir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Delete, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        if rel.is_empty() {
            return Err(FsError::PermissionDenied("cannot remove root directory".into()));
        }
        let (parent_rel, leaf) = Self::split_parent_leaf(&rel)?;
        ws.namespace.validate_name_syntax(&leaf)?;
        self.backend.rmdir_at(&parent_rel, None, &leaf)?;
        self.inodes.on_unlink_rel(&Self::join_rel(&parent_rel, &leaf));
        Ok(())
    }

    fn rename(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_path: &str,
        dst_path: &str,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        let src_rel = Self::normalize_rel(src_path)?;
        let dst_rel = Self::normalize_rel(dst_path)?;
        let (sp, sn) = Self::split_parent_leaf(&src_rel)?;
        let (dp, dn) = Self::split_parent_leaf(&dst_rel)?;
        ws.namespace.validate_name_syntax(&sn)?;
        self.validate_new_name(ws, &dp, None, &dn)?;
        let overwritten = self.backend.rename_at(&sp, None, &sn, &dp, None, &dn)?;
        self.inodes
            .on_rename_rel(&Self::join_rel(&sp, &sn), &Self::join_rel(&dp, &dn), overwritten);
        Ok(())
    }

    fn truncate(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        new_size: u64,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        let st = self
            .backend
            .setattr_path(&rel, None, SetAttr::default(), Some(new_size))?;
        self.inodes.register(st.host_id, st.kind, rel, false);
        Ok(())
    }

    fn set_attr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        attr: SetAttr,
        _now_ns: u64,
    ) -> FsResult<FileStat> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        let st = self.backend.setattr_path(&rel, None, attr, None)?;
        let ino = if rel.is_empty() {
            ROOT_INODE_ID
        } else {
            self.inodes.register(st.host_id, st.kind, rel, false)
        };
        Ok(Self::host_stat_to_file_stat(ino, &st, None))
    }

    fn open(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        flags: OpenFlags,
        mode: u32,
        _now_ns: u64,
    ) -> FsResult<OpenHandle> {
        fs_core::Namespace::check_session_workspace(ws, sess)?;
        if flags.read {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Read)?;
        }
        if flags.write || flags.truncate {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Write)?;
        }
        if flags.create {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Create)?;
        }
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle
            .check_sync(ws.id, flags.write || flags.truncate || flags.create, 0)?;

        let rel = Self::normalize_rel(path)?;
        if flags.create && !rel.is_empty() {
            let (parent_rel, leaf) = Self::split_parent_leaf(&rel)?;
            // Only validate new name if it might be created.
            if self.backend.stat_path(&rel, true).is_err() {
                self.validate_new_name(ws, &parent_rel, None, &leaf)?;
            }
        }
        let (file, st) = self.backend.open_path(&rel, None, flags, mode, true)?;
        let ino = if rel.is_empty() {
            ROOT_INODE_ID
        } else {
            let non_sym = self
                .backend
                .stat_path(&rel, false)
                .map(|lst| lst.kind != NodeKind::Symlink)
                .unwrap_or(false);
            self.inodes.register(st.host_id, st.kind, rel, non_sym)
        };
        Ok(self.register_open_handle(ws, sess, ino, flags, file, st.kind == NodeKind::Dir))
    }

    fn close(&self, handle_id: HandleId, _now_ns: u64) -> FsResult<()> {
        let h = self
            .pt_handles
            .lock()
            .remove(&handle_id)
            .ok_or(FsError::NotFound)?;
        self.handles
            .locks()
            .release_handle(h.branch_id, h.inode_id, h.id);
        Ok(())
    }

    fn close_scoped(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        _now_ns: u64,
    ) -> FsResult<()> {
        fs_core::Namespace::check_session_workspace(ws, sess)?;
        let mut g = self.pt_handles.lock();
        let existing = g.get(&handle_id).ok_or(FsError::NotFound)?;
        if existing.workspace_id != ws.id || existing.session_id != sess.id {
            return Err(FsError::PermissionDenied(format!(
                "handle {:?} does not belong to ({:?}, {:?})",
                handle_id, ws.id, sess.id
            )));
        }
        let h = g.remove(&handle_id).unwrap();
        drop(g);
        self.handles
            .locks()
            .release_handle(h.branch_id, h.inode_id, h.id);
        Ok(())
    }

    fn fsync_dir(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let rel = Self::normalize_rel(path)?;
        self.backend.fsync_dir_path(&rel, None)
    }

    fn read_file(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<Bytes> {
        let h = self.open(ws, sess, path, OpenFlags::read_only(), 0o644, 0)?;
        let st = match self.stat_handle_scoped(ws, sess, h.id) {
            Ok(s) => s,
            Err(e) => {
                let _ = self.close_scoped(ws, sess, h.id, 0);
                return Err(e);
            }
        };
        let res = self.read_at_scoped(ws, sess, h.id, 0, st.size as usize);
        let _ = self.close_scoped(ws, sess, h.id, 0);
        res
    }

    fn write_file(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        data: &[u8],
        now_ns: u64,
    ) -> FsResult<()> {
        let mut flags = OpenFlags::read_write();
        flags.truncate = true;
        let h = self.open(ws, sess, path, flags, 0o644, now_ns)?;
        let wr = self.write_at_scoped(ws, sess, h.id, 0, data);
        let fl = if wr.is_ok() {
            self.flush_scoped(ws, sess, h.id, now_ns)
        } else {
            Ok(())
        };
        let cl = self.close_scoped(ws, sess, h.id, now_ns);
        wr?;
        fl?;
        cl
    }

    fn apply_batch(
        &self,
        ws: &Workspace,
        sess: &Session,
        ops: Vec<BatchOp>,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        if ops.is_empty() {
            return Ok(());
        }
        let mut undo: Vec<UndoStep> = Vec::new();
        for op in ops {
            let res: FsResult<()> = (|| match op {
                BatchOp::CreateDir { path, mode } => {
                    self.caps
                        .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Create)?;
                    let rel = Self::normalize_rel(&path)?;
                    let (parent_rel, leaf) = Self::split_parent_leaf(&rel)?;
                    self.validate_new_name(ws, &parent_rel, None, &leaf)?;
                    let st = self.backend.mkdir_at(&parent_rel, None, &leaf, mode)?;
                    let full = Self::join_rel(&parent_rel, &leaf);
                    self.inodes.register(st.host_id, st.kind, full.clone(), true);
                    undo.push(UndoStep::Rmdir(full));
                    Ok(())
                }
                BatchOp::WriteFile { path, data } => {
                    let rel = Self::normalize_rel(&path)?;
                    let existed = match self.backend.stat_path(&rel, true) {
                        Ok(st) => {
                            if st.kind == NodeKind::Dir {
                                return Err(FsError::IsADirectory);
                            }
                            let prev = self.read_file_internal(&rel, st.size as usize)?;
                            Some(prev)
                        }
                        Err(FsError::NotFound) => {
                            self.caps
                                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Create)?;
                            let (p, l) = Self::split_parent_leaf(&rel)?;
                            self.validate_new_name(ws, &p, None, &l)?;
                            None
                        }
                        Err(e) => return Err(e),
                    };
                    self.throttle.check_sync(ws.id, true, data.len())?;
                    let mut flags = OpenFlags::read_write();
                    flags.truncate = true;
                    let (file, st) = self.backend.open_path(&rel, None, flags, 0o644, true)?;
                    let lock = Mutex::new(());
                    self.backend.write_at_file(&file, &lock, 0, &data)?;
                    self.inodes.register(st.host_id, st.kind, rel.clone(), true);
                    match existed {
                        Some(prev) => undo.push(UndoStep::RestoreFile {
                            path: rel,
                            data: prev,
                        }),
                        None => undo.push(UndoStep::Unlink(rel)),
                    }
                    Ok(())
                }
                BatchOp::PatchRange { path, offset, data } => {
                    let rel = Self::normalize_rel(&path)?;
                    let st = self.backend.stat_path(&rel, true)?;
                    if st.kind == NodeKind::Dir {
                        return Err(FsError::IsADirectory);
                    }
                    let prev = self.read_file_internal(&rel, st.size as usize)?;
                    self.throttle.check_sync(ws.id, true, data.len())?;
                    let flags = OpenFlags {
                        read: true,
                        write: true,
                        create: false,
                        exclusive: false,
                        truncate: false,
                        append: false,
                    };
                    let (file, _) = self.backend.open_path(&rel, None, flags, 0o644, true)?;
                    let lock = Mutex::new(());
                    self.backend.write_at_file(&file, &lock, offset, &data)?;
                    undo.push(UndoStep::RestoreFile {
                        path: rel,
                        data: prev,
                    });
                    Ok(())
                }
                BatchOp::Truncate { path, new_size } => {
                    let rel = Self::normalize_rel(&path)?;
                    let st = self.backend.stat_path(&rel, true)?;
                    if st.kind == NodeKind::Dir {
                        return Err(FsError::IsADirectory);
                    }
                    let prev = self.read_file_internal(&rel, st.size as usize)?;
                    self.backend
                        .setattr_path(&rel, None, SetAttr::default(), Some(new_size))?;
                    undo.push(UndoStep::RestoreFile {
                        path: rel,
                        data: prev,
                    });
                    Ok(())
                }
                BatchOp::Unlink { path } => {
                    self.caps
                        .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Delete)?;
                    let rel = Self::normalize_rel(&path)?;
                    let (p, l) = Self::split_parent_leaf(&rel)?;
                    let st = self.backend.stat_path(&rel, false)?;
                    if st.kind == NodeKind::Dir {
                        return Err(FsError::IsADirectory);
                    }
                    let prev = if st.kind == NodeKind::File {
                        Some(self.read_file_internal(&rel, st.size as usize)?)
                    } else {
                        None
                    };
                    self.backend.unlink_at(&p, None, &l)?;
                    let full = Self::join_rel(&p, &l);
                    self.inodes.on_unlink_rel(&full);
                    if let Some(data) = prev {
                        undo.push(UndoStep::RestoreFile { path: full, data });
                    }
                    Ok(())
                }
                BatchOp::Rename { src, dst } => {
                    let src_rel = Self::normalize_rel(&src)?;
                    let dst_rel = Self::normalize_rel(&dst)?;
                    let (sp, sn) = Self::split_parent_leaf(&src_rel)?;
                    let (dp, dn) = Self::split_parent_leaf(&dst_rel)?;
                    self.validate_new_name(ws, &dp, None, &dn)?;
                    let dst_backup = match self.backend.stat_path(&dst_rel, false) {
                        Ok(dst_st) if dst_st.kind == NodeKind::File => {
                            Some(self.read_file_internal(&dst_rel, dst_st.size as usize)?)
                        }
                        _ => None,
                    };
                    let overwritten = self.backend.rename_at(&sp, None, &sn, &dp, None, &dn)?;
                    let full_src = Self::join_rel(&sp, &sn);
                    let full_dst = Self::join_rel(&dp, &dn);
                    self.inodes.on_rename_rel(&full_src, &full_dst, overwritten);
                    undo.push(UndoStep::Rename {
                        from: full_dst.clone(),
                        to: full_src,
                    });
                    if let Some(data) = dst_backup {
                        undo.push(UndoStep::RestoreFile {
                            path: full_dst,
                            data,
                        });
                    }
                    Ok(())
                }
            })();

            if let Err(e) = res {
                self.rollback_batch(undo);
                return Err(e);
            }
        }
        Ok(())
    }

    fn stat_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<FileStat> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        if ino == ROOT_INODE_ID {
            let st = self.backend.stat_root()?;
            return Ok(Self::host_stat_to_file_stat(ROOT_INODE_ID, &st, None));
        }
        self.with_inode_rel(ino, |rel, expected_id, _kind| {
            let st = self.backend.stat_path(rel, false)?;
            if st.host_id != expected_id {
                return Err(FsError::StaleEpoch);
            }
            let target = if st.kind == NodeKind::Symlink {
                self.backend.readlink_path(rel, Some(expected_id)).ok()
            } else {
                None
            };
            Ok(Self::host_stat_to_file_stat(ino, &st, target))
        })
    }

    fn lookup_child(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<InodeId> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        ws.namespace.validate_name_syntax(name)?;
        self.with_inode_rel(parent, |parent_rel, expected_id, kind| {
            if kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            let pst = self.backend.stat_path(parent_rel, true)?;
            if pst.host_id != expected_id {
                return Err(FsError::StaleEpoch);
            }
            let child_rel = Self::join_rel(parent_rel, name);
            let cst = self.backend.stat_path(&child_rel, false)?;
            Ok(self.inodes.register(cst.host_id, cst.kind, child_rel, true))
        })
    }

    fn readdir_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        dir_ino: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let (rel, entries) = self.with_inode_rel(dir_ino, |rel, expected_id, kind| {
            if kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            let entries = self.backend.readdir_path(rel, Some(expected_id))?;
            Ok((rel.to_string(), entries))
        })?;
        Ok(self.paginate_dir_entries(&rel, entries, cookie, limit))
    }

    fn mkdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        mode: u32,
        _now_ns: u64,
    ) -> FsResult<InodeId> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Create, true, 0)?;
        self.with_inode_rel(parent, |parent_rel, expected_id, kind| {
            if kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            self.validate_new_name(ws, parent_rel, Some(expected_id), name)?;
            let st = self
                .backend
                .mkdir_at(parent_rel, Some(expected_id), name, mode)?;
            let child_rel = Self::join_rel(parent_rel, name);
            Ok(self.inodes.register(st.host_id, st.kind, child_rel, true))
        })
    }

    fn create_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        mode: u32,
        _now_ns: u64,
    ) -> FsResult<InodeId> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Create, true, 0)?;
        self.with_inode_rel(parent, |parent_rel, expected_id, kind| {
            if kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            self.validate_new_name(ws, parent_rel, Some(expected_id), name)?;
            let st = self
                .backend
                .create_file_at(parent_rel, Some(expected_id), name, mode)?;
            let child_rel = Self::join_rel(parent_rel, name);
            Ok(self.inodes.register(st.host_id, st.kind, child_rel, true))
        })
    }

    fn symlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
        target: &str,
        _now_ns: u64,
    ) -> FsResult<InodeId> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Create, true, 0)?;
        ws.namespace.validate_symlink_target(target)?;
        self.with_inode_rel(parent, |parent_rel, expected_id, kind| {
            if kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            self.validate_new_name(ws, parent_rel, Some(expected_id), name)?;
            let st = self
                .backend
                .symlink_at(parent_rel, Some(expected_id), name, target)?;
            let child_rel = Self::join_rel(parent_rel, name);
            Ok(self.inodes.register(st.host_id, st.kind, child_rel, true))
        })
    }

    fn readlink_inode(&self, ws: &Workspace, sess: &Session, ino: InodeId) -> FsResult<String> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        self.with_inode_rel(ino, |rel, expected_id, kind| {
            if kind != NodeKind::Symlink {
                return Err(FsError::InvalidArgument("not a symlink".into()));
            }
            self.backend.readlink_path(rel, Some(expected_id))
        })
    }

    fn unlink_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Delete, true, 0)?;
        ws.namespace.validate_name_syntax(name)?;
        self.with_inode_rel(parent, |parent_rel, expected_id, kind| {
            if kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            self.backend.unlink_at(parent_rel, Some(expected_id), name)?;
            self.inodes
                .on_unlink_rel(&Self::join_rel(parent_rel, name));
            Ok(())
        })
    }

    fn rmdir_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Delete, true, 0)?;
        ws.namespace.validate_name_syntax(name)?;
        self.with_inode_rel(parent, |parent_rel, expected_id, kind| {
            if kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            self.backend.rmdir_at(parent_rel, Some(expected_id), name)?;
            self.inodes
                .on_unlink_rel(&Self::join_rel(parent_rel, name));
            Ok(())
        })
    }

    fn rename_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        ws.namespace.validate_name_syntax(src_name)?;
        let (dst_parent_id, dst_parent_kind, dst_rels) = self.inodes.resolve(dst_parent)?;
        if dst_parent_kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let dst_rel = dst_rels.first().ok_or(FsError::NotFound)?;
        self.validate_new_name(ws, dst_rel, Some(dst_parent_id), dst_name)?;

        self.with_inode_rel(src_parent, |src_rel, src_parent_id, src_kind| {
            if src_kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            let overwritten = self.backend.rename_at(
                src_rel,
                Some(src_parent_id),
                src_name,
                dst_rel,
                Some(dst_parent_id),
                dst_name,
            )?;
            self.inodes.on_rename_rel(
                &Self::join_rel(src_rel, src_name),
                &Self::join_rel(dst_rel, dst_name),
                overwritten,
            );
            Ok(())
        })
    }

    fn setattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        attr: SetAttr,
        size: Option<u64>,
        _now_ns: u64,
    ) -> FsResult<FileStat> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        self.with_inode_rel(ino, |rel, expected_id, _kind| {
            let st = self
                .backend
                .setattr_path(rel, Some(expected_id), attr, size)?;
            Ok(Self::host_stat_to_file_stat(ino, &st, None))
        })
    }

    fn open_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        flags: OpenFlags,
        _now_ns: u64,
    ) -> FsResult<OpenHandle> {
        fs_core::Namespace::check_session_workspace(ws, sess)?;
        if flags.read {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Read)?;
        }
        if flags.write || flags.truncate {
            self.caps
                .check(ws.id, sess.id, &ws.capabilities, RequiredCap::Write)?;
        }
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle
            .check_sync(ws.id, flags.write || flags.truncate, 0)?;

        let (file, st) = self.with_inode_rel(ino, |rel, expected_id, kind| {
            if kind == NodeKind::Dir && flags.write {
                return Err(FsError::IsADirectory);
            }
            self.backend
                .open_path(rel, Some(expected_id), flags, 0o644, false)
        })?;
        Ok(self.register_open_handle(ws, sess, ino, flags, file, st.kind == NodeKind::Dir))
    }

    fn fsync_dir_inode(&self, ws: &Workspace, sess: &Session, dir_ino: InodeId) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        self.with_inode_rel(dir_ino, |rel, expected_id, kind| {
            if kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            self.backend.fsync_dir_path(rel, Some(expected_id))
        })
    }

    fn link_in_dir(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        new_parent: InodeId,
        new_name: &str,
    ) -> FsResult<FileStat> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Create, true, 0)?;
        let (dst_parent_id, dst_parent_kind, dst_rels) = self.inodes.resolve(new_parent)?;
        if dst_parent_kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let dst_rel = dst_rels.first().ok_or(FsError::NotFound)?;
        self.validate_new_name(ws, dst_rel, Some(dst_parent_id), new_name)?;

        self.with_inode_rel(ino, |existing_rel, expected_id, kind| {
            if kind == NodeKind::Dir {
                return Err(FsError::PermissionDenied(
                    "hardlinking directories is forbidden (EPERM)".into(),
                ));
            }
            let st = self.backend.link_at(
                existing_rel,
                Some(expected_id),
                dst_rel,
                Some(dst_parent_id),
                new_name,
            )?;
            let full_dst = Self::join_rel(dst_rel, new_name);
            let linked_ino = self.inodes.register(st.host_id, st.kind, full_dst, true);
            Ok(Self::host_stat_to_file_stat(linked_ino, &st, None))
        })
    }

    fn punch_hole(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        offset: u64,
        len: u64,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        self.backend
            .fallocate_path(&rel, None, FallocateMode::PunchHole, offset, len)
    }

    fn fallocate_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        mode: FallocateMode,
        offset: u64,
        len: u64,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        self.with_inode_rel(ino, |rel, expected_id, kind| {
            if kind == NodeKind::Dir {
                return Err(FsError::IsADirectory);
            }
            self.backend
                .fallocate_path(rel, Some(expected_id), mode, offset, len)
        })
    }

    fn lseek_hole(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        offset: u64,
        whence: SeekWhence,
    ) -> FsResult<u64> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        self.with_inode_rel(ino, |rel, expected_id, kind| {
            if kind == NodeKind::Dir {
                return Err(FsError::IsADirectory);
            }
            self.backend
                .lseek_hole_path(rel, Some(expected_id), offset, whence)
        })
    }

    fn getxattr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        name: &str,
    ) -> FsResult<Vec<u8>> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let rel = Self::normalize_rel(path)?;
        self.backend.getxattr_path(&rel, None, name)
    }

    fn setxattr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        name: &str,
        value: &[u8],
        flags: XattrSetFlags,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        self.backend.setxattr_path(
            &rel,
            None,
            name,
            value,
            flags,
            self.config.xattr_limits,
        )
    }

    fn listxattr(&self, ws: &Workspace, sess: &Session, path: &str) -> FsResult<Vec<String>> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        let rel = Self::normalize_rel(path)?;
        self.backend.listxattr_path(&rel, None)
    }

    fn removexattr(
        &self,
        ws: &Workspace,
        sess: &Session,
        path: &str,
        name: &str,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        let rel = Self::normalize_rel(path)?;
        self.backend.removexattr_path(&rel, None, name)
    }

    fn getxattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        name: &str,
    ) -> FsResult<Vec<u8>> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        self.with_inode_rel(ino, |rel, expected_id, _kind| {
            self.backend.getxattr_path(rel, Some(expected_id), name)
        })
    }

    fn setxattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        name: &str,
        value: &[u8],
        flags: XattrSetFlags,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        self.with_inode_rel(ino, |rel, expected_id, _kind| {
            self.backend.setxattr_path(
                rel,
                Some(expected_id),
                name,
                value,
                flags,
                self.config.xattr_limits,
            )
        })
    }

    fn listxattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
    ) -> FsResult<Vec<String>> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Read, false, 0)?;
        self.with_inode_rel(ino, |rel, expected_id, _kind| {
            self.backend.listxattr_path(rel, Some(expected_id))
        })
    }

    fn removexattr_inode(
        &self,
        ws: &Workspace,
        sess: &Session,
        ino: InodeId,
        name: &str,
        _now_ns: u64,
    ) -> FsResult<()> {
        let _permit = self.authorize_and_permit(ws, sess, RequiredCap::Write, true, 0)?;
        self.with_inode_rel(ino, |rel, expected_id, _kind| {
            self.backend.removexattr_path(rel, Some(expected_id), name)
        })
    }

    fn flock(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        kind: AdvisoryLockKind,
        nonblocking: bool,
    ) -> FsResult<()> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_sync(ws.id, false, 0)?;
        self.handles
            .locks()
            .flock(h.branch_id, h.inode_id, handle_id, kind, nonblocking)
    }

    fn getlk(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        req: PosixLockRange,
    ) -> FsResult<Option<PosixLockRange>> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_sync(ws.id, false, 0)?;
        self.handles.locks().getlk(h.branch_id, h.inode_id, req)
    }

    fn setlk(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
        req: PosixLockRange,
    ) -> FsResult<()> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        let _permit = self.quota.acquire_workspace_op_permit(ws.id)?;
        self.throttle.check_sync(ws.id, false, 0)?;
        self.handles
            .locks()
            .setlk(h.branch_id, h.inode_id, handle_id, req)
    }

    fn passthrough_backing_info(
        &self,
        ws: &Workspace,
        sess: &Session,
        handle_id: HandleId,
    ) -> FsResult<Option<PassthroughBackingInfo>> {
        let h = self.validate_handle(ws, sess, handle_id, RequiredCap::Read)?;
        if h.is_dir || h.flags.write {
            return Ok(None);
        }
        let Ok(cloned) = h.file.try_clone() else {
            return Ok(None);
        };
        Ok(Some(PassthroughBackingInfo {
            file: cloned,
            is_read_only: !h.flags.write,
            is_contiguous: true,
            is_encrypted: false,
            is_compressed: false,
            has_dirty_buffers: false,
        }))
    }
}

impl PassthroughProvider {
    fn paginate_dir_entries(
        &self,
        dir_rel: &str,
        raw: Vec<HostDirEntry>,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> ReaddirPage {
        let max_entries = limit.max(1);
        let mut out = Vec::new();
        let mut has_more = false;
        for entry in raw {
            if let Some(c) = cookie {
                if entry.name <= c.0 {
                    continue;
                }
            }
            if out.len() >= max_entries {
                has_more = true;
                break;
            }
            let child_rel = Self::join_rel(dir_rel, &entry.name);
            let ino = self
                .inodes
                .register(entry.stat.host_id, entry.stat.kind, child_rel, true);
            out.push(Dentry {
                name: entry.name,
                inode_id: ino,
            });
        }
        let next_cookie = if has_more {
            out.last().map(|d| ReaddirCookie(d.name.clone()))
        } else {
            None
        };
        ReaddirPage {
            entries: out,
            next_cookie,
        }
    }

    fn read_file_internal(&self, rel: &str, size: usize) -> FsResult<Vec<u8>> {
        let (file, _) = self
            .backend
            .open_path(rel, None, OpenFlags::read_only(), 0o644, true)?;
        let mut buf = vec![0u8; size];
        let lock = Mutex::new(());
        let n = self.backend.read_at_file(&file, &lock, 0, &mut buf)?;
        buf.truncate(n);
        Ok(buf)
    }
}
