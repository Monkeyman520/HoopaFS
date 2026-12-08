use fs_core::{
    BranchEpoch, BranchId, DesktopMountCapabilities, FileStat, FilesystemProvider, FsError, FsResult,
    HandleId, HoopaCore, InodeId, InvalidationHook, MountDescriptor, MountKind, NodeKind, OpenFlags,
    ReaddirCookie, Session, SetAttr, Workspace, now_unix_ns,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::rpc::{
    ACCEPT_GARBAGE_ARGS, ACCEPT_PROC_UNAVAIL, ACCEPT_PROG_UNAVAIL,
    ACCEPT_SUCCESS, MOUNT_PROG, MOUNT_VERS, MOUNTPROC3_DUMP, MOUNTPROC3_EXPORT, MOUNTPROC3_MNT,
    MOUNTPROC3_NULL, MOUNTPROC3_UMNT, MOUNTPROC3_UMNTALL, NFS_PROG, NFS_VERS, PMAP_PROG, PMAP_VERS,
    PMAPPROC_DUMP, PMAPPROC_GETPORT, PMAPPROC_NULL, RPC_VERSION, RpcCall,
    encode_accepted_reply, encode_prog_mismatch_reply, encode_rpc_mismatch_reply, read_rpc_record,
    write_rpc_record,
};
use super::xdr::{XdrDecoder, XdrEncoder};
use crate::mount::{MountAdapter, MountRequest};

pub const NFS3_OK: u32 = 0;
pub const NFS3ERR_PERM: u32 = 1;
pub const NFS3ERR_NOENT: u32 = 2;
pub const NFS3ERR_IO: u32 = 5;
pub const NFS3ERR_ACCES: u32 = 13;
pub const NFS3ERR_EXIST: u32 = 17;
pub const NFS3ERR_NOTDIR: u32 = 20;
pub const NFS3ERR_ISDIR: u32 = 21;
pub const NFS3ERR_INVAL: u32 = 22;
pub const NFS3ERR_NOSPC: u32 = 28;
pub const NFS3ERR_ROFS: u32 = 30;
pub const NFS3ERR_MLINK: u32 = 31;
pub const NFS3ERR_NOTEMPTY: u32 = 66;
pub const NFS3ERR_STALE: u32 = 70;
pub const NFS3ERR_BADHANDLE: u32 = 10001;
pub const NFS3ERR_NOT_SYNC: u32 = 10002;
pub const NFS3ERR_BAD_COOKIE: u32 = 10003;
pub const NFS3ERR_NOTSUPP: u32 = 10004;
pub const NFS3ERR_JUKEBOX: u32 = 10008;

pub const NFSPROC3_NULL: u32 = 0;
pub const NFSPROC3_GETATTR: u32 = 1;
pub const NFSPROC3_SETATTR: u32 = 2;
pub const NFSPROC3_LOOKUP: u32 = 3;
pub const NFSPROC3_ACCESS: u32 = 4;
pub const NFSPROC3_READLINK: u32 = 5;
pub const NFSPROC3_READ: u32 = 6;
pub const NFSPROC3_WRITE: u32 = 7;
pub const NFSPROC3_CREATE: u32 = 8;
pub const NFSPROC3_MKDIR: u32 = 9;
pub const NFSPROC3_SYMLINK: u32 = 10;
pub const NFSPROC3_MKNOD: u32 = 11;
pub const NFSPROC3_REMOVE: u32 = 12;
pub const NFSPROC3_RMDIR: u32 = 13;
pub const NFSPROC3_RENAME: u32 = 14;
pub const NFSPROC3_LINK: u32 = 15;
pub const NFSPROC3_READDIR: u32 = 16;
pub const NFSPROC3_READDIRPLUS: u32 = 17;
pub const NFSPROC3_FSSTAT: u32 = 18;
pub const NFSPROC3_FSINFO: u32 = 19;
pub const NFSPROC3_PATHCONF: u32 = 20;
pub const NFSPROC3_COMMIT: u32 = 21;

pub const ACCESS3_READ: u32 = 0x0001;
pub const ACCESS3_LOOKUP: u32 = 0x0002;
pub const ACCESS3_MODIFY: u32 = 0x0004;
pub const ACCESS3_EXTEND: u32 = 0x0008;
pub const ACCESS3_DELETE: u32 = 0x0010;
pub const ACCESS3_EXECUTE: u32 = 0x0020;

pub const UNSTABLE: u32 = 0;
pub const DATA_SYNC: u32 = 1;
pub const FILE_SYNC: u32 = 2;

const FH_MAGIC: [u8; 8] = *b"HOOPAFH3";
const WRITE_VERF: [u8; 8] = *b"HFSVERF1";
const COOKIE_VERF: [u8; 8] = [0; 8];

pub fn fs_err_to_nfs3(err: &FsError) -> u32 {
    match err {
        FsError::StaleEpoch => NFS3ERR_STALE,
        FsError::NotFound => NFS3ERR_NOENT,
        FsError::AlreadyExists => NFS3ERR_EXIST,
        FsError::NotEmpty => NFS3ERR_NOTEMPTY,
        FsError::NotADirectory => NFS3ERR_NOTDIR,
        FsError::IsADirectory => NFS3ERR_ISDIR,
        FsError::PermissionDenied(_)
        | FsError::NamespaceEscape(_)
        | FsError::CapabilityUnsupported(_) => NFS3ERR_ACCES,
        FsError::NoSpace | FsError::QuotaExceeded(_) => NFS3ERR_NOSPC,
        FsError::TooManyLinks => NFS3ERR_MLINK,
        FsError::NotSupported => NFS3ERR_NOTSUPP,
        FsError::RateLimited(_) | FsError::WouldBlock(_) => NFS3ERR_JUKEBOX,
        FsError::InvalidArgument(_)
        | FsError::PortabilityViolation(_)
        | FsError::RenameCycle => NFS3ERR_INVAL,
        _ => NFS3ERR_IO,
    }
}

#[derive(Debug, Clone)]
pub struct NfsV3Config {
    pub bind_addr: SocketAddr,
    pub export_path: String,
    pub read_only: bool,
    pub default_uid: u32,
    pub default_gid: u32,
}

impl Default for NfsV3Config {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            export_path: "/hoopafs".to_string(),
            read_only: false,
            default_uid: 1000,
            default_gid: 1000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct NfsFh {
    branch_id: BranchId,
    epoch: BranchEpoch,
    inode_id: InodeId,
}

impl NfsFh {
    fn encode(&self) -> [u8; 32] {
        let mut out = [0u8; 32];
        out[..8].copy_from_slice(&FH_MAGIC);
        out[8..16].copy_from_slice(&self.branch_id.0.to_be_bytes());
        out[16..24].copy_from_slice(&self.epoch.0.to_be_bytes());
        out[24..32].copy_from_slice(&self.inode_id.0.to_be_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self, u32> {
        if bytes.len() != 32 || bytes[..8] != FH_MAGIC {
            return Err(NFS3ERR_BADHANDLE);
        }
        let branch_id = BranchId(u64::from_be_bytes(bytes[8..16].try_into().unwrap()));
        let epoch = BranchEpoch(u64::from_be_bytes(bytes[16..24].try_into().unwrap()));
        let inode_id = InodeId(u64::from_be_bytes(bytes[24..32].try_into().unwrap()));
        Ok(Self {
            branch_id,
            epoch,
            inode_id,
        })
    }
}

struct NfsState {
    core: Arc<HoopaCore>,
    provider: Arc<dyn FilesystemProvider>,
    ws: Workspace,
    sess: Session,
    cfg: NfsV3Config,
    port: u16,
    current_epoch: AtomicU64,
    open_handles: Mutex<HashMap<(InodeId, bool), (HandleId, BranchEpoch)>>,
    mounts: Mutex<Vec<String>>,
}

impl NfsState {
    fn live_epoch(&self) -> FsResult<BranchEpoch> {
        let b = self
            .core
            .meta()
            .get_branch(self.ws.branch_id)?
            .ok_or(FsError::NotFound)?;
        self.current_epoch.store(b.epoch.0, Ordering::Release);
        Ok(b.epoch)
    }

    fn validate_fh(&self, raw: &[u8]) -> Result<NfsFh, u32> {
        let fh = NfsFh::decode(raw)?;
        if fh.branch_id != self.ws.branch_id {
            return Err(NFS3ERR_STALE);
        }
        let live = self.live_epoch().map_err(|e| fs_err_to_nfs3(&e))?;
        if fh.epoch != live {
            return Err(NFS3ERR_STALE);
        }
        Ok(fh)
    }

    fn make_fh(&self, epoch: BranchEpoch, inode_id: InodeId) -> [u8; 32] {
        NfsFh {
            branch_id: self.ws.branch_id,
            epoch,
            inode_id,
        }
        .encode()
    }

    fn acquire_handle(&self, inode_id: InodeId, writable: bool, epoch: BranchEpoch) -> FsResult<HandleId> {
        let mut guard = self.open_handles.lock();
        if !writable {
            if let Some(&(hid, ep)) = guard.get(&(inode_id, true)) {
                if ep == epoch {
                    return Ok(hid);
                }
            }
        }
        if let Some(&(hid, ep)) = guard.get(&(inode_id, writable)) {
            if ep == epoch {
                return Ok(hid);
            }
            let _ = self
                .provider
                .close_scoped(&self.ws, &self.sess, hid, now_unix_ns());
            guard.remove(&(inode_id, writable));
        }

        let flags = OpenFlags {
            read: true,
            write: writable,
            create: false,
            exclusive: false,
            truncate: false,
            append: false,
        };
        let handle =
            self.provider
                .open_inode(&self.ws, &self.sess, inode_id, flags, now_unix_ns())?;
        guard.insert((inode_id, writable), (handle.id, handle.branch_epoch));
        Ok(handle.id)
    }

    fn release_inode_handles(&self, inode_id: InodeId) {
        let now = now_unix_ns();
        let mut guard = self.open_handles.lock();
        for writable in [false, true] {
            if let Some((hid, _)) = guard.remove(&(inode_id, writable)) {
                let _ = self.provider.flush_scoped(&self.ws, &self.sess, hid, now);
                let _ = self.provider.close_scoped(&self.ws, &self.sess, hid, now);
            }
        }
    }

    fn close_all_handles(&self) {
        let now = now_unix_ns();
        let drained: Vec<(HandleId, BranchEpoch)> = {
            let mut guard = self.open_handles.lock();
            guard.drain().map(|(_, v)| v).collect()
        };
        for (hid, _) in drained {
            let _ = self.provider.flush_scoped(&self.ws, &self.sess, hid, now);
            let _ = self.provider.close_scoped(&self.ws, &self.sess, hid, now);
        }
    }

    fn invalidate_branch(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        if branch_id == self.ws.branch_id {
            self.current_epoch.store(new_epoch.0, Ordering::Release);
            self.close_all_handles();
        }
    }

    fn stat_inode_effective(&self, ino: InodeId) -> FsResult<FileStat> {
        let maybe_hid = {
            let guard = self.open_handles.lock();
            guard
                .get(&(ino, true))
                .or_else(|| guard.get(&(ino, false)))
                .map(|&(hid, _)| hid)
        };
        if let Some(hid) = maybe_hid {
            if let Ok(st) = self.provider.stat_handle_scoped(&self.ws, &self.sess, hid) {
                return Ok(st);
            }
        }
        self.provider.stat_inode(&self.ws, &self.sess, ino)
    }

    fn encode_fattr3(&self, enc: &mut XdrEncoder, st: &FileStat) {
        let ftype = match st.kind {
            NodeKind::File => 1u32,
            NodeKind::Dir => 2u32,
            NodeKind::Symlink => 5u32,
        };
        let uid = if st.uid == 0 { self.cfg.default_uid } else { st.uid };
        let gid = if st.gid == 0 { self.cfg.default_gid } else { st.gid };
        enc.write_u32(ftype);
        enc.write_u32(st.mode & 0o7777);
        enc.write_u32(st.nlink.max(1));
        enc.write_u32(uid);
        enc.write_u32(gid);
        enc.write_u64(st.size);
        enc.write_u64(st.blocks.saturating_mul(512));
        enc.write_u32(0); // specdata major
        enc.write_u32(0); // specdata minor
        enc.write_u64(self.ws.volume_id.0);
        enc.write_u64(st.id.0);
        encode_nfstime3(enc, st.atime_ns);
        encode_nfstime3(enc, st.mtime_ns);
        encode_nfstime3(enc, st.ctime_ns);
    }

    fn encode_post_op_attr(&self, enc: &mut XdrEncoder, st: Option<&FileStat>) {
        match st {
            Some(s) => {
                enc.write_bool(true);
                self.encode_fattr3(enc, s);
            }
            None => enc.write_bool(false),
        }
    }

    fn encode_wcc_data(
        &self,
        enc: &mut XdrEncoder,
        pre: Option<&FileStat>,
        post: Option<&FileStat>,
    ) {
        match pre {
            Some(s) => {
                enc.write_bool(true);
                enc.write_u64(s.size);
                encode_nfstime3(enc, s.mtime_ns);
                encode_nfstime3(enc, s.ctime_ns);
            }
            None => enc.write_bool(false),
        }
        self.encode_post_op_attr(enc, post);
    }

    fn dispatch_rpc(&self, frame: &[u8]) -> Vec<u8> {
        let call = match RpcCall::decode(frame) {
            Ok(c) => c,
            Err(_) => return encode_accepted_reply(0, ACCEPT_GARBAGE_ARGS, &[]),
        };
        if call.rpc_vers != RPC_VERSION {
            return encode_rpc_mismatch_reply(call.xid);
        }
        match call.prog {
            PMAP_PROG => {
                if call.vers != PMAP_VERS {
                    return encode_prog_mismatch_reply(call.xid, PMAP_VERS, PMAP_VERS);
                }
                self.handle_portmap(&call)
            }
            MOUNT_PROG => {
                if call.vers != MOUNT_VERS {
                    return encode_prog_mismatch_reply(call.xid, MOUNT_VERS, MOUNT_VERS);
                }
                self.handle_mount(&call)
            }
            NFS_PROG => {
                if call.vers != NFS_VERS {
                    return encode_prog_mismatch_reply(call.xid, NFS_VERS, NFS_VERS);
                }
                self.handle_nfs(&call)
            }
            _ => encode_accepted_reply(call.xid, ACCEPT_PROG_UNAVAIL, &[]),
        }
    }

    fn handle_portmap(&self, call: &RpcCall<'_>) -> Vec<u8> {
        match call.proc_num {
            PMAPPROC_NULL => encode_accepted_reply(call.xid, ACCEPT_SUCCESS, &[]),
            PMAPPROC_GETPORT => {
                let mut dec = XdrDecoder::new(call.args);
                let Ok(prog) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(_vers) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(prot) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(_port) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                // IPPROTO_TCP = 6
                let out_port = if prot == 6 && (prog == NFS_PROG || prog == MOUNT_PROG || prog == PMAP_PROG) {
                    u32::from(self.port)
                } else {
                    0
                };
                let mut enc = XdrEncoder::with_capacity(4);
                enc.write_u32(out_port);
                encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice())
            }
            PMAPPROC_DUMP => {
                let mut enc = XdrEncoder::new();
                for (prog, vers) in [(PMAP_PROG, PMAP_VERS), (MOUNT_PROG, MOUNT_VERS), (NFS_PROG, NFS_VERS)] {
                    enc.write_bool(true);
                    enc.write_u32(prog);
                    enc.write_u32(vers);
                    enc.write_u32(6); // TCP
                    enc.write_u32(u32::from(self.port));
                }
                enc.write_bool(false);
                encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice())
            }
            _ => encode_accepted_reply(call.xid, ACCEPT_PROC_UNAVAIL, &[]),
        }
    }

    fn handle_mount(&self, call: &RpcCall<'_>) -> Vec<u8> {
        match call.proc_num {
            MOUNTPROC3_NULL => encode_accepted_reply(call.xid, ACCEPT_SUCCESS, &[]),
            MOUNTPROC3_MNT => {
                let mut dec = XdrDecoder::new(call.args);
                let Ok(dirpath) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let mut enc = XdrEncoder::new();
                let norm_req = dirpath.trim_end_matches('/');
                let norm_exp = self.cfg.export_path.trim_end_matches('/');
                if norm_req != norm_exp && dirpath != "/" {
                    enc.write_u32(NFS3ERR_NOENT);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let epoch = match self.live_epoch() {
                    Ok(ep) => ep,
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                self.mounts.lock().push(dirpath);
                let fh = self.make_fh(epoch, self.ws.namespace.root_inode);
                enc.write_u32(0); // MNT3_OK
                enc.write_opaque(&fh);
                enc.write_u32(2); // auth flavors count
                enc.write_u32(0); // AUTH_NONE
                enc.write_u32(1); // AUTH_SYS
                encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice())
            }
            MOUNTPROC3_DUMP => {
                let mut enc = XdrEncoder::new();
                for m in self.mounts.lock().iter() {
                    enc.write_bool(true);
                    enc.write_string("127.0.0.1");
                    enc.write_string(m);
                }
                enc.write_bool(false);
                encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice())
            }
            MOUNTPROC3_UMNT => {
                let mut dec = XdrDecoder::new(call.args);
                if let Ok(dirpath) = dec.read_string() {
                    let mut guard = self.mounts.lock();
                    if let Some(pos) = guard.iter().position(|p| p == &dirpath) {
                        guard.remove(pos);
                    }
                }
                encode_accepted_reply(call.xid, ACCEPT_SUCCESS, &[])
            }
            MOUNTPROC3_UMNTALL => {
                self.mounts.lock().clear();
                encode_accepted_reply(call.xid, ACCEPT_SUCCESS, &[])
            }
            MOUNTPROC3_EXPORT => {
                let mut enc = XdrEncoder::new();
                enc.write_bool(true);
                enc.write_string(&self.cfg.export_path);
                enc.write_bool(true);
                enc.write_string("127.0.0.1");
                enc.write_bool(false);
                enc.write_bool(false);
                encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice())
            }
            _ => encode_accepted_reply(call.xid, ACCEPT_PROC_UNAVAIL, &[]),
        }
    }

    fn handle_nfs(&self, call: &RpcCall<'_>) -> Vec<u8> {
        let mut dec = XdrDecoder::new(call.args);
        let mut enc = XdrEncoder::new();
        match call.proc_num {
            NFSPROC3_NULL => {}
            NFSPROC3_GETATTR => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                match self.validate_fh(raw_fh).and_then(|fh| {
                    self.stat_inode_effective(fh.inode_id)
                        .map_err(|e| fs_err_to_nfs3(&e))
                }) {
                    Ok(st) => {
                        enc.write_u32(NFS3_OK);
                        self.encode_fattr3(&mut enc, &st);
                    }
                    Err(status) => enc.write_u32(status),
                }
            }
            NFSPROC3_SETATTR => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok((attr, new_size)) = decode_sattr3(&mut dec) else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(guard_ctime) = decode_guard3(&mut dec) else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre = self.stat_inode_effective(fh.inode_id).ok();
                if let (Some(expected_ctime), Some(ref p)) = (guard_ctime, pre.as_ref()) {
                    if p.ctime_ns / 1_000_000_000 != expected_ctime.0 as u64
                        || (p.ctime_ns % 1_000_000_000) as u32 != expected_ctime.1
                    {
                        enc.write_u32(NFS3ERR_NOT_SYNC);
                        self.encode_wcc_data(&mut enc, pre.as_ref(), pre.as_ref());
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                }
                if new_size.is_some() {
                    self.release_inode_handles(fh.inode_id);
                }
                match self.provider.setattr_inode(
                    &self.ws,
                    &self.sess,
                    fh.inode_id,
                    attr,
                    new_size,
                    now_unix_ns(),
                ) {
                    Ok(post) => {
                        enc.write_u32(NFS3_OK);
                        self.encode_wcc_data(&mut enc, pre.as_ref(), Some(&post));
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre.as_ref(), post.as_ref());
                    }
                }
            }
            NFSPROC3_LOOKUP => {
                let Ok(dir_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let fh = match self.validate_fh(dir_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let dir_stat = self.stat_inode_effective(fh.inode_id).ok();
                match self
                    .provider
                    .lookup_child(&self.ws, &self.sess, fh.inode_id, &name)
                {
                    Ok(child_ino) => {
                        let child_stat = self.stat_inode_effective(child_ino).ok();
                        let child_fh = self.make_fh(fh.epoch, child_ino);
                        enc.write_u32(NFS3_OK);
                        enc.write_opaque(&child_fh);
                        self.encode_post_op_attr(&mut enc, child_stat.as_ref());
                        self.encode_post_op_attr(&mut enc, dir_stat.as_ref());
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        self.encode_post_op_attr(&mut enc, dir_stat.as_ref());
                    }
                }
            }
            NFSPROC3_ACCESS => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(requested) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                match self.stat_inode_effective(fh.inode_id) {
                    Ok(st) => {
                        let mut granted = 0u32;
                        if self.ws.capabilities.read {
                            granted |= requested & (ACCESS3_READ | ACCESS3_LOOKUP | ACCESS3_EXECUTE);
                        }
                        if !self.cfg.read_only && self.ws.capabilities.write {
                            granted |= requested & (ACCESS3_MODIFY | ACCESS3_EXTEND);
                        }
                        if !self.cfg.read_only && self.ws.capabilities.delete {
                            granted |= requested & ACCESS3_DELETE;
                        }
                        enc.write_u32(NFS3_OK);
                        self.encode_post_op_attr(&mut enc, Some(&st));
                        enc.write_u32(granted);
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        self.encode_post_op_attr(&mut enc, None);
                    }
                }
            }
            NFSPROC3_READLINK => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let st = self.stat_inode_effective(fh.inode_id).ok();
                match self
                    .provider
                    .readlink_inode(&self.ws, &self.sess, fh.inode_id)
                {
                    Ok(target) => {
                        enc.write_u32(NFS3_OK);
                        self.encode_post_op_attr(&mut enc, st.as_ref());
                        enc.write_string(&target);
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        self.encode_post_op_attr(&mut enc, st.as_ref());
                    }
                }
            }
            NFSPROC3_READ => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(offset) = dec.read_u64() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(count) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let res = self
                    .acquire_handle(fh.inode_id, false, fh.epoch)
                    .and_then(|hid| {
                        let data = self.provider.read_at_scoped(
                            &self.ws,
                            &self.sess,
                            hid,
                            offset,
                            count as usize,
                        )?;
                        let st = self.provider.stat_handle_scoped(&self.ws, &self.sess, hid)?;
                        Ok((data, st))
                    });
                match res {
                    Ok((data, st)) => {
                        let eof = offset.saturating_add(data.len() as u64) >= st.size
                            || data.len() < count as usize;
                        enc.write_u32(NFS3_OK);
                        self.encode_post_op_attr(&mut enc, Some(&st));
                        enc.write_u32(data.len() as u32);
                        enc.write_bool(eof);
                        enc.write_opaque(&data);
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let st = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_post_op_attr(&mut enc, st.as_ref());
                    }
                }
            }
            NFSPROC3_WRITE => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(offset) = dec.read_u64() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(count) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(stable) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(data) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre = self.stat_inode_effective(fh.inode_id).ok();
                let write_len = data.len().min(count as usize);
                let res = self
                    .acquire_handle(fh.inode_id, true, fh.epoch)
                    .and_then(|hid| {
                        let n = self.provider.write_at_scoped(
                            &self.ws,
                            &self.sess,
                            hid,
                            offset,
                            &data[..write_len],
                        )?;
                        let committed = if stable == UNSTABLE {
                            UNSTABLE
                        } else {
                            self.provider.fsync_scoped(
                                &self.ws,
                                &self.sess,
                                hid,
                                now_unix_ns(),
                            )?;
                            FILE_SYNC
                        };
                        let post = self.provider.stat_handle_scoped(&self.ws, &self.sess, hid)?;
                        Ok((n, committed, post))
                    });
                match res {
                    Ok((n, committed, post)) => {
                        enc.write_u32(NFS3_OK);
                        self.encode_wcc_data(&mut enc, pre.as_ref(), Some(&post));
                        enc.write_u32(n as u32);
                        enc.write_u32(committed);
                        enc.write_opaque_fixed(&WRITE_VERF);
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre.as_ref(), post.as_ref());
                    }
                }
            }
            NFSPROC3_CREATE => {
                let Ok(dir_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(how) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let (attr, size_opt) = match how {
                    0 | 1 => {
                        let Ok(pair) = decode_sattr3(&mut dec) else {
                            return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                        };
                        pair
                    }
                    2 => {
                        let Ok(_verf) = dec.read_opaque_fixed(8) else {
                            return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                        };
                        (SetAttr::default(), None)
                    }
                    _ => return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]),
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(dir_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre_dir = self.stat_inode_effective(fh.inode_id).ok();
                let now = now_unix_ns();
                let mode = attr.mode.unwrap_or(0o644);
                let create_res = if how == 0 {
                    // UNCHECKED: create or reuse existing
                    match self.provider.create_in_dir(
                        &self.ws,
                        &self.sess,
                        fh.inode_id,
                        &name,
                        mode,
                        now,
                    ) {
                        Ok(ino) => Ok(ino),
                        Err(FsError::AlreadyExists) => (|| -> FsResult<InodeId> {
                            let existing = self.provider.lookup_child(
                                &self.ws,
                                &self.sess,
                                fh.inode_id,
                                &name,
                            )?;
                            if size_opt.is_some()
                                || attr.mode.is_some()
                                || attr.mtime_ns.is_some()
                                || attr.atime_ns.is_some()
                            {
                                self.release_inode_handles(existing);
                                let _ = self.provider.setattr_inode(
                                    &self.ws,
                                    &self.sess,
                                    existing,
                                    attr,
                                    size_opt,
                                    now,
                                )?;
                            }
                            Ok(existing)
                        })(),
                        Err(e) => Err(e),
                    }
                } else {
                    self.provider.create_in_dir(
                        &self.ws,
                        &self.sess,
                        fh.inode_id,
                        &name,
                        mode,
                        now,
                    )
                };
                match create_res {
                    Ok(child_ino) => {
                        let child_stat = self.stat_inode_effective(child_ino).ok();
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        let child_fh = self.make_fh(fh.epoch, child_ino);
                        enc.write_u32(NFS3_OK);
                        enc.write_bool(true);
                        enc.write_opaque(&child_fh);
                        self.encode_post_op_attr(&mut enc, child_stat.as_ref());
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                }
            }
            NFSPROC3_MKDIR => {
                let Ok(dir_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok((attr, _)) = decode_sattr3(&mut dec) else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(dir_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre_dir = self.stat_inode_effective(fh.inode_id).ok();
                match self.provider.mkdir_in_dir(
                    &self.ws,
                    &self.sess,
                    fh.inode_id,
                    &name,
                    attr.mode.unwrap_or(0o755),
                    now_unix_ns(),
                ) {
                    Ok(child_ino) => {
                        let child_stat = self.stat_inode_effective(child_ino).ok();
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        let child_fh = self.make_fh(fh.epoch, child_ino);
                        enc.write_u32(NFS3_OK);
                        enc.write_bool(true);
                        enc.write_opaque(&child_fh);
                        self.encode_post_op_attr(&mut enc, child_stat.as_ref());
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                }
            }
            NFSPROC3_SYMLINK => {
                let Ok(dir_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok((_attr, _)) = decode_sattr3(&mut dec) else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(target) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(dir_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre_dir = self.stat_inode_effective(fh.inode_id).ok();
                match self.provider.symlink_in_dir(
                    &self.ws,
                    &self.sess,
                    fh.inode_id,
                    &name,
                    &target,
                    now_unix_ns(),
                ) {
                    Ok(child_ino) => {
                        let child_stat = self.stat_inode_effective(child_ino).ok();
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        let child_fh = self.make_fh(fh.epoch, child_ino);
                        enc.write_u32(NFS3_OK);
                        enc.write_bool(true);
                        enc.write_opaque(&child_fh);
                        self.encode_post_op_attr(&mut enc, child_stat.as_ref());
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                }
            }
            NFSPROC3_MKNOD => {
                enc.write_u32(NFS3ERR_NOTSUPP);
                self.encode_wcc_data(&mut enc, None, None);
            }
            NFSPROC3_REMOVE => {
                let Ok(dir_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(dir_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre_dir = self.stat_inode_effective(fh.inode_id).ok();
                if let Ok(child_ino) =
                    self.provider
                        .lookup_child(&self.ws, &self.sess, fh.inode_id, &name)
                {
                    self.release_inode_handles(child_ino);
                }
                match self
                    .provider
                    .unlink_in_dir(&self.ws, &self.sess, fh.inode_id, &name)
                {
                    Ok(()) => {
                        enc.write_u32(NFS3_OK);
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                }
            }
            NFSPROC3_RMDIR => {
                let Ok(dir_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(dir_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre_dir = self.stat_inode_effective(fh.inode_id).ok();
                match self
                    .provider
                    .rmdir_in_dir(&self.ws, &self.sess, fh.inode_id, &name)
                {
                    Ok(()) => {
                        enc.write_u32(NFS3_OK);
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post_dir = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                }
            }
            NFSPROC3_RENAME => {
                let Ok(from_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(from_name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(to_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(to_name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let from_fh = match self.validate_fh(from_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let to_fh = match self.validate_fh(to_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre_from = self.stat_inode_effective(from_fh.inode_id).ok();
                let pre_to = self.stat_inode_effective(to_fh.inode_id).ok();
                match self.provider.rename_in_dir(
                    &self.ws,
                    &self.sess,
                    from_fh.inode_id,
                    &from_name,
                    to_fh.inode_id,
                    &to_name,
                ) {
                    Ok(()) => {
                        enc.write_u32(NFS3_OK);
                        let post_from = self.stat_inode_effective(from_fh.inode_id).ok();
                        let post_to = self.stat_inode_effective(to_fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_from.as_ref(), post_from.as_ref());
                        self.encode_wcc_data(&mut enc, pre_to.as_ref(), post_to.as_ref());
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post_from = self.stat_inode_effective(from_fh.inode_id).ok();
                        let post_to = self.stat_inode_effective(to_fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_from.as_ref(), post_from.as_ref());
                        self.encode_wcc_data(&mut enc, pre_to.as_ref(), post_to.as_ref());
                    }
                }
            }
            NFSPROC3_LINK => {
                let Ok(file_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(dir_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(name) = dec.read_string() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_post_op_attr(&mut enc, None);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let file_fh = match self.validate_fh(file_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let dir_fh = match self.validate_fh(dir_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre_dir = self.stat_inode_effective(dir_fh.inode_id).ok();
                match self.provider.link_in_dir(
                    &self.ws,
                    &self.sess,
                    file_fh.inode_id,
                    dir_fh.inode_id,
                    &name,
                ) {
                    Ok(file_stat) => {
                        enc.write_u32(NFS3_OK);
                        self.encode_post_op_attr(&mut enc, Some(&file_stat));
                        let post_dir = self.stat_inode_effective(dir_fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let fst = self.stat_inode_effective(file_fh.inode_id).ok();
                        let post_dir = self.stat_inode_effective(dir_fh.inode_id).ok();
                        self.encode_post_op_attr(&mut enc, fst.as_ref());
                        self.encode_wcc_data(&mut enc, pre_dir.as_ref(), post_dir.as_ref());
                    }
                }
            }
            NFSPROC3_READDIR | NFSPROC3_READDIRPLUS => {
                let plus = call.proc_num == NFSPROC3_READDIRPLUS;
                let Ok(dir_fh_raw) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(cookie_idx) = dec.read_u64() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(cookieverf) = dec.read_opaque_fixed(8) else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(dircount) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let maxcount = if plus {
                    let Ok(mc) = dec.read_u32() else {
                        return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                    };
                    mc
                } else {
                    dircount
                };
                if cookie_idx != 0 && cookieverf != COOKIE_VERF {
                    enc.write_u32(NFS3ERR_BAD_COOKIE);
                    self.encode_post_op_attr(&mut enc, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(dir_fh_raw) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let dir_stat = match self.stat_inode_effective(fh.inode_id) {
                    Ok(s) => s,
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let mut entries = vec![
                    (".".to_string(), fh.inode_id),
                    ("..".to_string(), self.ws.namespace.root_inode),
                ];
                let mut rc_cookie: Option<ReaddirCookie> = None;
                loop {
                    match self.provider.readdir_inode(
                        &self.ws,
                        &self.sess,
                        fh.inode_id,
                        rc_cookie.as_ref(),
                        1024,
                    ) {
                        Ok(page) => {
                            for d in page.entries {
                                entries.push((d.name, d.inode_id));
                            }
                            match page.next_cookie {
                                Some(c) => rc_cookie = Some(c),
                                None => break,
                            }
                        }
                        Err(e) => {
                            enc.write_u32(fs_err_to_nfs3(&e));
                            self.encode_post_op_attr(&mut enc, Some(&dir_stat));
                            return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                        }
                    }
                }
                enc.write_u32(NFS3_OK);
                self.encode_post_op_attr(&mut enc, Some(&dir_stat));
                enc.write_opaque_fixed(&COOKIE_VERF);

                let budget = (maxcount as usize).max(512);
                let total = entries.len();
                let start = cookie_idx as usize;
                let mut sent = 0usize;
                for (offset, (name, ino)) in entries.into_iter().enumerate().skip(start) {
                    let est = if plus { 180 + name.len() } else { 32 + name.len() };
                    if sent > 0 && enc.len() + est > budget {
                        break;
                    }
                    enc.write_bool(true);
                    enc.write_u64(ino.0);
                    enc.write_string(&name);
                    enc.write_u64((offset + 1) as u64);
                    if plus {
                        let st = self.stat_inode_effective(ino).ok();
                        self.encode_post_op_attr(&mut enc, st.as_ref());
                        let child_fh = self.make_fh(fh.epoch, ino);
                        enc.write_bool(true);
                        enc.write_opaque(&child_fh);
                    }
                    sent += 1;
                }
                enc.write_bool(false);
                enc.write_bool(start.saturating_add(sent) >= total);
            }
            NFSPROC3_FSSTAT => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let st = self.stat_inode_effective(fh.inode_id).ok();
                let cap = self.core.blob().capacity_stats();
                let free = cap.total_capacity_bytes.saturating_sub(cap.used_bytes);
                let avail = cap.user_available_bytes();
                enc.write_u32(NFS3_OK);
                self.encode_post_op_attr(&mut enc, st.as_ref());
                enc.write_u64(cap.total_capacity_bytes);
                enc.write_u64(free);
                enc.write_u64(avail);
                enc.write_u64(1_000_000);
                enc.write_u64(999_000);
                enc.write_u64(999_000);
                enc.write_u32(0); // invarsec
            }
            NFSPROC3_FSINFO => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let st = self.stat_inode_effective(fh.inode_id).ok();
                enc.write_u32(NFS3_OK);
                self.encode_post_op_attr(&mut enc, st.as_ref());
                enc.write_u32(64 * 1024); // rtmax
                enc.write_u32(64 * 1024); // rtpref
                enc.write_u32(4096); // rtmult
                enc.write_u32(64 * 1024); // wtmax
                enc.write_u32(64 * 1024); // wtpref
                enc.write_u32(4096); // wtmult
                enc.write_u32(16 * 1024); // dtpref
                enc.write_u64(u64::MAX / 2); // maxfilesize
                enc.write_u32(0); // time_delta.sec
                enc.write_u32(1); // time_delta.nsec
                // FSF3_LINK (0x1) | FSF3_SYMLINK (0x2) | FSF3_HOMOGENEOUS (0x8) | FSF3_CANSETTIME (0x10)
                enc.write_u32(0x1 | 0x2 | 0x8 | 0x10);
            }
            NFSPROC3_PATHCONF => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_post_op_attr(&mut enc, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let st = self.stat_inode_effective(fh.inode_id).ok();
                enc.write_u32(NFS3_OK);
                self.encode_post_op_attr(&mut enc, st.as_ref());
                enc.write_u32(1024); // linkmax
                enc.write_u32(255); // name_max
                enc.write_bool(true); // no_trunc
                enc.write_bool(false); // chown_restricted
                enc.write_bool(false); // case_insensitive
                enc.write_bool(true); // case_preserving
            }
            NFSPROC3_COMMIT => {
                let Ok(raw_fh) = dec.read_opaque() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(_offset) = dec.read_u64() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                let Ok(_count) = dec.read_u32() else {
                    return encode_accepted_reply(call.xid, ACCEPT_GARBAGE_ARGS, &[]);
                };
                if self.cfg.read_only {
                    enc.write_u32(NFS3ERR_ROFS);
                    self.encode_wcc_data(&mut enc, None, None);
                    return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                }
                let fh = match self.validate_fh(raw_fh) {
                    Ok(f) => f,
                    Err(st) => {
                        enc.write_u32(st);
                        self.encode_wcc_data(&mut enc, None, None);
                        return encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice());
                    }
                };
                let pre = self.stat_inode_effective(fh.inode_id).ok();
                let now = now_unix_ns();
                let res = self
                    .core
                    .fast_path()
                    .flush_inode(
                        self.ws.branch_id,
                        fh.epoch,
                        self.ws.id,
                        fh.inode_id,
                        true,
                        now,
                    )
                    .and_then(|()| self.core.txg().fsync_barrier(self.ws.branch_id));
                match res {
                    Ok(_) => {
                        let post = self.stat_inode_effective(fh.inode_id).ok();
                        enc.write_u32(NFS3_OK);
                        self.encode_wcc_data(&mut enc, pre.as_ref(), post.as_ref());
                        enc.write_opaque_fixed(&WRITE_VERF);
                    }
                    Err(e) => {
                        enc.write_u32(fs_err_to_nfs3(&e));
                        let post = self.stat_inode_effective(fh.inode_id).ok();
                        self.encode_wcc_data(&mut enc, pre.as_ref(), post.as_ref());
                    }
                }
            }
            _ => return encode_accepted_reply(call.xid, ACCEPT_PROC_UNAVAIL, &[]),
        }
        encode_accepted_reply(call.xid, ACCEPT_SUCCESS, enc.as_slice())
    }
}

fn encode_nfstime3(enc: &mut XdrEncoder, ns: u64) {
    enc.write_u32((ns / 1_000_000_000) as u32);
    enc.write_u32((ns % 1_000_000_000) as u32);
}

fn decode_nfstime3(dec: &mut XdrDecoder<'_>) -> FsResult<u64> {
    let sec = dec.read_u32()? as u64;
    let nsec = dec.read_u32()? as u64;
    Ok(sec.saturating_mul(1_000_000_000).saturating_add(nsec))
}

fn decode_sattr3(dec: &mut XdrDecoder<'_>) -> FsResult<(SetAttr, Option<u64>)> {
    let mut attr = SetAttr::default();
    if dec.read_bool()? {
        attr.mode = Some(dec.read_u32()?);
    }
    if dec.read_bool()? {
        attr.uid = Some(dec.read_u32()?);
    }
    if dec.read_bool()? {
        attr.gid = Some(dec.read_u32()?);
    }
    let size = if dec.read_bool()? {
        Some(dec.read_u64()?)
    } else {
        None
    };
    let now = now_unix_ns();
    attr.atime_ns = match dec.read_u32()? {
        0 => None,
        1 => Some(now),
        2 => Some(decode_nfstime3(dec)?),
        other => {
            return Err(FsError::InvalidArgument(format!(
                "invalid sattr3 set_atime {}",
                other
            )));
        }
    };
    attr.mtime_ns = match dec.read_u32()? {
        0 => None,
        1 => Some(now),
        2 => Some(decode_nfstime3(dec)?),
        other => {
            return Err(FsError::InvalidArgument(format!(
                "invalid sattr3 set_mtime {}",
                other
            )));
        }
    };
    Ok((attr, size))
}

fn decode_guard3(dec: &mut XdrDecoder<'_>) -> FsResult<Option<(u32, u32)>> {
    if dec.read_bool()? {
        let sec = dec.read_u32()?;
        let nsec = dec.read_u32()?;
        Ok(Some((sec, nsec)))
    } else {
        Ok(None)
    }
}

struct NfsRollbackHook {
    state: Arc<NfsState>,
}

impl InvalidationHook for NfsRollbackHook {
    fn on_branch_rollback(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        self.state.invalidate_branch(branch_id, new_epoch);
    }
}

/// Pure-Rust TCP loopback NFSv3 + MOUNTv3 + PORTMAPv2 server runnable on Windows, Linux, and macOS.
pub struct NfsV3Server {
    addr: SocketAddr,
    state: Arc<NfsState>,
    hook: Arc<dyn InvalidationHook>,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
}

impl NfsV3Server {
    pub fn start(
        core: Arc<HoopaCore>,
        provider: Arc<dyn FilesystemProvider>,
        workspace: Workspace,
        session: Session,
        cfg: NfsV3Config,
    ) -> FsResult<Self> {
        let listener = TcpListener::bind(cfg.bind_addr)
            .map_err(|e| FsError::Io(format!("NFSv3 bind {:?} failed: {}", cfg.bind_addr, e)))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| FsError::Io(format!("NFSv3 set_nonblocking failed: {}", e)))?;
        let addr = listener
            .local_addr()
            .map_err(|e| FsError::Io(format!("NFSv3 local_addr failed: {}", e)))?;

        let epoch = core
            .meta()
            .get_branch(workspace.branch_id)?
            .map(|b| b.epoch.0)
            .unwrap_or(1);

        let state = Arc::new(NfsState {
            core: Arc::clone(&core),
            provider,
            ws: workspace,
            sess: session,
            cfg,
            port: addr.port(),
            current_epoch: AtomicU64::new(epoch),
            open_handles: Mutex::new(HashMap::new()),
            mounts: Mutex::new(Vec::new()),
        });

        let hook: Arc<dyn InvalidationHook> = Arc::new(NfsRollbackHook {
            state: Arc::clone(&state),
        });
        core.ver().register_invalidation_hook(Arc::clone(&hook));

        let shutdown = Arc::new(AtomicBool::new(false));
        let accept_state = Arc::clone(&state);
        let accept_stop = Arc::clone(&shutdown);
        let accept_thread = thread::Builder::new()
            .name("hoopafs-nfsv3-accept".to_string())
            .spawn(move || {
                let mut workers: Vec<JoinHandle<()>> = Vec::new();
                while !accept_stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _peer)) => {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                            let _ = stream.set_nodelay(true);
                            let st = Arc::clone(&accept_state);
                            let stop = Arc::clone(&accept_stop);
                            if let Ok(h) = thread::Builder::new()
                                .name("hoopafs-nfsv3-conn".to_string())
                                .spawn(move || handle_client(stream, st, stop))
                            {
                                workers.push(h);
                            }
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(_) => break,
                    }
                    workers.retain(|h| !h.is_finished());
                }
                for h in workers {
                    let _ = h.join();
                }
            })
            .map_err(|e| FsError::Io(format!("NFSv3 accept thread spawn failed: {}", e)))?;

        Ok(Self {
            addr,
            state,
            hook,
            shutdown,
            accept_thread: Some(accept_thread),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn export_path(&self) -> &str {
        &self.state.cfg.export_path
    }

    pub fn invalidate_branch(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        self.state.invalidate_branch(branch_id, new_epoch);
    }

    pub fn stop(&mut self) {
        if !self.shutdown.swap(true, Ordering::AcqRel) {
            let _ = TcpStream::connect(self.addr);
        }
        if let Some(h) = self.accept_thread.take() {
            let _ = h.join();
        }
        self.state.close_all_handles();
        self.state.core.ver().unregister_invalidation_hook(&self.hook);
    }
}

impl Drop for NfsV3Server {
    fn drop(&mut self) {
        self.stop();
    }
}

fn handle_client(mut stream: TcpStream, state: Arc<NfsState>, shutdown: Arc<AtomicBool>) {
    while !shutdown.load(Ordering::Acquire) {
        match read_rpc_record(&mut stream) {
            Ok(Some(frame)) => {
                let reply = state.dispatch_rpc(&frame);
                if write_rpc_record(&mut stream, &reply).is_err() {
                    break;
                }
            }
            Ok(None) => break,
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(_) => break,
        }
    }
}

/// Builds deterministic macOS `/sbin/mount_nfs` command arguments for loopback NFSv3.
pub fn build_macos_mount_nfs_args(
    addr: SocketAddr,
    export_path: &str,
    mountpoint: &Path,
    read_only: bool,
) -> Vec<String> {
    let mut opts = format!(
        "nfsvers=3,tcp,port={},mountport={},nolock,noatime",
        addr.port(),
        addr.port()
    );
    if read_only {
        opts.push_str(",rdonly");
    }
    let clean_export = if export_path.starts_with('/') {
        export_path.to_string()
    } else {
        format!("/{}", export_path)
    };
    vec![
        "-o".to_string(),
        opts,
        format!("{}:{}", addr.ip(), clean_export),
        mountpoint.to_string_lossy().into_owned(),
    ]
}

#[cfg(target_os = "macos")]
pub fn mount_macos_nfs(
    addr: SocketAddr,
    export_path: &str,
    mountpoint: &Path,
    read_only: bool,
) -> FsResult<()> {
    let args = build_macos_mount_nfs_args(addr, export_path, mountpoint, read_only);
    let out = std::process::Command::new("/sbin/mount_nfs")
        .args(&args)
        .output()
        .map_err(|e| FsError::Io(format!("failed to invoke /sbin/mount_nfs: {}", e)))?;
    if !out.status.success() {
        return Err(FsError::Io(format!(
            "mount_nfs exited with {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        )));
    }
    Ok(())
}

pub fn probe_nfsv3_loopback() -> DesktopMountCapabilities {
    DesktopMountCapabilities {
        kind: MountKind::NfsV3Loopback,
        supported: true,
        reason: Some("Pure-Rust TCP loopback NFSv3 (RFC 1813) ready on 127.0.0.1".to_string()),
    }
}

pub struct NfsV3LoopbackAdapter {
    mounts: Mutex<HashMap<String, NfsV3Server>>,
    next_id: AtomicU64,
}

impl Default for NfsV3LoopbackAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl NfsV3LoopbackAdapter {
    pub fn new() -> Self {
        Self {
            mounts: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }

    pub fn endpoint(&self, mount_id: &str) -> Option<SocketAddr> {
        self.mounts.lock().get(mount_id).map(|s| s.local_addr())
    }
}

impl MountAdapter for NfsV3LoopbackAdapter {
    fn kind(&self) -> MountKind {
        MountKind::NfsV3Loopback
    }

    fn probe(&self) -> DesktopMountCapabilities {
        probe_nfsv3_loopback()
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
            .unwrap_or_else(|| format!("nfsv3-{}", self.next_id.fetch_add(1, Ordering::Relaxed)));
        let cfg = NfsV3Config {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], req.nfs_port)),
            export_path: format!("/{}", req.volume_label.trim_matches('/')),
            read_only: req.read_only,
            ..Default::default()
        };
        let epoch = core
            .meta()
            .get_branch(workspace.branch_id)?
            .map(|b| b.epoch)
            .unwrap_or(BranchEpoch(1));
        let server = NfsV3Server::start(core, provider, workspace.clone(), session, cfg)?;
        let target = if req.target.as_os_str().is_empty() {
            PathBuf::from(format!("nfs://{}{}", server.local_addr(), server.export_path()))
        } else {
            req.target.clone()
        };
        let desc = MountDescriptor {
            mount_id: mount_id.clone(),
            kind: MountKind::NfsV3Loopback,
            workspace_id: workspace.id,
            branch_id: workspace.branch_id,
            epoch,
            target,
            read_only: req.read_only,
        };
        self.mounts.lock().insert(mount_id, server);
        Ok(desc)
    }

    fn unmount(&self, mount_id: &str) -> FsResult<()> {
        let mut srv = self
            .mounts
            .lock()
            .remove(mount_id)
            .ok_or(FsError::NotFound)?;
        srv.stop();
        Ok(())
    }

    fn invalidate_branch(&self, branch_id: BranchId, new_epoch: BranchEpoch) {
        let guard = self.mounts.lock();
        for srv in guard.values() {
            srv.invalidate_branch(branch_id, new_epoch);
        }
    }
}
