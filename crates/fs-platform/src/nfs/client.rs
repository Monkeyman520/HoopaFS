use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, Dentry, FrozenLower, FsError, FsResult, InodeId,
    LocationGeneration, LowerNodeMeta, LowerOrigin, NodeKind, PhysicalLocation, PoolCapacityStats,
    PoolReservesConfig, ROOT_INODE_ID, ReserveClass,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use super::rpc::{
    MOUNT_PROG, MOUNT_VERS, MOUNTPROC3_MNT, NFS_PROG, NFS_VERS, send_rpc_call,
};
use super::server::{
    DATA_SYNC, NFS3_OK, NFS3ERR_ACCES, NFS3ERR_BADHANDLE, NFS3ERR_EXIST, NFS3ERR_INVAL,
    NFS3ERR_ISDIR, NFS3ERR_NOENT, NFS3ERR_NOSPC, NFS3ERR_NOTDIR, NFS3ERR_NOTEMPTY,
    NFS3ERR_NOTSUPP, NFS3ERR_ROFS, NFS3ERR_STALE, NFSPROC3_COMMIT, NFSPROC3_CREATE,
    NFSPROC3_GETATTR, NFSPROC3_LOOKUP, NFSPROC3_MKDIR, NFSPROC3_NULL, NFSPROC3_READ,
    NFSPROC3_READDIRPLUS, NFSPROC3_READLINK, NFSPROC3_REMOVE, NFSPROC3_WRITE,
};
use super::xdr::{XdrDecoder, XdrEncoder};

fn nfs3_err_to_fs(status: u32) -> FsError {
    match status {
        NFS3ERR_NOENT => FsError::NotFound,
        NFS3ERR_EXIST => FsError::AlreadyExists,
        NFS3ERR_NOTEMPTY => FsError::NotEmpty,
        NFS3ERR_NOTDIR => FsError::NotADirectory,
        NFS3ERR_ISDIR => FsError::IsADirectory,
        NFS3ERR_ACCES | NFS3ERR_ROFS => FsError::PermissionDenied(format!("NFS3 status {}", status)),
        NFS3ERR_NOSPC => FsError::NoSpace,
        NFS3ERR_STALE | NFS3ERR_BADHANDLE => FsError::StaleEpoch,
        NFS3ERR_NOTSUPP => FsError::NotSupported,
        NFS3ERR_INVAL => FsError::InvalidArgument("NFS3ERR_INVAL".into()),
        other => FsError::Io(format!("NFSv3 error status {}", other)),
    }
}

#[derive(Debug, Clone)]
pub struct NfsFattr3 {
    pub kind: NodeKind,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub fileid: u64,
    pub atime_ns: u64,
    pub mtime_ns: u64,
    pub ctime_ns: u64,
}

fn decode_fattr3(dec: &mut XdrDecoder<'_>) -> FsResult<NfsFattr3> {
    let ftype = dec.read_u32()?;
    let kind = match ftype {
        2 => NodeKind::Dir,
        5 => NodeKind::Symlink,
        _ => NodeKind::File,
    };
    let mode = dec.read_u32()?;
    let nlink = dec.read_u32()?;
    let uid = dec.read_u32()?;
    let gid = dec.read_u32()?;
    let size = dec.read_u64()?;
    let _used = dec.read_u64()?;
    let _maj = dec.read_u32()?;
    let _min = dec.read_u32()?;
    let _fsid = dec.read_u64()?;
    let fileid = dec.read_u64()?;
    let atime_ns = dec.read_u64()?;
    let mtime_ns = dec.read_u64()?;
    let ctime_ns = dec.read_u64()?;
    Ok(NfsFattr3 {
        kind,
        mode,
        nlink,
        uid,
        gid,
        size,
        fileid,
        atime_ns,
        mtime_ns,
        ctime_ns,
    })
}

fn decode_post_op_attr(dec: &mut XdrDecoder<'_>) -> FsResult<Option<NfsFattr3>> {
    if dec.read_bool()? {
        Ok(Some(decode_fattr3(dec)?))
    } else {
        Ok(None)
    }
}

fn skip_wcc_data(dec: &mut XdrDecoder<'_>) -> FsResult<()> {
    if dec.read_bool()? {
        let _size = dec.read_u64()?;
        let _mtime = dec.read_u64()?;
        let _ctime = dec.read_u64()?;
    }
    let _ = decode_post_op_attr(dec)?;
    Ok(())
}

fn encode_sattr3(enc: &mut XdrEncoder, mode: Option<u32>, size: Option<u64>) {
    match mode {
        Some(m) => {
            enc.write_bool(true);
            enc.write_u32(m);
        }
        None => enc.write_bool(false),
    }
    enc.write_bool(false); // uid
    enc.write_bool(false); // gid
    match size {
        Some(s) => {
            enc.write_bool(true);
            enc.write_u64(s);
        }
        None => enc.write_bool(false),
    }
    enc.write_u32(0); // atime DONT_CHANGE
    enc.write_u32(0); // mtime DONT_CHANGE
}

#[derive(Debug, Clone)]
pub struct NfsDirPlusEntry {
    pub fileid: u64,
    pub name: String,
    pub attr: Option<NfsFattr3>,
    pub fh: Option<Vec<u8>>,
}

/// Pure-Rust synchronous ONC-RPC / NFSv3 TCP client (`ST-012`), compatible with `NfsV3Server`.
pub struct NfsV3Client {
    addr: SocketAddr,
    export_path: String,
    stream: Mutex<TcpStream>,
    xid: AtomicU32,
    root_fh: Vec<u8>,
}

impl NfsV3Client {
    pub fn connect(addr: SocketAddr, export_path: impl Into<String>) -> FsResult<Self> {
        let export_path = export_path.into();
        let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
            .map_err(|e| FsError::Io(format!("NFSv3 connect to {} failed: {}", addr, e)))?;
        let _ = stream.set_read_timeout(Some(Duration::from_secs(15)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));

        let xid = AtomicU32::new(1);
        let next_xid = || xid.fetch_add(1, Ordering::Relaxed);

        let _ = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_NULL,
            &[],
        )?;

        let mut mnt_args = XdrEncoder::new();
        mnt_args.write_string(&export_path);
        let mnt_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            MOUNT_PROG,
            MOUNT_VERS,
            MOUNTPROC3_MNT,
            mnt_args.as_slice(),
        )?;
        let mut dec = XdrDecoder::new(&mnt_rep);
        let status = dec.read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        let root_fh = dec.read_opaque()?.to_vec();

        Ok(Self {
            addr,
            export_path,
            stream: Mutex::new(stream),
            xid,
            root_fh,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn export_path(&self) -> &str {
        &self.export_path
    }

    pub fn root_fh(&self) -> &[u8] {
        &self.root_fh
    }

    fn call(&self, proc_num: u32, args: &[u8]) -> FsResult<Vec<u8>> {
        let xid = self.xid.fetch_add(1, Ordering::Relaxed);
        let mut stream = self.stream.lock();
        send_rpc_call(&mut *stream, xid, NFS_PROG, NFS_VERS, proc_num, args)
    }

    pub fn getattr(&self, fh: &[u8]) -> FsResult<NfsFattr3> {
        let mut args = XdrEncoder::new();
        args.write_opaque(fh);
        let rep = self.call(NFSPROC3_GETATTR, args.as_slice())?;
        let mut dec = XdrDecoder::new(&rep);
        let status = dec.read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        decode_fattr3(&mut dec)
    }

    pub fn lookup(&self, dir_fh: &[u8], name: &str) -> FsResult<(Vec<u8>, Option<NfsFattr3>)> {
        let mut args = XdrEncoder::new();
        args.write_opaque(dir_fh);
        args.write_string(name);
        let rep = self.call(NFSPROC3_LOOKUP, args.as_slice())?;
        let mut dec = XdrDecoder::new(&rep);
        let status = dec.read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        let fh = dec.read_opaque()?.to_vec();
        let attr = decode_post_op_attr(&mut dec)?;
        Ok((fh, attr))
    }

    pub fn readlink(&self, fh: &[u8]) -> FsResult<String> {
        let mut args = XdrEncoder::new();
        args.write_opaque(fh);
        let rep = self.call(NFSPROC3_READLINK, args.as_slice())?;
        let mut dec = XdrDecoder::new(&rep);
        let status = dec.read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        let _ = decode_post_op_attr(&mut dec)?;
        dec.read_string()
    }

    pub fn read(&self, fh: &[u8], offset: u64, count: u32) -> FsResult<(Vec<u8>, bool)> {
        let mut args = XdrEncoder::new();
        args.write_opaque(fh);
        args.write_u64(offset);
        args.write_u32(count);
        let rep = self.call(NFSPROC3_READ, args.as_slice())?;
        let mut dec = XdrDecoder::new(&rep);
        let status = dec.read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        let _ = decode_post_op_attr(&mut dec)?;
        let _count = dec.read_u32()?;
        let eof = dec.read_bool()?;
        let data = dec.read_opaque()?.to_vec();
        Ok((data, eof))
    }

    pub fn write(&self, fh: &[u8], offset: u64, data: &[u8]) -> FsResult<u32> {
        let mut args = XdrEncoder::with_capacity(64 + data.len());
        args.write_opaque(fh);
        args.write_u64(offset);
        args.write_u32(data.len() as u32);
        args.write_u32(DATA_SYNC);
        args.write_opaque(data);
        let rep = self.call(NFSPROC3_WRITE, args.as_slice())?;
        let mut dec = XdrDecoder::new(&rep);
        let status = dec.read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        skip_wcc_data(&mut dec)?;
        dec.read_u32()
    }

    pub fn create(&self, dir_fh: &[u8], name: &str, mode: u32) -> FsResult<Vec<u8>> {
        let mut args = XdrEncoder::new();
        args.write_opaque(dir_fh);
        args.write_string(name);
        args.write_u32(0); // UNCHECKED (idempotent overwrite/create)
        encode_sattr3(&mut args, Some(mode), None);
        let rep = self.call(NFSPROC3_CREATE, args.as_slice())?;
        let mut dec = XdrDecoder::new(&rep);
        let status = dec.read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        if !dec.read_bool()? {
            return Err(FsError::Io("NFSv3 CREATE returned no file handle".into()));
        }
        Ok(dec.read_opaque()?.to_vec())
    }

    pub fn mkdir(&self, dir_fh: &[u8], name: &str, mode: u32) -> FsResult<Vec<u8>> {
        let mut args = XdrEncoder::new();
        args.write_opaque(dir_fh);
        args.write_string(name);
        encode_sattr3(&mut args, Some(mode), None);
        let rep = self.call(NFSPROC3_MKDIR, args.as_slice())?;
        let mut dec = XdrDecoder::new(&rep);
        let status = dec.read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        if !dec.read_bool()? {
            return Err(FsError::Io("NFSv3 MKDIR returned no file handle".into()));
        }
        Ok(dec.read_opaque()?.to_vec())
    }

    pub fn remove(&self, dir_fh: &[u8], name: &str) -> FsResult<()> {
        let mut args = XdrEncoder::new();
        args.write_opaque(dir_fh);
        args.write_string(name);
        let rep = self.call(NFSPROC3_REMOVE, args.as_slice())?;
        let status = XdrDecoder::new(&rep).read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        Ok(())
    }

    pub fn commit(&self, fh: &[u8], offset: u64, count: u32) -> FsResult<()> {
        let mut args = XdrEncoder::new();
        args.write_opaque(fh);
        args.write_u64(offset);
        args.write_u32(count);
        let rep = self.call(NFSPROC3_COMMIT, args.as_slice())?;
        let status = XdrDecoder::new(&rep).read_u32()?;
        if status != NFS3_OK {
            return Err(nfs3_err_to_fs(status));
        }
        Ok(())
    }

    pub fn readdirplus(&self, dir_fh: &[u8]) -> FsResult<Vec<NfsDirPlusEntry>> {
        let mut out = Vec::new();
        let mut cookie = 0u64;
        let mut verf = [0u8; 8];
        loop {
            let mut args = XdrEncoder::new();
            args.write_opaque(dir_fh);
            args.write_u64(cookie);
            args.write_opaque_fixed(&verf);
            args.write_u32(4096);
            args.write_u32(16384);
            let rep = self.call(NFSPROC3_READDIRPLUS, args.as_slice())?;
            let mut dec = XdrDecoder::new(&rep);
            let status = dec.read_u32()?;
            if status != NFS3_OK {
                return Err(nfs3_err_to_fs(status));
            }
            let _ = decode_post_op_attr(&mut dec)?;
            let next_verf = dec.read_opaque_fixed(8)?;
            verf.copy_from_slice(next_verf);
            while dec.read_bool()? {
                let fileid = dec.read_u64()?;
                let name = dec.read_string()?;
                let entry_cookie = dec.read_u64()?;
                let attr = decode_post_op_attr(&mut dec)?;
                let fh = if dec.read_bool()? {
                    Some(dec.read_opaque()?.to_vec())
                } else {
                    None
                };
                cookie = entry_cookie;
                out.push(NfsDirPlusEntry {
                    fileid,
                    name,
                    attr,
                    fh,
                });
            }
            let eof = dec.read_bool()?;
            if eof {
                break;
            }
        }
        Ok(out)
    }
}

struct NfsLowerState {
    next_ino: u64,
    ino_to_fh: HashMap<InodeId, Vec<u8>>,
    fh_to_ino: HashMap<Vec<u8>, InodeId>,
    children_cache: HashMap<InodeId, BTreeMap<String, InodeId>>,
}

/// `FrozenLower` adapter backed by a live NFSv3 export via `NfsV3Client` (`ST-012`).
pub struct NfsV3FrozenLower {
    client: NfsV3Client,
    origin: LowerOrigin,
    state: Mutex<NfsLowerState>,
}

impl NfsV3FrozenLower {
    pub fn connect(addr: SocketAddr, export_path: impl Into<String>) -> FsResult<Self> {
        let client = NfsV3Client::connect(addr, export_path)?;
        let root_fh = client.root_fh().to_vec();
        let mut ino_to_fh = HashMap::new();
        let mut fh_to_ino = HashMap::new();
        ino_to_fh.insert(ROOT_INODE_ID, root_fh.clone());
        fh_to_ino.insert(root_fh, ROOT_INODE_ID);
        let root_label = format!("nfs://{}{}", client.addr(), client.export_path());
        let fingerprint = *blake3::hash(root_label.as_bytes()).as_bytes();
        let origin = LowerOrigin::HostDirectory {
            root_label,
            fingerprint,
        };
        Ok(Self {
            client,
            origin,
            state: Mutex::new(NfsLowerState {
                next_ino: ROOT_INODE_ID.0 + 1,
                ino_to_fh,
                fh_to_ino,
                children_cache: HashMap::new(),
            }),
        })
    }

    fn fh_for(&self, ino: InodeId) -> FsResult<Vec<u8>> {
        self.state
            .lock()
            .ino_to_fh
            .get(&ino)
            .cloned()
            .ok_or(FsError::NotFound)
    }

    fn intern_fh(&self, fh: Vec<u8>) -> InodeId {
        let mut g = self.state.lock();
        if let Some(&ino) = g.fh_to_ino.get(&fh) {
            return ino;
        }
        let ino = InodeId(g.next_ino);
        g.next_ino += 1;
        g.fh_to_ino.insert(fh.clone(), ino);
        g.ino_to_fh.insert(ino, fh);
        ino
    }
}

impl FrozenLower for NfsV3FrozenLower {
    fn origin(&self) -> &LowerOrigin {
        &self.origin
    }

    fn root_inode(&self) -> InodeId {
        ROOT_INODE_ID
    }

    fn stat(&self, lower_ino: InodeId) -> FsResult<LowerNodeMeta> {
        let fh = self.fh_for(lower_ino)?;
        let attr = self.client.getattr(&fh)?;
        let symlink_target = if attr.kind == NodeKind::Symlink {
            Some(self.client.readlink(&fh)?)
        } else {
            None
        };
        Ok(LowerNodeMeta {
            lower_ino,
            kind: attr.kind,
            mode: attr.mode,
            uid: attr.uid,
            gid: attr.gid,
            size: attr.size,
            atime_ns: attr.atime_ns,
            mtime_ns: attr.mtime_ns,
            ctime_ns: attr.ctime_ns,
            symlink_target,
        })
    }

    fn lookup(&self, parent_ino: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        let parent_fh = self.fh_for(parent_ino)?;
        match self.client.lookup(&parent_fh, name) {
            Ok((fh, _)) => Ok(Some(self.intern_fh(fh))),
            Err(FsError::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn readdir(&self, parent_ino: InodeId) -> FsResult<Vec<Dentry>> {
        let parent_fh = self.fh_for(parent_ino)?;
        let entries = self.client.readdirplus(&parent_fh)?;
        let mut out = Vec::new();
        let mut child_map = BTreeMap::new();
        for e in entries {
            if e.name == "." || e.name == ".." {
                continue;
            }
            let fh = match e.fh {
                Some(fh) => fh,
                None => self.client.lookup(&parent_fh, &e.name)?.0,
            };
            let child_ino = self.intern_fh(fh);
            child_map.insert(e.name.clone(), child_ino);
            out.push(Dentry {
                name: e.name,
                inode_id: child_ino,
            });
        }
        self.state
            .lock()
            .children_cache
            .insert(parent_ino, child_map);
        Ok(out)
    }

    fn read_range(&self, lower_ino: InodeId, offset: u64, len: usize) -> FsResult<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let fh = self.fh_for(lower_ino)?;
        let mut out = Vec::with_capacity(len);
        let mut cur = offset;
        let mut remaining = len;
        while remaining > 0 {
            let chunk = remaining.min(64 * 1024) as u32;
            let (data, eof) = self.client.read(&fh, cur, chunk)?;
            if data.is_empty() {
                break;
            }
            cur += data.len() as u64;
            remaining = remaining.saturating_sub(data.len());
            out.extend_from_slice(&data);
            if eof {
                break;
            }
        }
        Ok(Bytes::from(out))
    }
}

/// Remote `BlobStore` backed by an NFSv3 directory export over `NfsV3Client` (`ST-012`).
pub struct NfsV3BlobStore {
    client: NfsV3Client,
    blobs_dir_fh: Vec<u8>,
    next_blob_id: AtomicU64,
    used_bytes: AtomicU64,
    reserves: PoolReservesConfig,
    durable: bool,
}

impl NfsV3BlobStore {
    pub fn connect(
        addr: SocketAddr,
        export_path: impl Into<String>,
        blob_subdir: &str,
        reserves: PoolReservesConfig,
        durable: bool,
    ) -> FsResult<Self> {
        let client = NfsV3Client::connect(addr, export_path)?;
        let mut cur_fh = client.root_fh().to_vec();
        for seg in blob_subdir.split('/').filter(|s| !s.is_empty()) {
            cur_fh = match client.lookup(&cur_fh, seg) {
                Ok((fh, _)) => fh,
                Err(FsError::NotFound) => client.mkdir(&cur_fh, seg, 0o755)?,
                Err(e) => return Err(e),
            };
        }
        Ok(Self {
            client,
            blobs_dir_fh: cur_fh,
            next_blob_id: AtomicU64::new(1),
            used_bytes: AtomicU64::new(0),
            reserves,
            durable,
        })
    }

    fn blob_name(segment_id: u64) -> String {
        format!("blob_{:016x}.bin", segment_id)
    }
}

impl BlobStore for NfsV3BlobStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.durable,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_remote_blob: true,
            ..Default::default()
        }
    }

    fn allocate_blob_id(&self) -> BlobId {
        BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed))
    }

    fn write_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        let projected = self.used_bytes.load(Ordering::Relaxed) + data.len() as u64;
        if projected > self.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }
        let name = Self::blob_name(blob_id.0);
        let fh = self.client.create(&self.blobs_dir_fh, &name, 0o644)?;
        let mut off = 0u64;
        while (off as usize) < data.len() {
            let end = ((off as usize) + 64 * 1024).min(data.len());
            let written = self.client.write(&fh, off, &data[off as usize..end])?;
            if written == 0 {
                return Err(FsError::Io("NFSv3 WRITE wrote 0 bytes".into()));
            }
            off += written as u64;
        }
        if self.durable {
            self.client.commit(&fh, 0, data.len() as u32)?;
        }
        self.used_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(PhysicalLocation {
            segment_id: blob_id.0,
            offset: 0,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc32fast::hash(data),
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        self.read_blob_range(location, 0, location.len as usize)
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        if offset > location.len {
            return Ok(Bytes::new());
        }
        let avail = (location.len - offset).min(len as u64) as usize;
        if avail == 0 {
            return Ok(Bytes::new());
        }
        let name = Self::blob_name(location.segment_id);
        let (fh, _) = self.client.lookup(&self.blobs_dir_fh, &name)?;
        let mut out = Vec::with_capacity(avail);
        let mut cur = location.offset + offset;
        let mut rem = avail;
        while rem > 0 {
            let chunk = rem.min(64 * 1024) as u32;
            let (data, eof) = self.client.read(&fh, cur, chunk)?;
            if data.is_empty() {
                break;
            }
            cur += data.len() as u64;
            rem = rem.saturating_sub(data.len());
            out.extend_from_slice(&data);
            if eof {
                break;
            }
        }
        Ok(Bytes::from(out))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let data = self.read_blob(location)?;
        if data.len() as u64 != location.len || crc32fast::hash(&data) != location.crc32c {
            return Err(FsError::CorruptionDetected(format!(
                "NFSv3 blob {} crc32c mismatch",
                location.segment_id
            )));
        }
        Ok(())
    }

    fn delete_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let name = Self::blob_name(location.segment_id);
        match self.client.remove(&self.blobs_dir_fh, &name) {
            Ok(()) | Err(FsError::NotFound) => {
                let prev = self.used_bytes.load(Ordering::Relaxed);
                self.used_bytes
                    .store(prev.saturating_sub(location.len), Ordering::Relaxed);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let used = self.used_bytes.load(Ordering::Relaxed);
        PoolCapacityStats {
            total_capacity_bytes: self.reserves.total_capacity_bytes,
            used_bytes: used,
            metadata_reserve_bytes: self.reserves.metadata_reserve_bytes,
            maintenance_reserve_bytes: self.reserves.maintenance_reserve_bytes,
            emergency_reserve_bytes: self.reserves.emergency_reserve_bytes,
        }
    }
}
