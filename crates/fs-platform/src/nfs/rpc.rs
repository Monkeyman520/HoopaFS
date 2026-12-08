use fs_core::{FsError, FsResult};
use std::io::{Read, Write};

use super::xdr::{XdrDecoder, XdrEncoder};

pub const RPC_VERSION: u32 = 2;

pub const MSG_CALL: u32 = 0;
pub const MSG_REPLY: u32 = 1;

pub const REPLY_ACCEPTED: u32 = 0;
pub const REPLY_DENIED: u32 = 1;

pub const ACCEPT_SUCCESS: u32 = 0;
pub const ACCEPT_PROG_UNAVAIL: u32 = 1;
pub const ACCEPT_PROG_MISMATCH: u32 = 2;
pub const ACCEPT_PROC_UNAVAIL: u32 = 3;
pub const ACCEPT_GARBAGE_ARGS: u32 = 4;

pub const DENY_RPC_MISMATCH: u32 = 0;

pub const AUTH_NONE: u32 = 0;
pub const AUTH_SYS: u32 = 1;

pub const PMAP_PROG: u32 = 100_000;
pub const PMAP_VERS: u32 = 2;
pub const PMAPPROC_NULL: u32 = 0;
pub const PMAPPROC_GETPORT: u32 = 3;
pub const PMAPPROC_DUMP: u32 = 4;

pub const MOUNT_PROG: u32 = 100_005;
pub const MOUNT_VERS: u32 = 3;
pub const MOUNTPROC3_NULL: u32 = 0;
pub const MOUNTPROC3_MNT: u32 = 1;
pub const MOUNTPROC3_DUMP: u32 = 2;
pub const MOUNTPROC3_UMNT: u32 = 3;
pub const MOUNTPROC3_UMNTALL: u32 = 4;
pub const MOUNTPROC3_EXPORT: u32 = 5;

pub const NFS_PROG: u32 = 100_003;
pub const NFS_VERS: u32 = 3;

const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpaqueAuth {
    pub flavor: u32,
    pub body: Vec<u8>,
}

impl OpaqueAuth {
    pub fn none() -> Self {
        Self {
            flavor: AUTH_NONE,
            body: Vec::new(),
        }
    }

    pub fn encode(&self, enc: &mut XdrEncoder) {
        enc.write_u32(self.flavor);
        enc.write_opaque(&self.body);
    }

    pub fn decode(dec: &mut XdrDecoder<'_>) -> FsResult<Self> {
        let flavor = dec.read_u32()?;
        let body = dec.read_opaque()?.to_vec();
        Ok(Self { flavor, body })
    }
}

#[derive(Debug, Clone)]
pub struct RpcCall<'a> {
    pub xid: u32,
    pub rpc_vers: u32,
    pub prog: u32,
    pub vers: u32,
    pub proc_num: u32,
    pub cred: OpaqueAuth,
    pub verf: OpaqueAuth,
    pub args: &'a [u8],
}

impl<'a> RpcCall<'a> {
    pub fn decode(frame: &'a [u8]) -> FsResult<Self> {
        let mut dec = XdrDecoder::new(frame);
        let xid = dec.read_u32()?;
        let msg_type = dec.read_u32()?;
        if msg_type != MSG_CALL {
            return Err(FsError::InvalidArgument(format!(
                "expected ONC-RPC CALL (0), got {}",
                msg_type
            )));
        }
        let rpc_vers = dec.read_u32()?;
        let prog = dec.read_u32()?;
        let vers = dec.read_u32()?;
        let proc_num = dec.read_u32()?;
        let cred = OpaqueAuth::decode(&mut dec)?;
        let verf = OpaqueAuth::decode(&mut dec)?;
        let consumed = frame.len() - dec.remaining();
        Ok(Self {
            xid,
            rpc_vers,
            prog,
            vers,
            proc_num,
            cred,
            verf,
            args: &frame[consumed..],
        })
    }
}

pub fn encode_accepted_reply(xid: u32, accept_stat: u32, body: &[u8]) -> Vec<u8> {
    let mut enc = XdrEncoder::with_capacity(28 + body.len());
    enc.write_u32(xid);
    enc.write_u32(MSG_REPLY);
    enc.write_u32(REPLY_ACCEPTED);
    OpaqueAuth::none().encode(&mut enc);
    enc.write_u32(accept_stat);
    enc.write_raw(body);
    enc.into_bytes()
}

pub fn encode_prog_mismatch_reply(xid: u32, low: u32, high: u32) -> Vec<u8> {
    let mut body = XdrEncoder::with_capacity(8);
    body.write_u32(low);
    body.write_u32(high);
    encode_accepted_reply(xid, ACCEPT_PROG_MISMATCH, body.as_slice())
}

pub fn encode_rpc_mismatch_reply(xid: u32) -> Vec<u8> {
    let mut enc = XdrEncoder::with_capacity(24);
    enc.write_u32(xid);
    enc.write_u32(MSG_REPLY);
    enc.write_u32(REPLY_DENIED);
    enc.write_u32(DENY_RPC_MISMATCH);
    enc.write_u32(RPC_VERSION);
    enc.write_u32(RPC_VERSION);
    enc.into_bytes()
}

/// Reads one ONC-RPC TCP Record Marking (RFC 5531 §11) message.
/// Returns `Ok(None)` on clean EOF before the first fragment header.
pub fn read_rpc_record(stream: &mut impl Read) -> std::io::Result<Option<Vec<u8>>> {
    let mut msg = Vec::new();
    loop {
        let mut hdr = [0u8; 4];
        match stream.read_exact(&mut hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof && msg.is_empty() => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        }
        let raw = u32::from_be_bytes(hdr);
        let last = (raw & 0x8000_0000) != 0;
        let frag_len = (raw & 0x7FFF_FFFF) as usize;
        if msg.len().saturating_add(frag_len) > MAX_RECORD_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "ONC-RPC record exceeds 16 MiB limit",
            ));
        }
        let start = msg.len();
        msg.resize(start + frag_len, 0);
        stream.read_exact(&mut msg[start..])?;
        if last {
            return Ok(Some(msg));
        }
    }
}

/// Writes one ONC-RPC TCP Record Marking message in a single last-fragment frame.
pub fn write_rpc_record(stream: &mut impl Write, payload: &[u8]) -> std::io::Result<()> {
    let header = 0x8000_0000u32 | (payload.len() as u32 & 0x7FFF_FFFF);
    stream.write_all(&header.to_be_bytes())?;
    stream.write_all(payload)?;
    stream.flush()
}

/// Synchronous ONC-RPC client call helper used for protocol roundtrip verification.
pub fn send_rpc_call(
    stream: &mut (impl Read + Write),
    xid: u32,
    prog: u32,
    vers: u32,
    proc_num: u32,
    args: &[u8],
) -> FsResult<Vec<u8>> {
    let mut enc = XdrEncoder::with_capacity(40 + args.len());
    enc.write_u32(xid);
    enc.write_u32(MSG_CALL);
    enc.write_u32(RPC_VERSION);
    enc.write_u32(prog);
    enc.write_u32(vers);
    enc.write_u32(proc_num);
    OpaqueAuth::none().encode(&mut enc);
    OpaqueAuth::none().encode(&mut enc);
    enc.write_raw(args);

    write_rpc_record(stream, enc.as_slice())
        .map_err(|e| FsError::Io(format!("RPC write failed: {}", e)))?;
    let reply = read_rpc_record(stream)
        .map_err(|e| FsError::Io(format!("RPC read failed: {}", e)))?
        .ok_or_else(|| FsError::Io("unexpected EOF reading RPC reply".into()))?;

    let mut dec = XdrDecoder::new(&reply);
    let rxid = dec.read_u32()?;
    if rxid != xid {
        return Err(FsError::Io(format!("RPC XID mismatch: {} != {}", rxid, xid)));
    }
    let msg_type = dec.read_u32()?;
    if msg_type != MSG_REPLY {
        return Err(FsError::Io(format!("expected RPC REPLY (1), got {}", msg_type)));
    }
    let reply_stat = dec.read_u32()?;
    if reply_stat != REPLY_ACCEPTED {
        return Err(FsError::PermissionDenied("ONC-RPC call denied".into()));
    }
    let _verf = OpaqueAuth::decode(&mut dec)?;
    let accept_stat = dec.read_u32()?;
    if accept_stat != ACCEPT_SUCCESS {
        return Err(FsError::Io(format!(
            "ONC-RPC accept_stat error {}",
            accept_stat
        )));
    }
    let consumed = reply.len() - dec.remaining();
    Ok(reply[consumed..].to_vec())
}
