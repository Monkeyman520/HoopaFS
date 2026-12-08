use fs_core::{FsError, FsResult};

/// XDR (RFC 4506) big-endian encoder with automatic 4-byte alignment padding.
#[derive(Debug, Default, Clone)]
pub struct XdrEncoder {
    buf: Vec<u8>,
}

impl XdrEncoder {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
        }
    }

    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_bool(&mut self, v: bool) {
        self.write_u32(u32::from(v));
    }

    pub fn write_opaque_fixed(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
        let pad = (4 - (bytes.len() % 4)) % 4;
        for _ in 0..pad {
            self.buf.push(0);
        }
    }

    pub fn write_opaque(&mut self, bytes: &[u8]) {
        self.write_u32(bytes.len() as u32);
        self.write_opaque_fixed(bytes);
    }

    pub fn write_string(&mut self, s: &str) {
        self.write_opaque(s.as_bytes());
    }

    pub fn write_raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }
}

/// XDR (RFC 4506) big-endian decoder with strict bounds and padding checks.
#[derive(Debug, Clone)]
pub struct XdrDecoder<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> XdrDecoder<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    fn take(&mut self, n: usize) -> FsResult<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| FsError::InvalidArgument("XDR offset overflow".into()))?;
        if end > self.data.len() {
            return Err(FsError::InvalidArgument(format!(
                "XDR truncated: need {} bytes at {}, only {} available",
                n,
                self.pos,
                self.remaining()
            )));
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub fn read_u32(&mut self) -> FsResult<u32> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_i32(&mut self) -> FsResult<i32> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_u64(&mut self) -> FsResult<u64> {
        let b = self.take(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub fn read_i64(&mut self) -> FsResult<i64> {
        let b = self.take(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub fn read_bool(&mut self) -> FsResult<bool> {
        match self.read_u32()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(FsError::InvalidArgument(format!(
                "invalid XDR boolean value {}",
                other
            ))),
        }
    }

    pub fn read_opaque_fixed(&mut self, len: usize) -> FsResult<&'a [u8]> {
        let slice = self.take(len)?;
        let pad = (4 - (len % 4)) % 4;
        if pad > 0 {
            let _ = self.take(pad)?;
        }
        Ok(slice)
    }

    pub fn read_opaque(&mut self) -> FsResult<&'a [u8]> {
        let len = self.read_u32()? as usize;
        self.read_opaque_fixed(len)
    }

    pub fn read_string(&mut self) -> FsResult<String> {
        let bytes = self.read_opaque()?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| FsError::InvalidArgument("XDR string is not valid UTF-8".into()))
    }
}
