use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{FsError, FsResult};
use crate::io::HandleFastPath;
use crate::types::{FileStat, HandleId, SessionId, WorkspaceId};

/// Configuration for a bounded pre-registered aligned buffer pool (`IO-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredBufferConfig {
    pub slot_count: usize,
    pub slot_size: usize,
}

impl Default for RegisteredBufferConfig {
    fn default() -> Self {
        Self {
            slot_count: 64,
            slot_size: 64 * 1024,
        }
    }
}

impl RegisteredBufferConfig {
    pub fn validate(&self) -> FsResult<()> {
        if self.slot_count == 0 || self.slot_size == 0 {
            return Err(FsError::InvalidArgument(
                "RegisteredBufferConfig slot_count and slot_size must be > 0".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredBufferPoolStats {
    pub total_slots: usize,
    pub free_slots: usize,
    pub slot_size: usize,
    pub acquisitions: u64,
    pub pool_reuses: u64,
    pub bytes_reused: u64,
}

struct RegisteredBufferPoolInner {
    cfg: RegisteredBufferConfig,
    free_slots: Mutex<VecDeque<(usize, Vec<u8>)>>,
    acquisitions: AtomicU64,
    reuses: AtomicU64,
    bytes_reused: AtomicU64,
}

/// Bounded pool of pre-allocated reusable buffers for `IO-003` fast-path batching.
pub struct RegisteredBufferPool {
    inner: Arc<RegisteredBufferPoolInner>,
}

impl RegisteredBufferPool {
    pub fn new(cfg: RegisteredBufferConfig) -> FsResult<Self> {
        cfg.validate()?;
        let mut free_slots = VecDeque::with_capacity(cfg.slot_count);
        for idx in 0..cfg.slot_count {
            free_slots.push_back((idx, vec![0u8; cfg.slot_size]));
        }
        Ok(Self {
            inner: Arc::new(RegisteredBufferPoolInner {
                cfg,
                free_slots: Mutex::new(free_slots),
                acquisitions: AtomicU64::new(0),
                reuses: AtomicU64::new(0),
                bytes_reused: AtomicU64::new(0),
            }),
        })
    }

    pub fn acquire(&self) -> FsResult<RegisteredBuffer> {
        let mut g = self.inner.free_slots.lock();
        let Some((slot_idx, data)) = g.pop_front() else {
            return Err(FsError::WouldBlock(
                "registered buffer pool exhausted".into(),
            ));
        };
        let acq = self.inner.acquisitions.fetch_add(1, Ordering::Relaxed) + 1;
        if acq > self.inner.cfg.slot_count as u64 {
            self.inner.reuses.fetch_add(1, Ordering::Relaxed);
            self.inner
                .bytes_reused
                .fetch_add(self.inner.cfg.slot_size as u64, Ordering::Relaxed);
        }
        Ok(RegisteredBuffer {
            slot_idx,
            data: Some(data),
            pool: Arc::clone(&self.inner),
        })
    }

    pub fn stats(&self) -> RegisteredBufferPoolStats {
        let free_slots = self.inner.free_slots.lock().len();
        RegisteredBufferPoolStats {
            total_slots: self.inner.cfg.slot_count,
            free_slots,
            slot_size: self.inner.cfg.slot_size,
            acquisitions: self.inner.acquisitions.load(Ordering::Relaxed),
            pool_reuses: self.inner.reuses.load(Ordering::Relaxed),
            bytes_reused: self.inner.bytes_reused.load(Ordering::Relaxed),
        }
    }
}

/// RAII handle to a pre-registered buffer slot returned to the pool on drop.
pub struct RegisteredBuffer {
    slot_idx: usize,
    data: Option<Vec<u8>>,
    pool: Arc<RegisteredBufferPoolInner>,
}

impl std::fmt::Debug for RegisteredBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredBuffer")
            .field("slot_idx", &self.slot_idx)
            .field("cap", &self.data.as_ref().map(|v| v.len()).unwrap_or(0))
            .finish()
    }
}

impl RegisteredBuffer {
    pub fn slot_index(&self) -> usize {
        self.slot_idx
    }

    pub fn capacity(&self) -> usize {
        self.data.as_ref().map(|v| v.len()).unwrap_or(0)
    }

    pub fn as_slice(&self) -> &[u8] {
        self.data.as_deref().unwrap_or(&[])
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.data.as_deref_mut().unwrap_or(&mut [])
    }
}

impl Drop for RegisteredBuffer {
    fn drop(&mut self) {
        if let Some(buf) = self.data.take() {
            self.pool.free_slots.lock().push_back((self.slot_idx, buf));
        }
    }
}

/// Individual queued operation submitted to `IoSubmissionRing` (`IO-003`).
#[derive(Debug)]
pub enum IoOp {
    Read {
        handle_id: HandleId,
        offset: u64,
        len: usize,
        buffer: RegisteredBuffer,
    },
    Write {
        handle_id: HandleId,
        offset: u64,
        data_len: usize,
        buffer: RegisteredBuffer,
    },
    Flush {
        handle_id: HandleId,
        durable: bool,
        now_ns: u64,
    },
    Stat {
        handle_id: HandleId,
    },
}

/// Outcome payload for each `IoOp` executed through `HandleFastPath`.
#[derive(Debug)]
pub enum IoCompletionResult {
    Read {
        bytes_read: usize,
        buffer: RegisteredBuffer,
    },
    Written(usize),
    Flushed,
    Stat(FileStat),
}

#[derive(Debug)]
pub struct IoCompletion {
    pub index: usize,
    pub result: FsResult<IoCompletionResult>,
}

/// Bounded submission ring batching registered-buffer I/O through `HandleFastPath`
/// while preserving `CapabilitySet`, `DualTrackQuota`, `IoThrottle`, `BranchEpoch` (`INV-021`, `INV-029`).
pub struct IoSubmissionRing {
    max_depth: usize,
    queue: Mutex<Vec<IoOp>>,
    submitted_ops: AtomicU64,
    completed_batches: AtomicU64,
}

impl IoSubmissionRing {
    pub fn new(max_depth: usize) -> FsResult<Self> {
        if max_depth == 0 {
            return Err(FsError::InvalidArgument(
                "IoSubmissionRing max_depth must be > 0".into(),
            ));
        }
        Ok(Self {
            max_depth,
            queue: Mutex::new(Vec::with_capacity(max_depth)),
            submitted_ops: AtomicU64::new(0),
            completed_batches: AtomicU64::new(0),
        })
    }

    pub fn max_depth(&self) -> usize {
        self.max_depth
    }

    pub fn pending(&self) -> usize {
        self.queue.lock().len()
    }

    pub fn enqueue(&self, op: IoOp) -> FsResult<()> {
        let mut g = self.queue.lock();
        if g.len() >= self.max_depth {
            return Err(FsError::WouldBlock(format!(
                "IoSubmissionRing full (max_depth={})",
                self.max_depth
            )));
        }
        g.push(op);
        self.submitted_ops.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn submit_and_drain(
        &self,
        fast_path: &HandleFastPath,
        scope: Option<(WorkspaceId, SessionId)>,
    ) -> Vec<IoCompletion> {
        let ops = {
            let mut g = self.queue.lock();
            std::mem::take(&mut *g)
        };
        if ops.is_empty() {
            return Vec::new();
        }
        let mut completions = Vec::with_capacity(ops.len());
        for (index, op) in ops.into_iter().enumerate() {
            let result = match op {
                IoOp::Read {
                    handle_id,
                    offset,
                    len,
                    mut buffer,
                } => {
                    if len > buffer.capacity() {
                        Err(FsError::InvalidArgument(format!(
                            "read len {} exceeds registered buffer capacity {}",
                            len,
                            buffer.capacity()
                        )))
                    } else {
                        let res = match scope {
                            Some((ws, sess)) => fast_path.read_into_scoped(
                                ws,
                                sess,
                                handle_id,
                                offset,
                                &mut buffer.as_mut_slice()[..len],
                            ),
                            None => fast_path.read_into(
                                handle_id,
                                offset,
                                &mut buffer.as_mut_slice()[..len],
                            ),
                        };
                        res.map(|bytes_read| IoCompletionResult::Read { bytes_read, buffer })
                    }
                }
                IoOp::Write {
                    handle_id,
                    offset,
                    data_len,
                    buffer,
                } => {
                    if data_len > buffer.capacity() {
                        Err(FsError::InvalidArgument(format!(
                            "write data_len {} exceeds registered buffer capacity {}",
                            data_len,
                            buffer.capacity()
                        )))
                    } else {
                        let payload = &buffer.as_slice()[..data_len];
                        let res = match scope {
                            Some((ws, sess)) => {
                                fast_path.write_at_scoped(ws, sess, handle_id, offset, payload)
                            }
                            None => fast_path.write_at(handle_id, offset, payload),
                        };
                        res.map(IoCompletionResult::Written)
                    }
                }
                IoOp::Flush {
                    handle_id,
                    durable,
                    now_ns,
                } => {
                    let res = match (scope, durable) {
                        (Some((ws, sess)), true) => {
                            fast_path.fsync_scoped(ws, sess, handle_id, now_ns)
                        }
                        (Some((ws, sess)), false) => {
                            fast_path.flush_scoped(ws, sess, handle_id, now_ns)
                        }
                        (None, true) => fast_path.fsync(handle_id, now_ns),
                        (None, false) => fast_path.flush(handle_id, now_ns),
                    };
                    res.map(|()| IoCompletionResult::Flushed)
                }
                IoOp::Stat { handle_id } => {
                    let res = match scope {
                        Some((ws, sess)) => fast_path.stat_scoped(ws, sess, handle_id),
                        None => fast_path.stat(handle_id),
                    };
                    res.map(IoCompletionResult::Stat)
                }
            };
            completions.push(IoCompletion { index, result });
        }
        self.completed_batches.fetch_add(1, Ordering::Relaxed);
        completions
    }

    pub fn submitted_ops(&self) -> u64 {
        self.submitted_ops.load(Ordering::Relaxed)
    }

    pub fn completed_batches(&self) -> u64 {
        self.completed_batches.load(Ordering::Relaxed)
    }
}
