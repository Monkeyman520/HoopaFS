//! Tamper-evident BLAKE3-chained security & lifecycle audit sinks (`SEC-016`).

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use fs_core::{AuditEvent, AuditSink, FsError, FsResult, SharedAuditSink};

use crate::providers::{hex_decode_32, hex_encode};

const AUDIT_CHAIN_DOMAIN: &[u8] = b"hoopafs-audit-chain-v1";
const GENESIS_HASH_HEX: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// Single persisted line in a `JsonlAuditSink` log file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditLogEntry {
    pub seq: u64,
    pub prev_hash_hex: String,
    pub entry_hash_hex: String,
    pub event: AuditEvent,
}

fn compute_entry_hash(seq: u64, prev_hash_hex: &str, event: &AuditEvent) -> FsResult<String> {
    let prev_bytes = hex_decode_32(prev_hash_hex)?;
    let event_json = serde_json::to_vec(event)
        .map_err(|e| FsError::Io(format!("failed to serialize audit event: {e}")))?;

    let mut hasher = blake3::Hasher::new();
    hasher.update(AUDIT_CHAIN_DOMAIN);
    hasher.update(&seq.to_le_bytes());
    hasher.update(&*prev_bytes);
    hasher.update(&(event_json.len() as u64).to_le_bytes());
    hasher.update(&event_json);
    let digest = hasher.finalize();
    Ok(hex_encode(digest.as_bytes()))
}

struct JsonlState {
    next_seq: u64,
    prev_hash_hex: String,
    ring: VecDeque<AuditEvent>,
}

/// Append-only JSONL `AuditSink` with monotonic `seq`, BLAKE3 hash chaining,
/// `sync_data` durability on each write, chain verification, and a bounded
/// in-memory `VecDeque<AuditEvent>` ring buffer for fast recent queries.
pub struct JsonlAuditSink {
    path: PathBuf,
    ring_capacity: usize,
    state: Mutex<JsonlState>,
}

impl JsonlAuditSink {
    /// Open or create a JSONL audit log at `path`, keeping up to `ring_capacity`
    /// recent events in memory.
    pub fn open(path: impl AsRef<Path>, ring_capacity: usize) -> FsResult<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)
                    .map_err(|e| FsError::Io(format!("failed to create audit dir: {e}")))?;
            }
        }

        let mut next_seq = 1u64;
        let mut prev_hash_hex = GENESIS_HASH_HEX.to_string();
        let mut ring = VecDeque::with_capacity(ring_capacity.min(1024));

        if path.exists() {
            let file = File::open(&path)
                .map_err(|e| FsError::Io(format!("failed to open audit log {}: {e}", path.display())))?;
            let reader = BufReader::new(file);
            for line_res in reader.lines() {
                let Ok(line) = line_res else {
                    break;
                };
                if line.is_empty() {
                    continue;
                }
                if let Ok(entry) = serde_json::from_str::<AuditLogEntry>(&line) {
                    next_seq = entry.seq.saturating_add(1);
                    prev_hash_hex = entry.entry_hash_hex;
                    if ring_capacity > 0 {
                        if ring.len() == ring_capacity {
                            ring.pop_front();
                        }
                        ring.push_back(entry.event);
                    }
                }
            }
        } else {
            OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&path)
                .map_err(|e| FsError::Io(format!("failed to create audit log {}: {e}", path.display())))?;
        }

        Ok(Self {
            path,
            ring_capacity,
            state: Mutex::new(JsonlState {
                next_seq,
                prev_hash_hex,
                ring,
            }),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Verify an on-disk JSONL audit file's full sequence continuity and BLAKE3 hash chain.
    /// Returns the number of verified entries on success.
    pub fn verify_file(path: impl AsRef<Path>) -> FsResult<u64> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(0);
        }
        let file = File::open(path)
            .map_err(|e| FsError::Io(format!("failed to open audit log {}: {e}", path.display())))?;
        let reader = BufReader::new(file);

        let mut expected_seq = 1u64;
        let mut expected_prev_hash = GENESIS_HASH_HEX.to_string();
        let mut verified = 0u64;

        for (idx, line_res) in reader.lines().enumerate() {
            let line_no = idx + 1;
            let line = line_res.map_err(|e| {
                FsError::CorruptionDetected(format!("audit log read error at line {line_no}: {e}"))
            })?;
            if line.is_empty() {
                return Err(FsError::CorruptionDetected(format!(
                    "unexpected blank line in audit log at line {line_no}"
                )));
            }
            let entry: AuditLogEntry = serde_json::from_str(&line).map_err(|e| {
                FsError::CorruptionDetected(format!(
                    "malformed audit log JSON at line {line_no}: {e}"
                ))
            })?;

            if entry.seq != expected_seq {
                return Err(FsError::CorruptionDetected(format!(
                    "audit log sequence mismatch at line {line_no}: expected seq {expected_seq}, got {}",
                    entry.seq
                )));
            }
            if entry.event.seq != entry.seq {
                return Err(FsError::CorruptionDetected(format!(
                    "audit event seq mismatch at line {line_no}: header seq {}, event seq {}",
                    entry.seq, entry.event.seq
                )));
            }
            if entry.prev_hash_hex != expected_prev_hash {
                return Err(FsError::CorruptionDetected(format!(
                    "audit log prev_hash mismatch at line {line_no} (seq {})",
                    entry.seq
                )));
            }
            let computed = compute_entry_hash(entry.seq, &entry.prev_hash_hex, &entry.event)?;
            if entry.entry_hash_hex != computed {
                return Err(FsError::CorruptionDetected(format!(
                    "audit log entry_hash tamper detected at line {line_no} (seq {})",
                    entry.seq
                )));
            }

            expected_prev_hash = entry.entry_hash_hex;
            expected_seq = expected_seq.saturating_add(1);
            verified += 1;
        }

        Ok(verified)
    }
}

impl AuditSink for JsonlAuditSink {
    fn record(&self, mut event: AuditEvent) -> FsResult<u64> {
        let mut state = self.state.lock();
        if self.path.exists() {
            Self::verify_file(&self.path)?;
        }

        let seq = state.next_seq;
        event.seq = seq;
        let entry_hash_hex = compute_entry_hash(seq, &state.prev_hash_hex, &event)?;
        let entry = AuditLogEntry {
            seq,
            prev_hash_hex: state.prev_hash_hex.clone(),
            entry_hash_hex: entry_hash_hex.clone(),
            event: event.clone(),
        };
        let mut line = serde_json::to_string(&entry)
            .map_err(|e| FsError::Io(format!("failed to encode audit log line: {e}")))?;
        line.push('\n');

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(|e| FsError::Io(format!("failed to open audit log for append: {e}")))?;
        file.write_all(line.as_bytes())
            .map_err(|e| FsError::Io(format!("failed to write audit log entry: {e}")))?;
        file.flush()
            .map_err(|e| FsError::Io(format!("failed to flush audit log: {e}")))?;
        file.sync_data()
            .map_err(|e| FsError::Io(format!("failed to fsync audit log: {e}")))?;

        state.next_seq = seq.saturating_add(1);
        state.prev_hash_hex = entry_hash_hex;
        if self.ring_capacity > 0 {
            if state.ring.len() == self.ring_capacity {
                state.ring.pop_front();
            }
            state.ring.push_back(event);
        }

        Ok(seq)
    }

    fn recent(&self, limit: usize) -> FsResult<Vec<AuditEvent>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let state = self.state.lock();
        let len = state.ring.len();
        let skip = len.saturating_sub(limit);
        Ok(state.ring.iter().skip(skip).cloned().collect())
    }

    fn verify_chain(&self) -> FsResult<()> {
        let _state = self.state.lock();
        Self::verify_file(&self.path).map(|_| ())
    }
}

struct MemoryAuditState {
    next_seq: u64,
    prev_hash_hex: String,
    entries: Vec<AuditLogEntry>,
    ring: VecDeque<AuditEvent>,
}

/// Thread-safe in-memory BLAKE3-chained `AuditSink` with bounded recent query ring.
pub struct MemoryAuditSink {
    ring_capacity: usize,
    state: Mutex<MemoryAuditState>,
}

impl Default for MemoryAuditSink {
    fn default() -> Self {
        Self::new(1024)
    }
}

impl MemoryAuditSink {
    pub fn new(ring_capacity: usize) -> Self {
        Self {
            ring_capacity,
            state: Mutex::new(MemoryAuditState {
                next_seq: 1,
                prev_hash_hex: GENESIS_HASH_HEX.to_string(),
                entries: Vec::new(),
                ring: VecDeque::with_capacity(ring_capacity.min(1024)),
            }),
        }
    }

    pub fn len(&self) -> usize {
        self.state.lock().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl AuditSink for MemoryAuditSink {
    fn record(&self, mut event: AuditEvent) -> FsResult<u64> {
        let mut state = self.state.lock();
        let seq = state.next_seq;
        event.seq = seq;
        let entry_hash_hex = compute_entry_hash(seq, &state.prev_hash_hex, &event)?;
        let entry = AuditLogEntry {
            seq,
            prev_hash_hex: state.prev_hash_hex.clone(),
            entry_hash_hex: entry_hash_hex.clone(),
            event: event.clone(),
        };
        state.entries.push(entry);
        state.next_seq = seq.saturating_add(1);
        state.prev_hash_hex = entry_hash_hex;

        if self.ring_capacity > 0 {
            if state.ring.len() == self.ring_capacity {
                state.ring.pop_front();
            }
            state.ring.push_back(event);
        }
        Ok(seq)
    }

    fn recent(&self, limit: usize) -> FsResult<Vec<AuditEvent>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let state = self.state.lock();
        let len = state.ring.len();
        let skip = len.saturating_sub(limit);
        Ok(state.ring.iter().skip(skip).cloned().collect())
    }

    fn verify_chain(&self) -> FsResult<()> {
        let state = self.state.lock();
        let mut expected_seq = 1u64;
        let mut expected_prev = GENESIS_HASH_HEX.to_string();
        for entry in &state.entries {
            if entry.seq != expected_seq || entry.event.seq != entry.seq {
                return Err(FsError::CorruptionDetected(format!(
                    "memory audit seq mismatch: expected {expected_seq}, got {}",
                    entry.seq
                )));
            }
            if entry.prev_hash_hex != expected_prev {
                return Err(FsError::CorruptionDetected(format!(
                    "memory audit prev_hash mismatch at seq {}",
                    entry.seq
                )));
            }
            let computed = compute_entry_hash(entry.seq, &entry.prev_hash_hex, &entry.event)?;
            if entry.entry_hash_hex != computed {
                return Err(FsError::CorruptionDetected(format!(
                    "memory audit entry_hash mismatch at seq {}",
                    entry.seq
                )));
            }
            expected_prev = entry.entry_hash_hex.clone();
            expected_seq = expected_seq.saturating_add(1);
        }
        Ok(())
    }
}

/// Fan-out `AuditSink` forwarding events to multiple underlying sinks.
#[derive(Default, Clone)]
pub struct CompositeAuditSink {
    sinks: Vec<SharedAuditSink>,
}

impl CompositeAuditSink {
    pub fn new(sinks: Vec<SharedAuditSink>) -> Self {
        Self { sinks }
    }

    pub fn push(&mut self, sink: SharedAuditSink) {
        self.sinks.push(sink);
    }

    pub fn sinks(&self) -> &[SharedAuditSink] {
        &self.sinks
    }
}

impl AuditSink for CompositeAuditSink {
    fn record(&self, event: AuditEvent) -> FsResult<u64> {
        let mut last_seq = 0u64;
        for sink in &self.sinks {
            last_seq = sink.record(event.clone())?;
        }
        Ok(last_seq)
    }

    fn recent(&self, limit: usize) -> FsResult<Vec<AuditEvent>> {
        for sink in &self.sinks {
            let events = sink.recent(limit)?;
            if !events.is_empty() {
                return Ok(events);
            }
        }
        Ok(Vec::new())
    }

    fn verify_chain(&self) -> FsResult<()> {
        for sink in &self.sinks {
            sink.verify_chain()?;
        }
        Ok(())
    }
}
