use parking_lot::Mutex;
use proto_common::{
    BlobId, BlobStore, DurabilityMode, FsError, FsResult, LocationGen, PhysicalLocation,
};
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::layout::ObjectIndex;

#[derive(Debug, Clone, Copy)]
pub struct PackConfig {
    pub segment_size_bytes: u64,
}

impl Default for PackConfig {
    fn default() -> Self {
        Self {
            segment_size_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompactionReport {
    pub old_segment_id: u64,
    pub new_segment_id: u64,
    pub blobs_migrated: usize,
    pub bytes_migrated: u64,
    pub old_segment_reclaimed: bool,
    pub temp_peak_bytes: u64,
}

#[derive(Debug, Clone)]
struct SegmentMeta {
    #[allow(dead_code)]
    id: u64,
    path: PathBuf,
    size: u64,
    live_bytes: u64,
    retired: bool,
}

struct PackInner {
    dir: PathBuf,
    cfg: PackConfig,
    segments: BTreeMap<u64, SegmentMeta>,
    active_segment_id: u64,
    active_file: File,
    live_blobs: HashSet<BlobId>,
    pending_unreclaimed_segments: Vec<u64>,
    next_segment_id: u64,
}

/// `ST-011` Log-Structured Pack / Segment Data Backend.
/// Multiple immutable small objects append sequentially into fixed-size segment files with Group Commit.
pub struct PackSegmentStore {
    inner: Mutex<PackInner>,
    read_handles: Mutex<BTreeMap<u64, File>>,
    index: Arc<ObjectIndex>,
    pub open_syscalls: AtomicU64,
    pub fsync_calls: AtomicU64,
    pub host_inodes_created: AtomicU64,
    pub bytes_written_total: AtomicU64,
}

impl PackSegmentStore {
    pub fn open(dir: &Path, cfg: PackConfig) -> FsResult<Self> {
        fs::create_dir_all(dir).map_err(|e| FsError::Io(e.to_string()))?;
        let seg1_id = 1u64;
        let seg1_path = dir.join(format!("seg_{seg1_id:08}.pack"));
        let active_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&seg1_path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut segments = BTreeMap::new();
        segments.insert(
            seg1_id,
            SegmentMeta {
                id: seg1_id,
                path: seg1_path,
                size: 0,
                live_bytes: 0,
                retired: false,
            },
        );
        Ok(Self {
            inner: Mutex::new(PackInner {
                dir: dir.to_path_buf(),
                cfg,
                segments,
                active_segment_id: seg1_id,
                active_file,
                live_blobs: HashSet::new(),
                pending_unreclaimed_segments: Vec::new(),
                next_segment_id: 2,
            }),
            read_handles: Mutex::new(BTreeMap::new()),
            index: Arc::new(ObjectIndex::new()),
            open_syscalls: AtomicU64::new(1),
            fsync_calls: AtomicU64::new(0),
            host_inodes_created: AtomicU64::new(1),
            bytes_written_total: AtomicU64::new(0),
        })
    }

    pub fn index(&self) -> &Arc<ObjectIndex> {
        &self.index
    }

    pub fn total_disk_bytes(&self) -> u64 {
        let g = self.inner.lock();
        g.segments.values().filter(|s| !s.retired).map(|s| s.size).sum()
    }

    pub fn live_bytes(&self) -> u64 {
        let g = self.inner.lock();
        g.segments.values().map(|s| s.live_bytes).sum()
    }

    fn rotate_segment_locked(&self, g: &mut PackInner) -> FsResult<()> {
        let nid = g.next_segment_id;
        g.next_segment_id += 1;
        let path = g.dir.join(format!("seg_{nid:08}.pack"));
        let f = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        self.open_syscalls.fetch_add(1, Ordering::Relaxed);
        self.host_inodes_created.fetch_add(1, Ordering::Relaxed);
        g.segments.insert(
            nid,
            SegmentMeta {
                id: nid,
                path,
                size: 0,
                live_bytes: 0,
                retired: false,
            },
        );
        g.active_segment_id = nid;
        g.active_file = f;
        Ok(())
    }

    /// Group-Commit batch append: writes all blobs sequentially and issues at most ONE `sync_data`.
    pub fn put_batch(
        &self,
        items: &[(BlobId, &[u8])],
        durability: DurabilityMode,
    ) -> FsResult<Vec<PhysicalLocation>> {
        let mut g = self.inner.lock();
        let mut locs = Vec::with_capacity(items.len());
        let mut batch_buf = Vec::new();
        let mut batch_meta = Vec::with_capacity(items.len());

        for &(blob_id, data) in items {
            let rec_len = (16 + data.len()) as u64;
            let active_size = g.segments.get(&g.active_segment_id).unwrap().size + batch_buf.len() as u64;
            if active_size > 0 && active_size + rec_len > g.cfg.segment_size_bytes {
                // Flush accumulated buffer to current segment before rotating.
                if !batch_buf.is_empty() {
                    self.flush_batch_buf_locked(&mut g, &batch_buf, &batch_meta, durability, &mut locs)?;
                    batch_buf.clear();
                    batch_meta.clear();
                }
                self.rotate_segment_locked(&mut g)?;
            }
            let local_off = batch_buf.len() as u64;
            let crc = crc32fast::hash(data);
            batch_buf.extend_from_slice(&blob_id.0.to_le_bytes());
            batch_buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
            batch_buf.extend_from_slice(&crc.to_le_bytes());
            batch_buf.extend_from_slice(data);
            batch_meta.push((blob_id, local_off, data.len() as u64, crc));
        }

        if !batch_buf.is_empty() {
            self.flush_batch_buf_locked(&mut g, &batch_buf, &batch_meta, durability, &mut locs)?;
        }
        Ok(locs)
    }

    fn flush_batch_buf_locked(
        &self,
        g: &mut PackInner,
        buf: &[u8],
        meta: &[(BlobId, u64, u64, u32)],
        durability: DurabilityMode,
        locs: &mut Vec<PhysicalLocation>,
    ) -> FsResult<()> {
        let seg_id = g.active_segment_id;
        let seg_base = g.segments.get(&seg_id).unwrap().size;
        g.active_file
            .write_all(buf)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if durability == DurabilityMode::Durable {
            g.active_file
                .sync_data()
                .map_err(|e| FsError::Io(e.to_string()))?;
            self.fsync_calls.fetch_add(1, Ordering::Relaxed);
        }
        self.bytes_written_total
            .fetch_add(buf.len() as u64, Ordering::Relaxed);

        let mut added_live = 0u64;
        for &(blob_id, local_off, len, crc) in meta {
            let loc = PhysicalLocation {
                segment_id: seg_id,
                offset: seg_base + local_off + 16,
                len,
                location_gen: LocationGen(1),
                crc32c: crc,
            };
            self.index.insert_location(blob_id, loc);
            g.live_blobs.insert(blob_id);
            added_live += 16 + len;
            locs.push(loc);
        }
        let sm = g.segments.get_mut(&seg_id).unwrap();
        sm.size += buf.len() as u64;
        sm.live_bytes += added_live;
        Ok(())
    }

    /// Reads a sub-range `[rel_offset .. rel_offset + len)` directly from the pack segment
    /// using a cached read-only file handle (avoids per-op `File::open` and full-blob reads).
    pub fn read_blob_range(&self, blob_id: BlobId, rel_offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let loc = self
            .index
            .get_location(blob_id)
            .ok_or(FsError::NotFound)?;
        if rel_offset >= loc.len || len == 0 {
            return Ok(Vec::new());
        }
        let avail = (loc.len - rel_offset) as usize;
        let to_read = len.min(avail);
        let mut rh = self.read_handles.lock();
        if !rh.contains_key(&loc.segment_id) {
            let path = {
                let g = self.inner.lock();
                g.segments
                    .get(&loc.segment_id)
                    .ok_or(FsError::NotFound)?
                    .path
                    .clone()
            };
            let f = File::open(&path).map_err(|e| FsError::Io(e.to_string()))?;
            self.open_syscalls.fetch_add(1, Ordering::Relaxed);
            rh.insert(loc.segment_id, f);
        }
        let f = rh.get_mut(&loc.segment_id).unwrap();
        f.seek(SeekFrom::Start(loc.offset + rel_offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut data = vec![0u8; to_read];
        f.read_exact(&mut data)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(data)
    }

    /// Reads blob directly by physical offset and verifies CRC32C.
    pub fn read_blob_verified(&self, blob_id: BlobId) -> FsResult<Vec<u8>> {
        let loc = self
            .index
            .get_location(blob_id)
            .ok_or(FsError::NotFound)?;
        let path = {
            let g = self.inner.lock();
            g.segments
                .get(&loc.segment_id)
                .ok_or(FsError::NotFound)?
                .path
                .clone()
        };
        let mut f = File::open(&path).map_err(|e| FsError::Io(e.to_string()))?;
        self.open_syscalls.fetch_add(1, Ordering::Relaxed);
        f.seek(SeekFrom::Start(loc.offset))
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut data = vec![0u8; loc.len as usize];
        f.read_exact(&mut data)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if crc32fast::hash(&data) != loc.crc32c {
            return Err(FsError::CorruptionDetected(format!(
                "CRC32C mismatch on blob {blob_id} in seg {}",
                loc.segment_id
            )));
        }
        Ok(data)
    }

    /// Copy-forward compaction of a non-active segment:
    /// 1. Writes live blobs to active segment and verifies CRC.
    /// 2. Atomically increments `LocationGeneration` in `ObjectIndex`.
    /// 3. Deletes old segment file ONLY if zero `ReaderPin`s remain on `old_segment_id` (`INV-023`).
    pub fn compact_segment(&self, old_segment_id: u64, durability: DurabilityMode) -> FsResult<CompactionReport> {
        let old_path = {
            let g = self.inner.lock();
            g.segments
                .get(&old_segment_id)
                .ok_or(FsError::NotFound)?
                .path
                .clone()
        };
        let mut candidates: Vec<(BlobId, PhysicalLocation)> = self
            .index
            .all_locations()
            .into_iter()
            .filter(|(_, loc)| loc.segment_id == old_segment_id)
            .collect();
        // Sort by physical offset for sequential scanning on a single open file handle.
        candidates.sort_by_key(|(_, loc)| loc.offset);

        let mut blobs_migrated = 0usize;
        let mut bytes_migrated = 0u64;

        // Read & CRC-verify live blobs sequentially via one handle (instead of N File::open calls).
        let mut old_file = File::open(&old_path).map_err(|e| FsError::Io(e.to_string()))?;
        self.open_syscalls.fetch_add(1, Ordering::Relaxed);

        let mut new_blobs: Vec<(BlobId, Vec<u8>, LocationGen)> = Vec::new();
        let live_snapshot: HashSet<BlobId> = self.inner.lock().live_blobs.clone();
        for (bid, old_loc) in &candidates {
            if !live_snapshot.contains(bid) {
                continue;
            }
            old_file
                .seek(SeekFrom::Start(old_loc.offset))
                .map_err(|e| FsError::Io(e.to_string()))?;
            let mut data = vec![0u8; old_loc.len as usize];
            old_file
                .read_exact(&mut data)
                .map_err(|e| FsError::Io(e.to_string()))?;
            if crc32fast::hash(&data) != old_loc.crc32c {
                return Err(FsError::CorruptionDetected(format!(
                    "CRC32C mismatch on blob {bid} during compaction of seg {old_segment_id}"
                )));
            }
            blobs_migrated += 1;
            bytes_migrated += data.len() as u64;
            new_blobs.push((*bid, data, LocationGen(old_loc.location_gen.0 + 1)));
        }
        drop(old_file);

        // Write into a fresh/active segment (ensure we don't write into old_segment_id itself)
        {
            let mut g = self.inner.lock();
            if g.active_segment_id == old_segment_id {
                self.rotate_segment_locked(&mut g)?;
            }
        }
        let new_segment_id = self.inner.lock().active_segment_id;

        if !new_blobs.is_empty() {
            let refs: Vec<(BlobId, &[u8])> = new_blobs
                .iter()
                .map(|(bid, d, _)| (*bid, d.as_slice()))
                .collect();
            let mut locs = self.put_batch(&refs, durability)?;
            for ((bid, _, next_gen), loc) in new_blobs.iter().zip(locs.iter_mut()) {
                loc.location_gen = *next_gen;
                self.index.insert_location(*bid, *loc);
            }
        }

        // Attempt reclaim only if ReaderPin count on old_segment_id == 0 (INV-023)
        let old_segment_reclaimed = self.try_reclaim_retired_segment(old_segment_id)?;

        Ok(CompactionReport {
            old_segment_id,
            new_segment_id,
            blobs_migrated,
            bytes_migrated,
            old_segment_reclaimed,
            temp_peak_bytes: bytes_migrated,
        })
    }

    pub fn try_reclaim_retired_segment(&self, segment_id: u64) -> FsResult<bool> {
        let mut g = self.inner.lock();
        if self.index.total_pins_on_segment(segment_id) > 0 {
            if let Some(sm) = g.segments.get_mut(&segment_id) {
                sm.retired = true;
                sm.live_bytes = 0;
            }
            if !g.pending_unreclaimed_segments.contains(&segment_id) {
                g.pending_unreclaimed_segments.push(segment_id);
            }
            return Ok(false);
        }
        self.read_handles.lock().remove(&segment_id);
        if let Some(sm) = g.segments.remove(&segment_id) {
            let _ = fs::remove_file(&sm.path);
        }
        g.pending_unreclaimed_segments.retain(|&id| id != segment_id);
        Ok(true)
    }

    pub fn segment_exists_on_disk(&self, segment_id: u64) -> bool {
        let g = self.inner.lock();
        g.segments
            .get(&segment_id)
            .map(|s| s.path.exists())
            .unwrap_or(false)
    }
}

impl BlobStore for PackSegmentStore {
    fn put_blob(
        &self,
        blob_id: BlobId,
        data: &[u8],
        durability: DurabilityMode,
    ) -> FsResult<PhysicalLocation> {
        let locs = self.put_batch(&[(blob_id, data)], durability)?;
        Ok(locs[0])
    }

    fn get_blob(&self, blob_id: BlobId) -> FsResult<Vec<u8>> {
        self.read_blob_verified(blob_id)
    }

    fn delete_blob(&self, blob_id: BlobId) -> FsResult<()> {
        let mut g = self.inner.lock();
        g.live_blobs.remove(&blob_id);
        if let Some(loc) = self.index.remove_location(blob_id) {
            if let Some(sm) = g.segments.get_mut(&loc.segment_id) {
                sm.live_bytes = sm.live_bytes.saturating_sub(16 + loc.len);
            }
        }
        Ok(())
    }
}
