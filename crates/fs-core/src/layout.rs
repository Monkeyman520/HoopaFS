use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::cache::{DirtyFileState, L1ImmutableBlobCache};
use crate::error::{FsError, FsResult};
use crate::isolation::DualTrackQuota;
use crate::maintenance::pin::ReaderPinRegistry;
use crate::provider::lower::FrozenLower;
use crate::traits::{BlobStore, MetadataStore, ObjectRecord};
use crate::transaction::TxgCoordinator;
use crate::types::{
    BlobId, ContentRevision, DEFAULT_CHUNK_SIZE, ExtentEntry, INLINE_THRESHOLD_DEFAULT,
    INLINE_THRESHOLD_MAX, InodeMeta, LowerExtentRef, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE, ReserveClass,
    SeekWhence, WorkspaceId,
};

const MAX_OVERLAY_EXTENTS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverlayCopyUpMode {
    #[default]
    ExtentCopyUp,
    FullCopyUp,
}

#[derive(Debug, Clone, Copy)]
pub struct LayoutConfig {
    pub inline_threshold: usize,
    pub chunk_size: usize,
}

impl Default for LayoutConfig {
    fn default() -> Self {
        Self {
            inline_threshold: INLINE_THRESHOLD_DEFAULT,
            chunk_size: DEFAULT_CHUNK_SIZE,
        }
    }
}

impl LayoutConfig {
    pub fn validate(&self) -> FsResult<()> {
        if self.inline_threshold > INLINE_THRESHOLD_MAX {
            return Err(FsError::InvalidArgument(format!(
                "inline_threshold {} exceeds hard cap {}",
                self.inline_threshold, INLINE_THRESHOLD_MAX
            )));
        }
        if self.chunk_size < MIN_CHUNK_SIZE || self.chunk_size > MAX_CHUNK_SIZE {
            return Err(FsError::InvalidArgument(format!(
                "chunk_size {} outside [{}..={}]",
                self.chunk_size, MIN_CHUNK_SIZE, MAX_CHUNK_SIZE
            )));
        }
        Ok(())
    }
}

/// Decouples logical file byte layout (Inline / Chunked Extents / Lower Extent Refs / Sparse Zero-Fill)
/// from physical `BlobStore` placement and `LocationGeneration` (ADR-0009, ADR-0010, ADR-0013).
pub struct FileLayoutEngine {
    cfg: LayoutConfig,
    meta: Arc<dyn MetadataStore>,
    blob: Arc<dyn BlobStore>,
    cache: Arc<L1ImmutableBlobCache>,
    pins: Arc<ReaderPinRegistry>,
}

impl FileLayoutEngine {
    pub fn new(
        cfg: LayoutConfig,
        meta: Arc<dyn MetadataStore>,
        blob: Arc<dyn BlobStore>,
        cache: Arc<L1ImmutableBlobCache>,
        pins: Arc<ReaderPinRegistry>,
    ) -> FsResult<Self> {
        cfg.validate()?;
        Ok(Self {
            cfg,
            meta,
            blob,
            cache,
            pins,
        })
    }

    pub fn config(&self) -> LayoutConfig {
        self.cfg
    }

    /// Reads committed bytes `[offset, offset + len)` with L1 cache, `ReaderPin` protection,
    /// `read_blob_range`, and automatic sparse/hole zero-fill (`FS-012`).
    pub fn read_committed_range(
        &self,
        inode: &InodeMeta,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        self.read_committed_range_with_lower(inode, None, offset, len)
    }

    /// Reads committed bytes `[offset, offset + len)`, assembling read-only `lower_extents`
    /// from `FrozenLower` underneath upper `extents` / `inline_data` (`Extent Copy-up`, ADR-054).
    pub fn read_committed_range_with_lower(
        &self,
        inode: &InodeMeta,
        lower: Option<&dyn FrozenLower>,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        if len == 0 || offset >= inode.size {
            return Ok(Bytes::new());
        }
        let avail = (inode.size - offset).min(len as u64) as usize;
        let mut out = vec![0u8; avail];

        if let Some(ref inline) = inode.inline_data {
            let start = offset as usize;
            if start < inline.len() {
                let copy_len = avail.min(inline.len() - start);
                out[..copy_len].copy_from_slice(&inline[start..start + copy_len]);
            }
            return Ok(Bytes::from(out));
        }

        let req_end = offset + avail as u64;

        if !inode.lower_extents.is_empty() {
            let lower_ref = lower.ok_or_else(|| {
                FsError::CorruptionDetected("lower_extents present without FrozenLower".into())
            })?;
            for lext in &inode.lower_extents {
                let lext_end = lext.logical_offset + lext.len;
                if lext_end <= offset || lext.logical_offset >= req_end {
                    continue;
                }
                let overlap_start = offset.max(lext.logical_offset);
                let overlap_end = req_end.min(lext_end);
                let overlap_len = (overlap_end - overlap_start) as usize;
                let dst_off = (overlap_start - offset) as usize;
                let in_ext_off = overlap_start - lext.logical_offset;
                let slice = lower_ref.read_range(
                    lext.lower_inode,
                    lext.lower_offset + in_ext_off,
                    overlap_len,
                )?;
                let copy_len = slice.len().min(overlap_len);
                out[dst_off..dst_off + copy_len].copy_from_slice(&slice[..copy_len]);
            }
        }

        for ext in &inode.extents {
            let ext_end = ext.logical_offset + ext.len;
            if ext_end <= offset || ext.logical_offset >= req_end {
                continue;
            }
            let overlap_start = offset.max(ext.logical_offset);
            let overlap_end = req_end.min(ext_end);
            let overlap_len = (overlap_end - overlap_start) as usize;
            let dst_off = (overlap_start - offset) as usize;
            let in_ext_off = overlap_start - ext.logical_offset;

            let obj = self
                .meta
                .get_object(ext.blob_id)?
                .ok_or_else(|| FsError::CorruptionDetected("dangling extent blob_id".into()))?;

            // Check L1 ImmutableBlobCache first
            if let Some(cached) = self.cache.get(ext.blob_id, obj.location.location_gen) {
                let b_start = (ext.blob_offset + in_ext_off) as usize;
                let b_end = (b_start + overlap_len).min(cached.len());
                if b_start < b_end {
                    out[dst_off..dst_off + (b_end - b_start)]
                        .copy_from_slice(&cached[b_start..b_end]);
                }
                continue;
            }

            // Pin segment during physical range read (INV-023)
            let _pin = self.pins.pin(obj.location.segment_id);
            // Re-fetch latest object location after pinning to catch concurrent compaction
            let latest_obj = self
                .meta
                .get_object(ext.blob_id)?
                .ok_or_else(|| FsError::CorruptionDetected("dangling extent blob_id".into()))?;
            let slice = self.blob.read_blob_range(
                &latest_obj.location,
                ext.blob_offset + in_ext_off,
                overlap_len,
            )?;
            let copy_len = slice.len().min(overlap_len);
            out[dst_off..dst_off + copy_len].copy_from_slice(&slice[..copy_len]);

            // Populate L1 cache when reading whole small/medium chunk or single extent
            if latest_obj.size <= self.cfg.chunk_size as u64 && slice.len() == latest_obj.size as usize
            {
                self.cache
                    .insert(ext.blob_id, latest_obj.location.location_gen, slice);
            }
        }

        Ok(Bytes::from(out))
    }

    /// Reads an inode's range overlaying uncommitted `DirtyFileState` (shared across sessions, INV-013).
    pub fn read_with_dirty(
        &self,
        inode: &InodeMeta,
        dirty: Option<&DirtyFileState>,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        self.read_with_dirty_and_lower(inode, None, dirty, offset, len)
    }

    pub fn read_with_dirty_and_lower(
        &self,
        inode: &InodeMeta,
        lower: Option<&dyn FrozenLower>,
        dirty: Option<&DirtyFileState>,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        let Some(d) = dirty else {
            return self.read_committed_range_with_lower(inode, lower, offset, len);
        };
        let eff_size = d.effective_size(inode.size);
        if len == 0 || offset >= eff_size {
            return Ok(Bytes::new());
        }
        let avail = (eff_size - offset).min(len as u64) as usize;
        let mut out = vec![0u8; avail];

        let base_cap = match d.truncate_floor {
            Some(f) => f.min(eff_size),
            None => inode.size.min(eff_size),
        };
        if offset < base_cap {
            let base_len = (base_cap - offset).min(avail as u64) as usize;
            let base = self.read_committed_range_with_lower(inode, lower, offset, base_len)?;
            let n = base.len().min(base_len);
            out[..n].copy_from_slice(&base[..n]);
        }

        let req_end = offset + avail as u64;
        for (w_off, w_bytes) in &d.writes {
            let w_end = *w_off + w_bytes.len() as u64;
            if w_end <= offset || *w_off >= req_end {
                continue;
            }
            let overlap_start = offset.max(*w_off);
            let overlap_end = req_end.min(w_end);
            let copy_len = (overlap_end - overlap_start) as usize;
            let src_off = (overlap_start - *w_off) as usize;
            let dst_off = (overlap_start - offset) as usize;
            out[dst_off..dst_off + copy_len]
                .copy_from_slice(&w_bytes[src_off..src_off + copy_len]);
        }
        Ok(Bytes::from(out))
    }

    /// Materializes `DirtyFileState` updates into updated `InodeMeta`, newly staged `ObjectRecord`s,
    /// and replaced `BlobId`s to retire.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_flush(
        &self,
        txg: &TxgCoordinator,
        quota: &DualTrackQuota,
        workspace_id: WorkspaceId,
        current: &InodeMeta,
        dirty: &DirtyFileState,
        active_rev: u64,
        now_ns: u64,
    ) -> FsResult<(InodeMeta, Vec<ObjectRecord>, Vec<BlobId>)> {
        self.prepare_flush_chunked_with_lower(
            txg,
            quota,
            workspace_id,
            current,
            None,
            dirty,
            active_rev,
            now_ns,
        )
    }

    /// Overlay-aware flush implementing core **`Extent Copy-up`** (staging ONLY modified byte ranges
    /// as upper blobs while retaining `LowerExtentRef`s for untouched lower regions) and `Full Copy-up` fallback.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_flush_overlay(
        &self,
        txg: &TxgCoordinator,
        quota: &DualTrackQuota,
        workspace_id: WorkspaceId,
        current: &InodeMeta,
        lower: Option<&dyn FrozenLower>,
        copy_up_mode: OverlayCopyUpMode,
        dirty: &DirtyFileState,
        active_rev: u64,
        now_ns: u64,
    ) -> FsResult<(InodeMeta, Vec<ObjectRecord>, Vec<BlobId>)> {
        if lower.is_none() || (current.lower_extents.is_empty() && current.overlay_lower_ino.is_none())
        {
            return self.prepare_flush(
                txg,
                quota,
                workspace_id,
                current,
                dirty,
                active_rev,
                now_ns,
            );
        }

        let new_size = dirty.effective_size(current.size);
        if new_size == 0 || new_size <= self.cfg.inline_threshold as u64 || copy_up_mode == OverlayCopyUpMode::FullCopyUp || current.inline_data.is_some() {
            return self.prepare_flush_chunked_with_lower(
                txg,
                quota,
                workspace_id,
                current,
                lower,
                dirty,
                active_rev,
                now_ns,
            );
        }

        // Extent Copy-up path (ADR-054, ADR-0013):
        let base_cap = match dirty.truncate_floor {
            Some(f) => f.min(new_size),
            None => current.size.min(new_size),
        };
        let dirty_intervals = merge_dirty_intervals(&dirty.writes, new_size);

        // Clip existing lower and upper extents to [0, base_cap) and carve out dirty write intervals.
        let mut surviving_lower = Vec::new();
        for lext in &current.lower_extents {
            let clipped_end = (lext.logical_offset + lext.len).min(base_cap);
            if clipped_end <= lext.logical_offset {
                continue;
            }
            for (sub_s, sub_len) in subtract_intervals(
                lext.logical_offset,
                clipped_end - lext.logical_offset,
                &dirty_intervals,
            ) {
                surviving_lower.push(LowerExtentRef {
                    logical_offset: sub_s,
                    lower_inode: lext.lower_inode,
                    lower_offset: lext.lower_offset + (sub_s - lext.logical_offset),
                    len: sub_len,
                });
            }
        }

        let mut surviving_upper = Vec::new();
        let mut surviving_blobs = BTreeSet::new();
        for ext in &current.extents {
            let clipped_end = (ext.logical_offset + ext.len).min(base_cap);
            if clipped_end <= ext.logical_offset {
                continue;
            }
            for (sub_s, sub_len) in subtract_intervals(
                ext.logical_offset,
                clipped_end - ext.logical_offset,
                &dirty_intervals,
            ) {
                surviving_blobs.insert(ext.blob_id);
                surviving_upper.push(ExtentEntry {
                    logical_offset: sub_s,
                    blob_id: ext.blob_id,
                    blob_offset: ext.blob_offset + (sub_s - ext.logical_offset),
                    len: sub_len,
                });
            }
        }

        let chunk_sz = self.cfg.chunk_size as u64;
        let est_new_extents: usize = dirty_intervals
            .iter()
            .map(|(s, e)| (e - s).div_ceil(chunk_sz) as usize)
            .sum();
        if surviving_lower.len() + surviving_upper.len() + est_new_extents > MAX_OVERLAY_EXTENTS {
            // Bounded fragmentation guard: compact into Full Copy-up chunks.
            return self.prepare_flush_chunked_with_lower(
                txg,
                quota,
                workspace_id,
                current,
                lower,
                dirty,
                active_rev,
                now_ns,
            );
        }

        let mut staged = Vec::new();
        let mut new_upper = Vec::new();
        for (ds, de) in dirty_intervals {
            let mut cur = ds;
            while cur < de {
                let slice_end = (cur + chunk_sz).min(de);
                let slice_len = (slice_end - cur) as usize;
                let bytes = self.read_with_dirty_and_lower(
                    current,
                    lower,
                    Some(dirty),
                    cur,
                    slice_len,
                )?;
                let obj = stage_checked(txg, quota, workspace_id, &bytes, active_rev, &mut staged)?;
                let bid = obj.blob_id;
                staged.push(obj);
                new_upper.push(ExtentEntry {
                    logical_offset: cur,
                    blob_id: bid,
                    blob_offset: 0,
                    len: slice_len as u64,
                });
                cur = slice_end;
            }
        }

        let mut retired = Vec::new();
        let mut seen_retired = BTreeSet::new();
        for old in &current.extents {
            if !surviving_blobs.contains(&old.blob_id) && seen_retired.insert(old.blob_id) {
                retired.push(old.blob_id);
            }
        }

        surviving_upper.extend(new_upper);
        surviving_upper.sort_by_key(|e| e.logical_offset);
        surviving_lower.sort_by_key(|e| e.logical_offset);

        let mut next = current.clone();
        next.size = new_size;
        next.content_rev = ContentRevision(current.content_rev.0 + 1);
        next.mtime_ns = now_ns;
        next.ctime_ns = now_ns;
        next.inline_data = None;
        next.extents = surviving_upper;
        next.lower_extents = surviving_lower;
        Ok((next, staged, retired))
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_flush_chunked_with_lower(
        &self,
        txg: &TxgCoordinator,
        quota: &DualTrackQuota,
        workspace_id: WorkspaceId,
        current: &InodeMeta,
        lower: Option<&dyn FrozenLower>,
        dirty: &DirtyFileState,
        active_rev: u64,
        now_ns: u64,
    ) -> FsResult<(InodeMeta, Vec<ObjectRecord>, Vec<BlobId>)> {
        let mut next = current.clone();
        let new_size = dirty.effective_size(current.size);
        next.size = new_size;
        next.content_rev = ContentRevision(current.content_rev.0 + 1);
        next.mtime_ns = now_ns;
        next.ctime_ns = now_ns;

        let mut staged = Vec::new();
        let mut retired = Vec::new();

        if new_size == 0 {
            for ext in next.extents.drain(..) {
                retired.push(ext.blob_id);
            }
            next.lower_extents.clear();
            next.inline_data = Some(Vec::new());
            return Ok((next, staged, retired));
        }

        if new_size <= self.cfg.inline_threshold as u64 {
            let full =
                self.read_with_dirty_and_lower(current, lower, Some(dirty), 0, new_size as usize)?;
            for ext in next.extents.drain(..) {
                retired.push(ext.blob_id);
            }
            next.lower_extents.clear();
            next.inline_data = Some(full.to_vec());
            return Ok((next, staged, retired));
        }

        let chunk_sz = self.cfg.chunk_size as u64;
        let num_chunks = new_size.div_ceil(chunk_sz);

        let mut existing_chunks: BTreeMap<u64, ExtentEntry> = BTreeMap::new();
        let was_inline = current.inline_data.is_some();
        let mut lower_touched_chunks = BTreeSet::new();
        for lext in &current.lower_extents {
            let start_idx = lext.logical_offset / chunk_sz;
            let end_idx = (lext.logical_offset + lext.len.saturating_sub(1)) / chunk_sz;
            for idx in start_idx..=end_idx {
                if idx < num_chunks {
                    lower_touched_chunks.insert(idx);
                }
            }
        }
        for ext in &current.extents {
            if ext.logical_offset % chunk_sz == 0 && ext.len <= chunk_sz {
                existing_chunks.insert(ext.logical_offset / chunk_sz, ext.clone());
            } else {
                retired.push(ext.blob_id);
            }
        }

        let mut dirty_chunks = BTreeSet::new();
        if was_inline {
            for idx in 0..num_chunks {
                dirty_chunks.insert(idx);
            }
        } else {
            dirty_chunks.extend(lower_touched_chunks);
            for (w_off, w_bytes) in &dirty.writes {
                if w_bytes.is_empty() {
                    continue;
                }
                let start_idx = *w_off / chunk_sz;
                let end_idx = (*w_off + w_bytes.len() as u64 - 1) / chunk_sz;
                for idx in start_idx..=end_idx {
                    if idx < num_chunks {
                        dirty_chunks.insert(idx);
                    }
                }
            }
            if let Some(floor) = dirty.truncate_floor {
                let trunc_idx = floor / chunk_sz;
                if trunc_idx < num_chunks {
                    dirty_chunks.insert(trunc_idx);
                }
                for (&idx, ext) in &existing_chunks {
                    if idx >= num_chunks {
                        retired.push(ext.blob_id);
                    }
                }
            }
        }

        let mut new_extents = Vec::new();
        for idx in 0..num_chunks {
            let c_start = idx * chunk_sz;
            let c_len = (new_size - c_start).min(chunk_sz);

            if !dirty_chunks.contains(&idx) {
                if let Some(ext) = existing_chunks.get(&idx) {
                    if ext.len == c_len {
                        new_extents.push(ext.clone());
                        continue;
                    }
                }
            }

            if let Some(old_ext) = existing_chunks.get(&idx) {
                retired.push(old_ext.blob_id);
            }

            let chunk_bytes = self.read_with_dirty_and_lower(
                current,
                lower,
                Some(dirty),
                c_start,
                c_len as usize,
            )?;
            let obj = stage_checked(
                txg,
                quota,
                workspace_id,
                &chunk_bytes,
                active_rev,
                &mut staged,
            )?;
            let bid = obj.blob_id;
            staged.push(obj);
            new_extents.push(ExtentEntry {
                logical_offset: c_start,
                blob_id: bid,
                blob_offset: 0,
                len: c_len,
            });
        }

        next.inline_data = None;
        next.extents = new_extents;
        next.lower_extents.clear();
        Ok((next, staged, retired))
    }

    /// Punches a zero-filled sparse hole over `[offset, offset + len)` without shrinking `inode.size` (`FS-012`).
    /// Clips/splits overlapping upper `extents` and `lower_extents`, zeros matching `inline_data` bytes
    /// (clearing `inline_data` to `None` when entirely zeroed), and returns retired `BlobId`s plus
    /// reclaimed exclusive physical bytes.
    pub fn punch_hole_inode(
        &self,
        inode: &InodeMeta,
        offset: u64,
        len: u64,
        now_ns: u64,
    ) -> FsResult<(InodeMeta, Vec<BlobId>, u64)> {
        if len == 0 || offset >= inode.size {
            return Ok((inode.clone(), Vec::new(), 0));
        }
        let hole_end = offset.saturating_add(len).min(inode.size);
        let mut next = inode.clone();

        if let Some(ref mut data) = next.inline_data {
            let start = (offset as usize).min(data.len());
            let end = (hole_end as usize).min(data.len());
            if start < end {
                data[start..end].fill(0);
            }
            if data.iter().all(|&b| b == 0) {
                next.inline_data = None;
            }
        }

        let hole_cuts = [(offset, hole_end)];

        let mut next_extents = Vec::with_capacity(inode.extents.len());
        let mut surviving_blobs = BTreeSet::new();
        for ext in &inode.extents {
            for (sub_s, sub_len) in subtract_intervals(ext.logical_offset, ext.len, &hole_cuts) {
                surviving_blobs.insert(ext.blob_id);
                next_extents.push(ExtentEntry {
                    logical_offset: sub_s,
                    blob_id: ext.blob_id,
                    blob_offset: ext.blob_offset + (sub_s - ext.logical_offset),
                    len: sub_len,
                });
            }
        }

        let mut next_lower = Vec::with_capacity(inode.lower_extents.len());
        for lext in &inode.lower_extents {
            for (sub_s, sub_len) in subtract_intervals(lext.logical_offset, lext.len, &hole_cuts) {
                next_lower.push(LowerExtentRef {
                    logical_offset: sub_s,
                    lower_inode: lext.lower_inode,
                    lower_offset: lext.lower_offset + (sub_s - lext.logical_offset),
                    len: sub_len,
                });
            }
        }

        let mut retired_blobs = Vec::new();
        let mut seen_retired = BTreeSet::new();
        let mut reclaimed_exclusive_bytes = 0u64;
        for old in &inode.extents {
            if !surviving_blobs.contains(&old.blob_id) && seen_retired.insert(old.blob_id) {
                retired_blobs.push(old.blob_id);
                if let Some(obj) = self.meta.get_object(old.blob_id)? {
                    reclaimed_exclusive_bytes = reclaimed_exclusive_bytes.saturating_add(obj.size);
                }
            }
        }

        next.extents = next_extents;
        next.lower_extents = next_lower;
        next.content_rev = ContentRevision(inode.content_rev.0 + 1);
        next.mtime_ns = now_ns;
        next.ctime_ns = now_ns;
        Ok((next, retired_blobs, reclaimed_exclusive_bytes))
    }

    /// Extends sparse file size for `fallocate` when `!keep_size` (`FS-012`).
    pub fn allocate_range_inode(
        &self,
        inode: &InodeMeta,
        keep_size: bool,
        offset: u64,
        len: u64,
        now_ns: u64,
    ) -> InodeMeta {
        let mut next = inode.clone();
        if !keep_size {
            let target_end = offset.saturating_add(len);
            if target_end > next.size {
                next.size = target_end;
                next.content_rev = ContentRevision(inode.content_rev.0 + 1);
                next.mtime_ns = now_ns;
                next.ctime_ns = now_ns;
            }
        }
        next
    }

    /// Resolves `SEEK_DATA` / `SEEK_HOLE` across committed inline/upper/lower extents and dirty buffers (`FS-012`).
    pub fn lseek_hole(
        &self,
        inode: &InodeMeta,
        lower: Option<&dyn FrozenLower>,
        dirty: Option<&DirtyFileState>,
        offset: u64,
        whence: SeekWhence,
    ) -> FsResult<u64> {
        let eff_size = dirty.map(|d| d.effective_size(inode.size)).unwrap_or(inode.size);
        if offset >= eff_size {
            return Err(FsError::InvalidArgument("ENXIO: offset past EOF".into()));
        }

        let base_cap = match dirty.and_then(|d| d.truncate_floor) {
            Some(f) => f.min(eff_size),
            None => inode.size.min(eff_size),
        };

        let mut data_intervals: Vec<(u64, u64)> = Vec::new();
        if base_cap > 0 {
            if let Some(ref inline) = inode.inline_data {
                let limit = (inline.len() as u64).min(base_cap) as usize;
                let mut i = 0usize;
                while i < limit {
                    if inline[i] == 0 {
                        i += 1;
                        continue;
                    }
                    let start = i as u64;
                    while i < limit && inline[i] != 0 {
                        i += 1;
                    }
                    data_intervals.push((start, i as u64));
                }
            }

            for ext in &inode.extents {
                let s = ext.logical_offset;
                let e = ext.logical_offset.saturating_add(ext.len).min(base_cap);
                if s < e {
                    data_intervals.push((s, e));
                }
            }

            for lext in &inode.lower_extents {
                let s = lext.logical_offset;
                let e = lext.logical_offset.saturating_add(lext.len).min(base_cap);
                if s < e {
                    if let Some(lower_ref) = lower {
                        let clipped_len = e - s;
                        let mut cur_low = lext.lower_offset;
                        let low_end = lext.lower_offset.saturating_add(clipped_len);
                        while cur_low < low_end {
                            let Ok(data_start) =
                                lower_ref.lseek_hole(lext.lower_inode, cur_low, SeekWhence::Data)
                            else {
                                break;
                            };
                            if data_start < cur_low || data_start >= low_end {
                                break;
                            }
                            let hole_start = match lower_ref.lseek_hole(
                                lext.lower_inode,
                                data_start,
                                SeekWhence::Hole,
                            ) {
                                Ok(h) if h > data_start => h.min(low_end),
                                _ => low_end,
                            };
                            let logical_s = s + (data_start - lext.lower_offset);
                            let logical_e = s + (hole_start - lext.lower_offset);
                            if logical_s < logical_e {
                                data_intervals.push((logical_s, logical_e));
                            }
                            cur_low = hole_start;
                        }
                    } else {
                        data_intervals.push((s, e));
                    }
                }
            }
        }

        if let Some(d) = dirty {
            data_intervals.extend(merge_dirty_intervals(&d.writes, eff_size));
        }

        data_intervals.sort_by_key(|&(s, e)| (s, e));
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(data_intervals.len());
        for (s, e) in data_intervals {
            if s >= e {
                continue;
            }
            if let Some(last) = merged.last_mut() {
                if s <= last.1 {
                    last.1 = last.1.max(e);
                    continue;
                }
            }
            merged.push((s, e));
        }

        match whence {
            SeekWhence::Data => {
                for &(s, e) in &merged {
                    if e > offset {
                        return Ok(offset.max(s));
                    }
                }
                Err(FsError::InvalidArgument(
                    "ENXIO: no data at or after offset".into(),
                ))
            }
            SeekWhence::Hole => {
                for &(s, e) in &merged {
                    if e > offset {
                        if s > offset {
                            return Ok(offset);
                        }
                        return Ok(e);
                    }
                }
                Ok(offset)
            }
        }
    }
}

fn stage_checked(
    txg: &TxgCoordinator,
    quota: &DualTrackQuota,
    workspace_id: WorkspaceId,
    bytes: &[u8],
    active_rev: u64,
    already_staged: &mut Vec<ObjectRecord>,
) -> FsResult<ObjectRecord> {
    if let Err(e) = quota.reserve_exclusive_physical(workspace_id, bytes.len() as u64) {
        for s in already_staged.iter() {
            quota.release_exclusive_physical(workspace_id, s.size);
        }
        return Err(e);
    }
    match txg.stage_blob(bytes, ReserveClass::UserWrite, Some(workspace_id.0), active_rev) {
        Ok(o) => Ok(o),
        Err(e) => {
            quota.release_exclusive_physical(workspace_id, bytes.len() as u64);
            for s in already_staged.iter() {
                quota.release_exclusive_physical(workspace_id, s.size);
            }
            Err(e)
        }
    }
}

fn merge_dirty_intervals(writes: &[(u64, Vec<u8>)], max_end: u64) -> Vec<(u64, u64)> {
    let mut intervals: Vec<(u64, u64)> = writes
        .iter()
        .filter_map(|(off, bytes)| {
            if bytes.is_empty() || *off >= max_end {
                None
            } else {
                Some((*off, (*off + bytes.len() as u64).min(max_end)))
            }
        })
        .collect();
    intervals.sort_by_key(|&(s, e)| (s, e));
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (s, e) in intervals {
        if let Some(last) = merged.last_mut() {
            if s <= last.1 {
                last.1 = last.1.max(e);
                continue;
            }
        }
        merged.push((s, e));
    }
    merged
}

fn subtract_intervals(orig_start: u64, orig_len: u64, sorted_cuts: &[(u64, u64)]) -> Vec<(u64, u64)> {
    if orig_len == 0 {
        return Vec::new();
    }
    let mut cur = orig_start;
    let orig_end = orig_start.saturating_add(orig_len);
    let mut out = Vec::new();
    for &(cs, ce) in sorted_cuts {
        if ce <= cur {
            continue;
        }
        if cs >= orig_end {
            break;
        }
        if cs > cur {
            out.push((cur, cs - cur));
        }
        cur = cur.max(ce);
        if cur >= orig_end {
            break;
        }
    }
    if cur < orig_end {
        out.push((cur, orig_end - cur));
    }
    out
}
