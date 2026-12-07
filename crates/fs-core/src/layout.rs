use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::cache::{DirtyFileState, L1ImmutableBlobCache};
use crate::error::{FsError, FsResult};
use crate::isolation::DualTrackQuota;
use crate::maintenance::pin::ReaderPinRegistry;
use crate::traits::{BlobStore, MetadataStore, ObjectRecord};
use crate::transaction::TxgCoordinator;
use crate::types::{
    BlobId, ContentRevision, DEFAULT_CHUNK_SIZE, ExtentEntry, INLINE_THRESHOLD_DEFAULT,
    INLINE_THRESHOLD_MAX, InodeMeta, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE, ReserveClass, WorkspaceId,
};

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

/// Decouples logical file byte layout (Inline / Chunked Extents / Sparse Zero-Fill)
/// from physical `BlobStore` placement and `LocationGeneration` (ADR-0009, ADR-0010).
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
        let Some(d) = dirty else {
            return self.read_committed_range(inode, offset, len);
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
            let base = self.read_committed_range(inode, offset, base_len)?;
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
            next.inline_data = Some(Vec::new());
            return Ok((next, staged, retired));
        }

        if new_size <= self.cfg.inline_threshold as u64 {
            let full = self.read_with_dirty(current, Some(dirty), 0, new_size as usize)?;
            for ext in next.extents.drain(..) {
                retired.push(ext.blob_id);
            }
            next.inline_data = Some(full.to_vec());
            return Ok((next, staged, retired));
        }

        // Chunked extents layout (> inline_threshold):
        let chunk_sz = self.cfg.chunk_size as u64;
        let num_chunks = new_size.div_ceil(chunk_sz);

        // Map existing chunk-aligned extents
        let mut existing_chunks: BTreeMap<u64, ExtentEntry> = BTreeMap::new();
        let was_inline = current.inline_data.is_some();
        for ext in &current.extents {
            if ext.logical_offset % chunk_sz == 0 && ext.len <= chunk_sz {
                existing_chunks.insert(ext.logical_offset / chunk_sz, ext.clone());
            }
        }

        // Determine which chunk indices are touched by dirty writes, truncation, or inline promotion
        let mut dirty_chunks = std::collections::BTreeSet::new();
        if was_inline {
            for idx in 0..num_chunks {
                dirty_chunks.insert(idx);
            }
        } else {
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

            let chunk_bytes = self.read_with_dirty(current, Some(dirty), c_start, c_len as usize)?;
            if let Err(e) = quota.reserve_exclusive_physical(workspace_id, chunk_bytes.len() as u64)
            {
                for s in &staged {
                    quota.release_exclusive_physical(workspace_id, s.size);
                }
                return Err(e);
            }
            let obj = match txg.stage_blob(
                &chunk_bytes,
                ReserveClass::UserWrite,
                Some(workspace_id.0),
                active_rev,
            ) {
                Ok(o) => o,
                Err(e) => {
                    quota.release_exclusive_physical(workspace_id, chunk_bytes.len() as u64);
                    for s in &staged {
                        quota.release_exclusive_physical(workspace_id, s.size);
                    }
                    return Err(e);
                }
            };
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
        Ok((next, staged, retired))
    }
}
