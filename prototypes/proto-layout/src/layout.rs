use parking_lot::{Mutex, RwLock};
use proto_common::{
    BlobId, BlobStore, DurabilityMode, FsError, FsResult, LocationGen, PhysicalAllocator,
    PhysicalLocation, ReserveClass,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyUpPolicy {
    ExtentCopyUp,
    FullCopyUp,
}

#[derive(Debug, Clone, Copy)]
pub struct FileLayoutConfig {
    pub inline_threshold: usize,
    pub chunk_size: usize,
}

impl Default for FileLayoutConfig {
    fn default() -> Self {
        Self {
            inline_threshold: 1024,
            chunk_size: 256 * 1024,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtentSlice {
    Inline(Vec<u8>),
    BlobExtent {
        logical_offset: u64,
        blob_id: BlobId,
        blob_offset: u64,
        len: u64,
    },
    LowerRef {
        logical_offset: u64,
        lower_offset: u64,
        len: u64,
    },
    ZeroHole {
        logical_offset: u64,
        len: u64,
    },
}

pub trait FrozenLowerSource: Send + Sync {
    fn lower_len(&self) -> u64;
    fn read_lower(&self, offset: u64, len: usize) -> FsResult<Vec<u8>>;
}

pub struct MemFrozenLower {
    pub data: Vec<u8>,
}

impl FrozenLowerSource for MemFrozenLower {
    fn lower_len(&self) -> u64 {
        self.data.len() as u64
    }

    fn read_lower(&self, offset: u64, len: usize) -> FsResult<Vec<u8>> {
        let start = offset as usize;
        if start >= self.data.len() {
            return Ok(Vec::new());
        }
        let end = (start + len).min(self.data.len());
        Ok(self.data[start..end].to_vec())
    }
}

/// Manages immutable blob physical locations, `LocationGeneration`, and active `ReaderPin`s.
pub struct ObjectIndex {
    locations: RwLock<HashMap<BlobId, PhysicalLocation>>,
    /// Active reader pins keyed by `(segment_id, location_gen)` -> pin count.
    pins: Mutex<HashMap<(u64, LocationGen), usize>>,
    pin_id_map: Mutex<HashMap<u64, (u64, LocationGen)>>,
    next_pin_id: AtomicU64,
}

impl ObjectIndex {
    pub fn new() -> Self {
        Self {
            locations: RwLock::new(HashMap::new()),
            pins: Mutex::new(HashMap::new()),
            pin_id_map: Mutex::new(HashMap::new()),
            next_pin_id: AtomicU64::new(1),
        }
    }

    pub fn insert_location(&self, blob_id: BlobId, loc: PhysicalLocation) {
        self.locations.write().insert(blob_id, loc);
    }

    pub fn remove_location(&self, blob_id: BlobId) -> Option<PhysicalLocation> {
        self.locations.write().remove(&blob_id)
    }

    pub fn get_location(&self, blob_id: BlobId) -> Option<PhysicalLocation> {
        self.locations.read().get(&blob_id).copied()
    }

    pub fn all_locations(&self) -> Vec<(BlobId, PhysicalLocation)> {
        self.locations
            .read()
            .iter()
            .map(|(&id, &loc)| (id, loc))
            .collect()
    }

    pub fn active_pin_count(&self, segment_id: u64, location_gen: LocationGen) -> usize {
        self.pins
            .lock()
            .get(&(segment_id, location_gen))
            .copied()
            .unwrap_or(0)
    }

    pub fn total_pins_on_segment(&self, segment_id: u64) -> usize {
        self.pins
            .lock()
            .iter()
            .filter(|((seg, _), _)| *seg == segment_id)
            .map(|(_, &c)| c)
            .sum()
    }
}

impl Default for ObjectIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalAllocator for ObjectIndex {
    fn stage_blob(
        &self,
        _blob_id: BlobId,
        _data: &[u8],
        _reserve: ReserveClass,
    ) -> FsResult<PhysicalLocation> {
        Err(FsError::NotSupported)
    }

    fn publish_blob(&self, _blob_id: BlobId) -> FsResult<()> {
        Ok(())
    }

    fn retire_blob(&self, _blob_id: BlobId) -> FsResult<()> {
        Ok(())
    }

    fn lookup_location(&self, blob_id: BlobId) -> FsResult<Option<PhysicalLocation>> {
        Ok(self.get_location(blob_id))
    }

    fn acquire_reader_pin(&self, segment_id: u64, location_gen: LocationGen) -> FsResult<u64> {
        let pin_id = self.next_pin_id.fetch_add(1, Ordering::Relaxed);
        *self.pins.lock().entry((segment_id, location_gen)).or_insert(0) += 1;
        self.pin_id_map.lock().insert(pin_id, (segment_id, location_gen));
        Ok(pin_id)
    }

    fn release_reader_pin(&self, pin_id: u64) {
        if let Some(key) = self.pin_id_map.lock().remove(&pin_id) {
            let mut pins = self.pins.lock();
            if let Some(cnt) = pins.get_mut(&key) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    pins.remove(&key);
                }
            }
        }
    }
}

pub struct PinGuard<'a> {
    index: &'a ObjectIndex,
    pin_id: u64,
}

impl<'a> PinGuard<'a> {
    pub fn acquire(index: &'a ObjectIndex, segment_id: u64, location_gen: LocationGen) -> FsResult<Self> {
        let pin_id = index.acquire_reader_pin(segment_id, location_gen)?;
        Ok(Self { index, pin_id })
    }
}

impl Drop for PinGuard<'_> {
    fn drop(&mut self) {
        self.index.release_reader_pin(self.pin_id);
    }
}

/// Decoupled File Layout Engine supporting Inline / Chunk / Extent / Overlay Extent Copy-up.
pub struct FileLayoutEngine<S: BlobStore> {
    store: Arc<S>,
    cfg: FileLayoutConfig,
    next_blob_id: AtomicU64,
    bytes_written_blobs: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct LogicalFileLayout {
    pub logical_size: u64,
    pub inline_data: Option<Vec<u8>>,
    /// Ordered non-overlapping extents keyed by logical_offset.
    pub extents: BTreeMap<u64, ExtentSlice>,
}

impl<S: BlobStore> FileLayoutEngine<S> {
    pub fn new(store: Arc<S>, cfg: FileLayoutConfig) -> Self {
        Self {
            store,
            cfg,
            next_blob_id: AtomicU64::new(1),
            bytes_written_blobs: AtomicU64::new(0),
        }
    }

    pub fn bytes_written_to_store(&self) -> u64 {
        self.bytes_written_blobs.load(Ordering::Relaxed)
    }

    pub fn create_from_lower(lower: &dyn FrozenLowerSource) -> LogicalFileLayout {
        let len = lower.lower_len();
        let mut extents = BTreeMap::new();
        if len > 0 {
            extents.insert(
                0,
                ExtentSlice::LowerRef {
                    logical_offset: 0,
                    lower_offset: 0,
                    len,
                },
            );
        }
        LogicalFileLayout {
            logical_size: len,
            inline_data: None,
            extents,
        }
    }

    pub fn write_full(
        &self,
        data: &[u8],
        durability: DurabilityMode,
    ) -> FsResult<LogicalFileLayout> {
        if data.len() <= self.cfg.inline_threshold {
            return Ok(LogicalFileLayout {
                logical_size: data.len() as u64,
                inline_data: Some(data.to_vec()),
                extents: BTreeMap::new(),
            });
        }
        let mut extents = BTreeMap::new();
        let mut offset = 0usize;
        while offset < data.len() {
            let end = (offset + self.cfg.chunk_size).min(data.len());
            let slice = &data[offset..end];
            let bid = BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed));
            self.store.put_blob(bid, slice, durability)?;
            self.bytes_written_blobs
                .fetch_add(slice.len() as u64, Ordering::Relaxed);
            extents.insert(
                offset as u64,
                ExtentSlice::BlobExtent {
                    logical_offset: offset as u64,
                    blob_id: bid,
                    blob_offset: 0,
                    len: slice.len() as u64,
                },
            );
            offset = end;
        }
        Ok(LogicalFileLayout {
            logical_size: data.len() as u64,
            inline_data: None,
            extents,
        })
    }

    /// Overwrites `[offset .. offset + data.len())`, using either `ExtentCopyUp` or `FullCopyUp`
    /// when a FrozenLower is attached, and zero-filling gaps past EOF (`FS-012` P0 guarantee).
    pub fn write_at(
        &self,
        layout: &mut LogicalFileLayout,
        offset: u64,
        data: &[u8],
        policy: CopyUpPolicy,
        lower: Option<&dyn FrozenLowerSource>,
        durability: DurabilityMode,
    ) -> FsResult<()> {
        if policy == CopyUpPolicy::FullCopyUp {
            if layout
                .extents
                .values()
                .any(|e| matches!(e, ExtentSlice::LowerRef { .. }))
            {
                let full_len = layout.logical_size.max(offset + data.len() as u64) as usize;
                let mut full = self.read_range(layout, 0, full_len, lower)?;
                if full.len() < full_len {
                    full.resize(full_len, 0);
                }
                let start = offset as usize;
                full[start..start + data.len()].copy_from_slice(data);
                *layout = self.write_full(&full, durability)?;
                return Ok(());
            }
        }

        // Handle inline promotion if currently inline
        if let Some(mut inline) = layout.inline_data.take() {
            let new_len = (offset as usize + data.len()).max(inline.len());
            if new_len <= self.cfg.inline_threshold {
                if inline.len() < new_len {
                    inline.resize(new_len, 0);
                }
                inline[offset as usize..offset as usize + data.len()].copy_from_slice(data);
                layout.logical_size = new_len as u64;
                layout.inline_data = Some(inline);
                return Ok(());
            } else {
                // Promote existing inline bytes to an extent
                let bid = BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed));
                self.store.put_blob(bid, &inline, durability)?;
                self.bytes_written_blobs
                    .fetch_add(inline.len() as u64, Ordering::Relaxed);
                layout.extents.insert(
                    0,
                    ExtentSlice::BlobExtent {
                        logical_offset: 0,
                        blob_id: bid,
                        blob_offset: 0,
                        len: inline.len() as u64,
                    },
                );
            }
        }

        let write_start = offset;
        let write_end = offset + data.len() as u64;

        // Split/clip any overlapping extents around [write_start, write_end)
        let old_extents = std::mem::take(&mut layout.extents);
        for (ext_start, ext) in old_extents {
            let ext_len = extent_len(&ext);
            let ext_end = ext_start + ext_len;
            if ext_end <= write_start || ext_start >= write_end {
                layout.extents.insert(ext_start, ext);
                continue;
            }
            if ext_start < write_start {
                let left = clip_extent(&ext, ext_start, write_start - ext_start);
                layout.extents.insert(ext_start, left);
            }
            if ext_end > write_end {
                let skip = write_end - ext_start;
                let right = shift_extent(&ext, skip, ext_end - write_end);
                layout.extents.insert(write_end, right);
            }
        }

        // Write new delta extent(s) in chunk_size units
        let mut pos = 0usize;
        while pos < data.len() {
            let end = (pos + self.cfg.chunk_size).min(data.len());
            let chunk = &data[pos..end];
            let bid = BlobId(self.next_blob_id.fetch_add(1, Ordering::Relaxed));
            self.store.put_blob(bid, chunk, durability)?;
            self.bytes_written_blobs
                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
            let loff = write_start + pos as u64;
            layout.extents.insert(
                loff,
                ExtentSlice::BlobExtent {
                    logical_offset: loff,
                    blob_id: bid,
                    blob_offset: 0,
                    len: chunk.len() as u64,
                },
            );
            pos = end;
        }
        if write_end > layout.logical_size {
            layout.logical_size = write_end;
        }
        Ok(())
    }

    pub fn read_range(
        &self,
        layout: &LogicalFileLayout,
        offset: u64,
        len: usize,
        lower: Option<&dyn FrozenLowerSource>,
    ) -> FsResult<Vec<u8>> {
        if offset >= layout.logical_size || len == 0 {
            return Ok(Vec::new());
        }
        let read_end = (offset + len as u64).min(layout.logical_size);
        let out_len = (read_end - offset) as usize;
        // Zero-filled buffer handles EOF-extension gaps and sparse holes automatically.
        let mut out = vec![0u8; out_len];

        if let Some(ref inline) = layout.inline_data {
            let s = offset as usize;
            let e = read_end as usize;
            let avail_e = e.min(inline.len());
            if s < avail_e {
                out[..avail_e - s].copy_from_slice(&inline[s..avail_e]);
            }
            return Ok(out);
        }

        for (&ext_start, ext) in &layout.extents {
            let ext_len = extent_len(ext);
            let ext_end = ext_start + ext_len;
            if ext_end <= offset || ext_start >= read_end {
                continue;
            }
            let ov_start = ext_start.max(offset);
            let ov_end = ext_end.min(read_end);
            let ov_len = (ov_end - ov_start) as usize;
            let in_ext_off = ov_start - ext_start;
            let out_off = (ov_start - offset) as usize;

            match ext {
                ExtentSlice::BlobExtent {
                    blob_id,
                    blob_offset,
                    ..
                } => {
                    let blob = self.store.get_blob(*blob_id)?;
                    let bs = (blob_offset + in_ext_off) as usize;
                    out[out_off..out_off + ov_len].copy_from_slice(&blob[bs..bs + ov_len]);
                }
                ExtentSlice::LowerRef { lower_offset, .. } => {
                    let src = lower.ok_or_else(|| {
                        FsError::Io("missing FrozenLowerSource for LowerRef".into())
                    })?;
                    let data = src.read_lower(lower_offset + in_ext_off, ov_len)?;
                    let copy_n = data.len().min(ov_len);
                    out[out_off..out_off + copy_n].copy_from_slice(&data[..copy_n]);
                }
                ExtentSlice::ZeroHole { .. } | ExtentSlice::Inline(_) => {}
            }
        }
        Ok(out)
    }
}

fn extent_len(ext: &ExtentSlice) -> u64 {
    match ext {
        ExtentSlice::Inline(v) => v.len() as u64,
        ExtentSlice::BlobExtent { len, .. }
        | ExtentSlice::LowerRef { len, .. }
        | ExtentSlice::ZeroHole { len, .. } => *len,
    }
}

fn clip_extent(ext: &ExtentSlice, new_logical_off: u64, new_len: u64) -> ExtentSlice {
    match ext {
        ExtentSlice::BlobExtent {
            blob_id,
            blob_offset,
            ..
        } => ExtentSlice::BlobExtent {
            logical_offset: new_logical_off,
            blob_id: *blob_id,
            blob_offset: *blob_offset,
            len: new_len,
        },
        ExtentSlice::LowerRef { lower_offset, .. } => ExtentSlice::LowerRef {
            logical_offset: new_logical_off,
            lower_offset: *lower_offset,
            len: new_len,
        },
        ExtentSlice::ZeroHole { .. } => ExtentSlice::ZeroHole {
            logical_offset: new_logical_off,
            len: new_len,
        },
        ExtentSlice::Inline(v) => ExtentSlice::Inline(v[..new_len as usize].to_vec()),
    }
}

fn shift_extent(ext: &ExtentSlice, skip: u64, new_len: u64) -> ExtentSlice {
    match ext {
        ExtentSlice::BlobExtent {
            logical_offset,
            blob_id,
            blob_offset,
            ..
        } => ExtentSlice::BlobExtent {
            logical_offset: logical_offset + skip,
            blob_id: *blob_id,
            blob_offset: blob_offset + skip,
            len: new_len,
        },
        ExtentSlice::LowerRef {
            logical_offset,
            lower_offset,
            ..
        } => ExtentSlice::LowerRef {
            logical_offset: logical_offset + skip,
            lower_offset: lower_offset + skip,
            len: new_len,
        },
        ExtentSlice::ZeroHole { logical_offset, .. } => ExtentSlice::ZeroHole {
            logical_offset: logical_offset + skip,
            len: new_len,
        },
        ExtentSlice::Inline(v) => ExtentSlice::Inline(v[skip as usize..].to_vec()),
    }
}
