use bytes::Bytes;
use fs_core::{
    BackendCapabilities, BlobId, BlobStore, CURRENT_FORMAT_VERSION, DurabilityDevice,
    DurabilityMode, FORMAT_HEADER_LEN, FormatHeader, FsError, FsResult, LocationGeneration,
    MAGIC_PACK, PACK_SEGMENT_SIZE_DEFAULT, PACK_SEGMENT_SIZE_MAX, PACK_SEGMENT_SIZE_MIN,
    PhysicalLocation, PoolCapacityStats, PoolReservesConfig, ReserveClass, SegmentInfo,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const RECORD_HEADER_LEN: usize = 20; // blob_id(8) + len(8) + crc32c(4)

#[derive(Debug, Clone, Copy)]
pub struct PackConfig {
    pub segment_size_bytes: u64,
    pub durability: DurabilityMode,
    pub reserves: PoolReservesConfig,
}

impl Default for PackConfig {
    fn default() -> Self {
        Self {
            segment_size_bytes: PACK_SEGMENT_SIZE_DEFAULT,
            durability: DurabilityMode::Durable,
            reserves: PoolReservesConfig::default(),
        }
    }
}

impl PackConfig {
    pub fn validate(&self) -> FsResult<()> {
        if self.segment_size_bytes < PACK_SEGMENT_SIZE_MIN
            || self.segment_size_bytes > PACK_SEGMENT_SIZE_MAX
        {
            return Err(FsError::InvalidArgument(format!(
                "pack segment_size_bytes {} outside allowed range [{}..={}]",
                self.segment_size_bytes, PACK_SEGMENT_SIZE_MIN, PACK_SEGMENT_SIZE_MAX
            )));
        }
        Ok(())
    }
}

struct HostSegmentHandle {
    path: PathBuf,
    writer: Option<File>,
    reader: File,
    size: u64,
    sealed: bool,
}

enum PackBacking {
    Host {
        dir: PathBuf,
        segments: BTreeMap<u64, HostSegmentHandle>,
    },
    Device {
        device: Arc<dyn DurabilityDevice>,
        segments: BTreeMap<u64, SegmentInfo>,
    },
}

struct PackInner {
    cfg: PackConfig,
    backing: PackBacking,
    active_segment_id: u64,
    next_segment_id: u64,
    used_bytes: u64,
    dirty_segments: Vec<u64>,
}

/// `ST-011` Log-Structured Pack / Segment Data Backend (ADR-0009, ADR-0010).
/// Supports cached range reads (`read_blob_range`), `FMT-001` headers, and physical reserve checks.
pub struct PackSegmentStore {
    inner: Mutex<PackInner>,
    next_blob_id: AtomicU64,
}

impl PackSegmentStore {
    pub fn open_dir(dir: &Path, cfg: PackConfig) -> FsResult<Self> {
        cfg.validate()?;
        fs::create_dir_all(dir).map_err(|e| FsError::Io(e.to_string()))?;

        let mut segments = BTreeMap::new();
        let mut max_seg_id = 0u64;
        let mut max_blob_id = 0u64;
        let mut used_bytes = 0u64;

        let mut existing: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(dir).map_err(|e| FsError::Io(e.to_string()))? {
            let entry = entry.map_err(|e| FsError::Io(e.to_string()))?;
            let name = entry.file_name();
            let s = name.to_string_lossy();
            if let Some(rest) = s.strip_prefix("seg_") {
                if let Some(num) = rest.strip_suffix(".pack") {
                    if let Ok(id) = num.parse::<u64>() {
                        existing.push((id, entry.path()));
                    }
                }
            }
        }
        existing.sort_by_key(|(id, _)| *id);

        for (seg_id, path) in existing {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let len = f.metadata().map_err(|e| FsError::Io(e.to_string()))?.len();
            if (len as usize) < FORMAT_HEADER_LEN {
                return Err(FsError::IncompatibleFormat(format!(
                    "segment {} missing FMT-001 header",
                    seg_id
                )));
            }
            let mut hbuf = [0u8; FORMAT_HEADER_LEN];
            f.read_exact(&mut hbuf)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let hdr = FormatHeader::decode(&hbuf)?;
            hdr.validate(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0)?;

            // Scan framed records to recover max blob id (and skip torn trailing record if any)
            let mut pos = FORMAT_HEADER_LEN as u64;
            let mut rh = [0u8; RECORD_HEADER_LEN];
            while pos + RECORD_HEADER_LEN as u64 <= len {
                f.seek(SeekFrom::Start(pos))
                    .map_err(|e| FsError::Io(e.to_string()))?;
                if f.read_exact(&mut rh).is_err() {
                    break;
                }
                let bid = u64::from_le_bytes(rh[0..8].try_into().unwrap());
                let rlen = u64::from_le_bytes(rh[8..16].try_into().unwrap());
                if pos + RECORD_HEADER_LEN as u64 + rlen > len {
                    break;
                }
                max_blob_id = max_blob_id.max(bid);
                pos += RECORD_HEADER_LEN as u64 + rlen;
            }
            if pos < len {
                f.set_len(pos).map_err(|e| FsError::Io(e.to_string()))?;
            }
            used_bytes += pos;
            max_seg_id = max_seg_id.max(seg_id);

            let reader = f.try_clone().map_err(|e| FsError::Io(e.to_string()))?;
            segments.insert(
                seg_id,
                HostSegmentHandle {
                    path,
                    writer: Some(f),
                    reader,
                    size: pos,
                    sealed: false,
                },
            );
        }

        let active_segment_id = if let Some((&last_id, _)) = segments.iter().next_back() {
            last_id
        } else {
            let seg_id = 1;
            let handle = Self::create_host_segment(dir, seg_id, cfg.durability)?;
            used_bytes += handle.size;
            segments.insert(seg_id, handle);
            max_seg_id = 1;
            seg_id
        };

        Ok(Self {
            inner: Mutex::new(PackInner {
                cfg,
                backing: PackBacking::Host {
                    dir: dir.to_path_buf(),
                    segments,
                },
                active_segment_id,
                next_segment_id: max_seg_id + 1,
                used_bytes,
                dirty_segments: Vec::new(),
            }),
            next_blob_id: AtomicU64::new(max_blob_id + 1),
        })
    }

    pub fn open_with_device(
        device: Arc<dyn DurabilityDevice>,
        cfg: PackConfig,
        existing_segments: &[u64],
    ) -> FsResult<Self> {
        cfg.validate()?;
        let mut segments = BTreeMap::new();
        let mut max_seg_id = 0u64;
        let mut max_blob_id = 0u64;
        let mut used_bytes = 0u64;

        for &seg_id in existing_segments {
            let len = match device.file_len(seg_id) {
                Ok(l) => l,
                Err(FsError::NotFound) => continue,
                Err(e) => return Err(e),
            };
            if (len as usize) < FORMAT_HEADER_LEN {
                return Err(FsError::IncompatibleFormat("segment header missing".into()));
            }
            let hbuf = device.read_at(seg_id, 0, FORMAT_HEADER_LEN)?;
            let hdr = FormatHeader::decode(&hbuf)?;
            hdr.validate(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0)?;
            let mut pos = FORMAT_HEADER_LEN as u64;
            while pos + RECORD_HEADER_LEN as u64 <= len {
                let rh = device.read_at(seg_id, pos, RECORD_HEADER_LEN)?;
                let bid = u64::from_le_bytes(rh[0..8].try_into().unwrap());
                let rlen = u64::from_le_bytes(rh[8..16].try_into().unwrap());
                if pos + RECORD_HEADER_LEN as u64 + rlen > len {
                    break;
                }
                max_blob_id = max_blob_id.max(bid);
                pos += RECORD_HEADER_LEN as u64 + rlen;
            }
            used_bytes += pos;
            max_seg_id = max_seg_id.max(seg_id);
            segments.insert(
                seg_id,
                SegmentInfo {
                    segment_id: seg_id,
                    total_bytes: pos,
                    sealed: false,
                },
            );
        }

        let active_segment_id = if let Some((&last_id, _)) = segments.iter().next_back() {
            last_id
        } else {
            let seg_id = 1;
            let hdr = FormatHeader::new(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
            device.write_at(seg_id, 0, &hdr, ReserveClass::MetadataReserve)?;
            if cfg.durability == DurabilityMode::Durable {
                device.sync_data(seg_id)?;
            }
            used_bytes += hdr.len() as u64;
            segments.insert(
                seg_id,
                SegmentInfo {
                    segment_id: seg_id,
                    total_bytes: hdr.len() as u64,
                    sealed: false,
                },
            );
            max_seg_id = 1;
            seg_id
        };

        Ok(Self {
            inner: Mutex::new(PackInner {
                cfg,
                backing: PackBacking::Device { device, segments },
                active_segment_id,
                next_segment_id: max_seg_id + 1,
                used_bytes,
                dirty_segments: Vec::new(),
            }),
            next_blob_id: AtomicU64::new(max_blob_id + 1),
        })
    }

    fn create_host_segment(
        dir: &Path,
        seg_id: u64,
        durability: DurabilityMode,
    ) -> FsResult<HostSegmentHandle> {
        let path = dir.join(format!("seg_{seg_id:06}.pack"));
        let mut f = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let hdr = FormatHeader::new(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
        f.write_all(&hdr).map_err(|e| FsError::Io(e.to_string()))?;
        if durability == DurabilityMode::Durable {
            f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
            if let Ok(df) = File::open(dir) {
                let _ = df.sync_all();
            }
        }
        let reader = f.try_clone().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(HostSegmentHandle {
            path,
            writer: Some(f),
            reader,
            size: hdr.len() as u64,
            sealed: false,
        })
    }

    pub fn active_segment_id(&self) -> u64 {
        self.inner.lock().active_segment_id
    }

    pub fn segment_size_bytes(&self) -> u64 {
        self.inner.lock().cfg.segment_size_bytes
    }

    /// Forces rotation to a new active segment (useful for compaction testing).
    pub fn seal_and_rotate(&self) -> FsResult<u64> {
        let mut g = self.inner.lock();
        let new_id = g.next_segment_id;
        g.next_segment_id += 1;
        let old_id = g.active_segment_id;
        let durability = g.cfg.durability;

        let added_bytes = match &mut g.backing {
            PackBacking::Host { dir, segments } => {
                if let Some(old) = segments.get_mut(&old_id) {
                    old.sealed = true;
                    if let Some(w) = old.writer.take() {
                        let _ = w.sync_data();
                    }
                }
                let seg = Self::create_host_segment(dir, new_id, durability)?;
                let sz = seg.size;
                segments.insert(new_id, seg);
                sz
            }
            PackBacking::Device { device, segments } => {
                if let Some(old) = segments.get_mut(&old_id) {
                    old.sealed = true;
                    device.sync_data(old_id)?;
                }
                let hdr = FormatHeader::new(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
                device.write_at(new_id, 0, &hdr, ReserveClass::MetadataReserve)?;
                let sz = hdr.len() as u64;
                segments.insert(
                    new_id,
                    SegmentInfo {
                        segment_id: new_id,
                        total_bytes: sz,
                        sealed: false,
                    },
                );
                sz
            }
        };
        g.used_bytes += added_bytes;
        g.active_segment_id = new_id;
        Ok(new_id)
    }
}

impl BlobStore for PackSegmentStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: self.inner.lock().cfg.durability != DurabilityMode::Volatile,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: true,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_full_encryption: false,
            supports_keychain: false,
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
        let mut g = self.inner.lock();
        let rec_total = RECORD_HEADER_LEN as u64 + data.len() as u64;
        let projected = g.used_bytes.saturating_add(rec_total);
        if projected > g.cfg.reserves.limit_for(reserve) {
            return Err(FsError::NoSpace);
        }

        let seg_cap = g.cfg.segment_size_bytes;
        let need_rotate = match &g.backing {
            PackBacking::Host { segments, .. } => segments
                .get(&g.active_segment_id)
                .map(|s| s.size > FORMAT_HEADER_LEN as u64 && s.size + rec_total > seg_cap)
                .unwrap_or(true),
            PackBacking::Device { segments, .. } => segments
                .get(&g.active_segment_id)
                .map(|s| s.total_bytes > FORMAT_HEADER_LEN as u64 && s.total_bytes + rec_total > seg_cap)
                .unwrap_or(true),
        };

        if need_rotate {
            let new_id = g.next_segment_id;
            g.next_segment_id += 1;
            let old_id = g.active_segment_id;
            let dur = g.cfg.durability;
            let added_bytes = match &mut g.backing {
                PackBacking::Host { dir, segments } => {
                    if let Some(old) = segments.get_mut(&old_id) {
                        old.sealed = true;
                        if let Some(w) = old.writer.take() {
                            if dur == DurabilityMode::Durable {
                                w.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
                            }
                        }
                    }
                    let seg = Self::create_host_segment(dir, new_id, dur)?;
                    let sz = seg.size;
                    segments.insert(new_id, seg);
                    sz
                }
                PackBacking::Device { device, segments } => {
                    if let Some(old) = segments.get_mut(&old_id) {
                        old.sealed = true;
                        if dur == DurabilityMode::Durable {
                            device.sync_data(old_id)?;
                        }
                    }
                    let hdr = FormatHeader::new(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
                    device.write_at(new_id, 0, &hdr, ReserveClass::MetadataReserve)?;
                    let sz = hdr.len() as u64;
                    segments.insert(
                        new_id,
                        SegmentInfo {
                            segment_id: new_id,
                            total_bytes: sz,
                            sealed: false,
                        },
                    );
                    sz
                }
            };
            g.used_bytes += added_bytes;
            g.active_segment_id = new_id;
        }

        let crc = crc32fast::hash(data);
        let mut frame = Vec::with_capacity(RECORD_HEADER_LEN + data.len());
        frame.extend_from_slice(&blob_id.0.to_le_bytes());
        frame.extend_from_slice(&(data.len() as u64).to_le_bytes());
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(data);

        let active_id = g.active_segment_id;
        let payload_offset = match &mut g.backing {
            PackBacking::Host { segments, .. } => {
                let seg = segments.get_mut(&active_id).ok_or(FsError::NotFound)?;
                let w = seg
                    .writer
                    .as_mut()
                    .ok_or_else(|| FsError::Io("active segment writer closed".into()))?;
                w.seek(SeekFrom::Start(seg.size))
                    .map_err(|e| FsError::Io(e.to_string()))?;
                w.write_all(&frame).map_err(|e| FsError::Io(e.to_string()))?;
                let payload_off = seg.size + RECORD_HEADER_LEN as u64;
                seg.size += frame.len() as u64;
                payload_off
            }
            PackBacking::Device { device, segments } => {
                let seg = segments.get_mut(&active_id).ok_or(FsError::NotFound)?;
                device.write_at(active_id, seg.total_bytes, &frame, reserve)?;
                let payload_off = seg.total_bytes + RECORD_HEADER_LEN as u64;
                seg.total_bytes += frame.len() as u64;
                payload_off
            }
        };

        g.used_bytes += frame.len() as u64;
        if !g.dirty_segments.contains(&active_id) {
            g.dirty_segments.push(active_id);
        }

        Ok(PhysicalLocation {
            segment_id: active_id,
            offset: payload_offset,
            len: data.len() as u64,
            location_gen: LocationGeneration(1),
            crc32c: crc,
        })
    }

    fn sync_staged(&self) -> FsResult<()> {
        let mut g = self.inner.lock();
        if g.cfg.durability == DurabilityMode::Volatile {
            g.dirty_segments.clear();
            return Ok(());
        }
        let dirty = std::mem::take(&mut g.dirty_segments);
        match &mut g.backing {
            PackBacking::Host { dir, segments } => {
                for sid in dirty {
                    if let Some(seg) = segments.get_mut(&sid) {
                        if let Some(w) = seg.writer.as_mut() {
                            w.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
                        }
                    }
                }
                if let Ok(df) = File::open(dir) {
                    let _ = df.sync_all();
                }
            }
            PackBacking::Device { device, .. } => {
                for sid in dirty {
                    device.sync_data(sid)?;
                }
            }
        }
        Ok(())
    }

    fn read_blob(&self, location: &PhysicalLocation) -> FsResult<Bytes> {
        let mut g = self.inner.lock();
        let buf = match &mut g.backing {
            PackBacking::Host { segments, .. } => {
                let seg = segments.get_mut(&location.segment_id).ok_or(FsError::NotFound)?;
                let mut buf = vec![0u8; location.len as usize];
                seg.reader
                    .seek(SeekFrom::Start(location.offset))
                    .map_err(|e| FsError::Io(e.to_string()))?;
                seg.reader
                    .read_exact(&mut buf)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                buf
            }
            PackBacking::Device { device, .. } => {
                let buf = device.read_at(
                    location.segment_id,
                    location.offset,
                    location.len as usize,
                )?;
                if buf.len() != location.len as usize {
                    return Err(FsError::CorruptionDetected("truncated pack blob".into()));
                }
                buf
            }
        };
        if crc32fast::hash(&buf) != location.crc32c {
            return Err(FsError::CorruptionDetected(format!(
                "pack blob crc mismatch at seg {} off {}",
                location.segment_id, location.offset
            )));
        }
        Ok(Bytes::from(buf))
    }

    fn read_blob_range(
        &self,
        location: &PhysicalLocation,
        offset: u64,
        len: usize,
    ) -> FsResult<Bytes> {
        if offset >= location.len {
            return Ok(Bytes::new());
        }
        let avail = (location.len - offset).min(len as u64) as usize;
        let mut g = self.inner.lock();
        let buf = match &mut g.backing {
            PackBacking::Host { segments, .. } => {
                let seg = segments.get_mut(&location.segment_id).ok_or(FsError::NotFound)?;
                let mut buf = vec![0u8; avail];
                seg.reader
                    .seek(SeekFrom::Start(location.offset + offset))
                    .map_err(|e| FsError::Io(e.to_string()))?;
                seg.reader
                    .read_exact(&mut buf)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                buf
            }
            PackBacking::Device { device, .. } => {
                device.read_at(location.segment_id, location.offset + offset, avail)?
            }
        };
        Ok(Bytes::from(buf))
    }

    fn verify_blob(&self, location: &PhysicalLocation) -> FsResult<()> {
        let _ = self.read_blob(location)?;
        Ok(())
    }

    fn delete_blob(&self, _location: &PhysicalLocation) -> FsResult<()> {
        // Pack segments are append-only; space is reclaimed via segment compaction (T0007).
        Ok(())
    }

    fn capacity_stats(&self) -> PoolCapacityStats {
        let g = self.inner.lock();
        PoolCapacityStats {
            total_capacity_bytes: g.cfg.reserves.total_capacity_bytes,
            used_bytes: g.used_bytes,
            metadata_reserve_bytes: g.cfg.reserves.metadata_reserve_bytes,
            maintenance_reserve_bytes: g.cfg.reserves.maintenance_reserve_bytes,
            emergency_reserve_bytes: g.cfg.reserves.emergency_reserve_bytes,
        }
    }

    fn list_segments(&self) -> FsResult<Vec<SegmentInfo>> {
        let g = self.inner.lock();
        match &g.backing {
            PackBacking::Host { segments, .. } => Ok(segments
                .iter()
                .map(|(&id, s)| SegmentInfo {
                    segment_id: id,
                    total_bytes: s.size,
                    sealed: s.sealed,
                })
                .collect()),
            PackBacking::Device { segments, .. } => Ok(segments.values().cloned().collect()),
        }
    }

    fn remove_segment(&self, segment_id: u64) -> FsResult<()> {
        let mut g = self.inner.lock();
        if segment_id == g.active_segment_id {
            return Err(FsError::Conflict("cannot remove active pack segment".into()));
        }
        let removed_size = match &mut g.backing {
            PackBacking::Host { segments, .. } => {
                let seg = segments.remove(&segment_id).ok_or(FsError::NotFound)?;
                let sz = seg.size;
                let path = seg.path.clone();
                drop(seg);
                if path.exists() {
                    fs::remove_file(&path).map_err(|e| FsError::Io(e.to_string()))?;
                }
                sz
            }
            PackBacking::Device { device, segments } => {
                let seg = segments.remove(&segment_id).ok_or(FsError::NotFound)?;
                device.remove_file(segment_id)?;
                seg.total_bytes
            }
        };
        g.used_bytes = g.used_bytes.saturating_sub(removed_size);
        Ok(())
    }
}
