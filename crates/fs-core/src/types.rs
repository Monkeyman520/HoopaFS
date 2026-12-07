use serde::{Deserialize, Serialize};

macro_rules! define_id {
    ($name:ident) => {
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            Default,
            Serialize,
            Deserialize,
        )]
        pub struct $name(pub u64);

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}({})", stringify!($name), self.0)
            }
        }
    };
}

define_id!(PoolId);
define_id!(VolumeId);
define_id!(BranchId);
define_id!(BranchEpoch);
define_id!(WorkspaceId);
define_id!(SessionId);
define_id!(HandleId);
define_id!(InodeId);
define_id!(Generation);
define_id!(ContentRevision);
define_id!(BlobId);
define_id!(LocationGeneration);
define_id!(CommitId);
define_id!(SnapshotId);
define_id!(CheckpointId);
define_id!(OperationId);
define_id!(TxgId);
define_id!(LogicalLineageId);

/// Frozen Stage 0 layout constants (ADR-0009).
pub const INLINE_THRESHOLD_DEFAULT: usize = 1024;
pub const INLINE_THRESHOLD_MAX: usize = 16 * 1024;
pub const PACK_SEGMENT_SIZE_DEFAULT: u64 = 64 * 1024 * 1024;
pub const PACK_SEGMENT_SIZE_MIN: u64 = 16 * 1024 * 1024;
pub const PACK_SEGMENT_SIZE_MAX: u64 = 256 * 1024 * 1024;
pub const DEFAULT_CHUNK_SIZE: usize = 1024 * 1024;
pub const MIN_CHUNK_SIZE: usize = 256 * 1024;
pub const MAX_CHUNK_SIZE: usize = 1024 * 1024;
pub const ROOT_INODE_ID: InodeId = InodeId(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DurabilityMode {
    Volatile,
    Writeback,
    Durable,
}

impl std::fmt::Display for DurabilityMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Volatile => write!(f, "Volatile"),
            Self::Writeback => write!(f, "Writeback"),
            Self::Durable => write!(f, "Durable"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NodeKind {
    File,
    Dir,
    Symlink,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum AtimePolicy {
    NoAtime,
    #[default]
    RelAtime,
    Strict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OpenFlags {
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub exclusive: bool,
    pub truncate: bool,
    pub append: bool,
}

impl OpenFlags {
    pub fn read_only() -> Self {
        Self {
            read: true,
            write: false,
            create: false,
            exclusive: false,
            truncate: false,
            append: false,
        }
    }

    pub fn read_write() -> Self {
        Self {
            read: true,
            write: true,
            create: true,
            exclusive: false,
            truncate: false,
            append: false,
        }
    }

    pub fn create_new() -> Self {
        Self {
            read: true,
            write: true,
            create: true,
            exclusive: true,
            truncate: false,
            append: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtentEntry {
    pub logical_offset: u64,
    pub blob_id: BlobId,
    pub blob_offset: u64,
    pub len: u64,
}

/// High-bit namespace partition keeping overlay-mapped lower inodes collision-free from
/// freshly allocated upper inodes while maintaining stable inode identity across copy-up.
pub const OVERLAY_LOWER_INO_BASE: u64 = 1u64 << 48;

/// Read-only byte-range reference into a `FrozenLower` file (`Extent Copy-up`, ADR-054).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LowerExtentRef {
    pub logical_offset: u64,
    pub lower_inode: InodeId,
    pub lower_offset: u64,
    pub len: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeMeta {
    pub id: InodeId,
    pub gen: Generation,
    pub kind: NodeKind,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    /// P0 maintains nlink = 1 (hardlinks deferred to P1, link() returns ENOTSUP).
    pub nlink: u32,
    pub content_rev: ContentRevision,
    pub attr_rev: u64,
    pub atime_ns: u64,
    pub mtime_ns: u64,
    pub ctime_ns: u64,
    pub inline_data: Option<Vec<u8>>,
    pub extents: Vec<ExtentEntry>,
    pub symlink_target: Option<String>,
    #[serde(default)]
    pub lower_extents: Vec<LowerExtentRef>,
    #[serde(default)]
    pub overlay_whiteout: bool,
    #[serde(default)]
    pub overlay_opaque: bool,
    #[serde(default)]
    pub overlay_lower_ino: Option<InodeId>,
}

impl InodeMeta {
    pub fn new_dir(id: InodeId, gen: Generation, mode: u32, now_ns: u64) -> Self {
        Self {
            id,
            gen,
            kind: NodeKind::Dir,
            mode,
            uid: 0,
            gid: 0,
            size: 0,
            nlink: 1,
            content_rev: ContentRevision(1),
            attr_rev: 1,
            atime_ns: now_ns,
            mtime_ns: now_ns,
            ctime_ns: now_ns,
            inline_data: None,
            extents: Vec::new(),
            symlink_target: None,
            lower_extents: Vec::new(),
            overlay_whiteout: false,
            overlay_opaque: false,
            overlay_lower_ino: None,
        }
    }

    pub fn new_file(id: InodeId, gen: Generation, mode: u32, now_ns: u64) -> Self {
        Self {
            id,
            gen,
            kind: NodeKind::File,
            mode,
            uid: 0,
            gid: 0,
            size: 0,
            nlink: 1,
            content_rev: ContentRevision(1),
            attr_rev: 1,
            atime_ns: now_ns,
            mtime_ns: now_ns,
            ctime_ns: now_ns,
            inline_data: None,
            extents: Vec::new(),
            symlink_target: None,
            lower_extents: Vec::new(),
            overlay_whiteout: false,
            overlay_opaque: false,
            overlay_lower_ino: None,
        }
    }

    pub fn new_symlink(
        id: InodeId,
        gen: Generation,
        target: String,
        now_ns: u64,
    ) -> Self {
        Self {
            id,
            gen,
            kind: NodeKind::Symlink,
            mode: 0o777,
            uid: 0,
            gid: 0,
            size: target.len() as u64,
            nlink: 1,
            content_rev: ContentRevision(1),
            attr_rev: 1,
            atime_ns: now_ns,
            mtime_ns: now_ns,
            ctime_ns: now_ns,
            inline_data: None,
            extents: Vec::new(),
            symlink_target: Some(target),
            lower_extents: Vec::new(),
            overlay_whiteout: false,
            overlay_opaque: false,
            overlay_lower_ino: None,
        }
    }

    pub fn new_whiteout(id: InodeId, now_ns: u64) -> Self {
        Self {
            id,
            gen: Generation(1),
            kind: NodeKind::File,
            mode: 0,
            uid: 0,
            gid: 0,
            size: 0,
            nlink: 1,
            content_rev: ContentRevision(1),
            attr_rev: 1,
            atime_ns: now_ns,
            mtime_ns: now_ns,
            ctime_ns: now_ns,
            inline_data: None,
            extents: Vec::new(),
            symlink_target: None,
            lower_extents: Vec::new(),
            overlay_whiteout: true,
            overlay_opaque: false,
            overlay_lower_ino: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStat {
    pub id: InodeId,
    pub gen: Generation,
    pub kind: NodeKind,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub nlink: u32,
    pub content_rev: ContentRevision,
    pub attr_rev: u64,
    pub atime_ns: u64,
    pub mtime_ns: u64,
    pub ctime_ns: u64,
    pub symlink_target: Option<String>,
}

impl From<&InodeMeta> for FileStat {
    fn from(m: &InodeMeta) -> Self {
        Self {
            id: m.id,
            gen: m.gen,
            kind: m.kind,
            mode: m.mode,
            uid: m.uid,
            gid: m.gid,
            size: m.size,
            nlink: m.nlink,
            content_rev: m.content_rev,
            attr_rev: m.attr_rev,
            atime_ns: m.atime_ns,
            mtime_ns: m.mtime_ns,
            ctime_ns: m.ctime_ns,
            symlink_target: m.symlink_target.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dentry {
    pub name: String,
    pub inode_id: InodeId,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub struct ReaddirCookie(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReaddirPage {
    pub entries: Vec<Dentry>,
    pub next_cookie: Option<ReaddirCookie>,
}

/// 5-state Blob lifecycle (ADR-0004, INV-009, INV-022).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BlobState {
    Staged,
    Published,
    Retired,
    Reclaimable,
    Deleted,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PhysicalLocation {
    pub segment_id: u64,
    pub offset: u64,
    pub len: u64,
    pub location_gen: LocationGeneration,
    pub crc32c: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReserveClass {
    UserWrite,
    MetadataReserve,
    MaintenanceReserve,
    EmergencyReserve,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolReservesConfig {
    pub total_capacity_bytes: u64,
    pub metadata_reserve_bytes: u64,
    pub maintenance_reserve_bytes: u64,
    pub emergency_reserve_bytes: u64,
}

impl Default for PoolReservesConfig {
    fn default() -> Self {
        Self {
            total_capacity_bytes: 1024 * 1024 * 1024, // 1 GiB default logical pool cap
            metadata_reserve_bytes: 16 * 1024 * 1024,
            maintenance_reserve_bytes: 32 * 1024 * 1024,
            emergency_reserve_bytes: 8 * 1024 * 1024,
        }
    }
}

impl PoolReservesConfig {
    pub fn total_reserved(&self) -> u64 {
        self.metadata_reserve_bytes
            .saturating_add(self.maintenance_reserve_bytes)
            .saturating_add(self.emergency_reserve_bytes)
    }

    pub fn user_limit(&self) -> u64 {
        self.total_capacity_bytes.saturating_sub(self.total_reserved())
    }

    pub fn limit_for(&self, class: ReserveClass) -> u64 {
        match class {
            ReserveClass::UserWrite => self.user_limit(),
            ReserveClass::MetadataReserve => self
                .total_capacity_bytes
                .saturating_sub(self.maintenance_reserve_bytes)
                .saturating_sub(self.emergency_reserve_bytes),
            ReserveClass::MaintenanceReserve => self
                .total_capacity_bytes
                .saturating_sub(self.emergency_reserve_bytes),
            ReserveClass::EmergencyReserve => self.total_capacity_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PoolCapacityStats {
    pub total_capacity_bytes: u64,
    pub used_bytes: u64,
    pub metadata_reserve_bytes: u64,
    pub maintenance_reserve_bytes: u64,
    pub emergency_reserve_bytes: u64,
}

impl PoolCapacityStats {
    pub fn user_available_bytes(&self) -> u64 {
        let reserved = self
            .metadata_reserve_bytes
            .saturating_add(self.maintenance_reserve_bytes)
            .saturating_add(self.emergency_reserve_bytes);
        self.total_capacity_bytes
            .saturating_sub(reserved)
            .saturating_sub(self.used_bytes)
    }
}
