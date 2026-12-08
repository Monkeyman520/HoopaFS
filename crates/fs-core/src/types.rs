use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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
define_id!(MergeSessionId);
define_id!(SecurityDomainId);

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
    #[serde(default)]
    pub xattrs: BTreeMap<String, Vec<u8>>,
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
            xattrs: BTreeMap::new(),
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
            xattrs: BTreeMap::new(),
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
            xattrs: BTreeMap::new(),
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
            xattrs: BTreeMap::new(),
        }
    }

    /// Total non-hole allocated byte span across inline data, upper extents, and lower extents (`FS-012`).
    pub fn allocated_bytes(&self) -> u64 {
        if self.kind != NodeKind::File {
            return self.size;
        }
        let inline_len = self.inline_data.as_ref().map(|v| v.len() as u64).unwrap_or(0);
        let upper_len: u64 = self.extents.iter().map(|e| e.len).sum();
        let lower_len: u64 = self.lower_extents.iter().map(|e| e.len).sum();
        if inline_len == 0 && upper_len == 0 && lower_len == 0 {
            0
        } else {
            inline_len.saturating_add(upper_len).saturating_add(lower_len)
        }
    }

    pub fn blocks(&self) -> u64 {
        self.allocated_bytes().div_ceil(512)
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
    #[serde(default)]
    pub blocks: u64,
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
            blocks: m.blocks(),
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

/// Maximum hardlink count per inode (`FS-009`, `INV-007`).
pub const MAX_NLINK: u32 = 65_000;

/// Honest host containment guarantee level reported by `FilesystemProvider` (`INV-025`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum ContainmentLevel {
    #[default]
    None,
    /// Linux `openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS)` + `dirfd`-anchored `*at` syscalls.
    KernelAtomicOpenat2,
    /// Windows/macOS controlled root-handle verification (not immune to kernel-level race windows).
    BestEffortHandleVerified,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum ContainmentPolicy {
    #[default]
    BestEffort,
    StrictKernelContainment,
}

/// Configurable bounds for extended attributes (`FS-013`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct XattrLimits {
    pub max_key_len: usize,
    pub max_value_len: usize,
    pub max_attrs_per_inode: usize,
}

impl Default for XattrLimits {
    fn default() -> Self {
        Self {
            max_key_len: 255,
            max_value_len: 64 * 1024,
            max_attrs_per_inode: 64,
        }
    }
}

impl XattrLimits {
    pub fn validate_name(&self, name: &str) -> crate::error::FsResult<()> {
        if name.is_empty() || name.contains('\0') {
            return Err(crate::error::FsError::InvalidArgument(
                "xattr name must be non-empty and contain no NUL".into(),
            ));
        }
        if name.len() > self.max_key_len {
            return Err(crate::error::FsError::InvalidArgument(format!(
                "xattr key length {} exceeds limit {}",
                name.len(),
                self.max_key_len
            )));
        }
        // Stage 4 supports user.* and system.posix_acl_* (storage/passthrough, without ACL evaluation).
        let allowed = name.starts_with("user.")
            || name == "system.posix_acl_access"
            || name == "system.posix_acl_default";
        if !allowed {
            return Err(crate::error::FsError::InvalidArgument(format!(
                "unsupported xattr namespace for {:?}",
                name
            )));
        }
        Ok(())
    }

    pub fn apply_set(
        &self,
        map: &mut BTreeMap<String, Vec<u8>>,
        name: &str,
        value: &[u8],
        flags: XattrSetFlags,
    ) -> crate::error::FsResult<()> {
        self.validate_name(name)?;
        if value.len() > self.max_value_len {
            return Err(crate::error::FsError::InvalidArgument(format!(
                "xattr value length {} exceeds limit {}",
                value.len(),
                self.max_value_len
            )));
        }
        let exists = map.contains_key(name);
        match flags {
            XattrSetFlags::Create if exists => return Err(crate::error::FsError::AlreadyExists),
            XattrSetFlags::Replace if !exists => return Err(crate::error::FsError::NotFound),
            _ => {}
        }
        if !exists && map.len() >= self.max_attrs_per_inode {
            return Err(crate::error::FsError::QuotaExceeded(format!(
                "xattr count limit {} reached for inode",
                self.max_attrs_per_inode
            )));
        }
        map.insert(name.to_string(), value.to_vec());
        Ok(())
    }

    pub fn apply_remove(
        &self,
        map: &mut BTreeMap<String, Vec<u8>>,
        name: &str,
    ) -> crate::error::FsResult<()> {
        self.validate_name(name)?;
        if map.remove(name).is_none() {
            return Err(crate::error::FsError::NotFound);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum XattrSetFlags {
    #[default]
    Default,
    Create,
    Replace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FallocateMode {
    Allocate,
    KeepSize,
    PunchHole,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SeekWhence {
    Data,
    Hole,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AdvisoryLockKind {
    Shared,
    Exclusive,
    Unlock,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PosixLockRange {
    pub kind: AdvisoryLockKind,
    pub start: u64,
    /// `None` represents lock to EOF (`u64::MAX`).
    pub len: Option<u64>,
    pub owner_id: u64,
    pub pid: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ThrottleMode {
    #[default]
    Reject,
    BoundedThrottle { deadline_ms: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ThrottleConfig {
    pub read_iops: Option<u64>,
    pub write_iops: Option<u64>,
    pub total_iops: Option<u64>,
    pub read_bps: Option<u64>,
    pub write_bps: Option<u64>,
    pub total_bps: Option<u64>,
    pub burst_ops: Option<u64>,
    pub burst_bytes: Option<u64>,
    pub mode: ThrottleMode,
}

impl ThrottleConfig {
    pub fn is_unbounded(&self) -> bool {
        self.read_iops.is_none()
            && self.write_iops.is_none()
            && self.total_iops.is_none()
            && self.read_bps.is_none()
            && self.write_bps.is_none()
            && self.total_bps.is_none()
    }
}

/// Filter for P1 `ChangeFeed` push subscriptions (`EVT-001`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeFeedFilter {
    pub path_prefixes: Vec<String>,
    pub event_kinds: Vec<String>,
}

/// Kind of three-way merge conflict recorded in a `StagedMergeSession` (`VER-010`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MergeConflictKind {
    ContentOverlap,
    BinaryConflict,
    ModifyDelete,
    DeleteModify,
    AddAdd,
    TypeMismatch,
    MetadataConflict,
}

/// Persisted conflict record inside a `StagedMergeSession` (`VER-010`, `INV-016`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedMergeConflict {
    pub path: String,
    pub kind: MergeConflictKind,
    pub base_blob: Option<BlobId>,
    pub target_blob: Option<BlobId>,
    pub source_blob: Option<BlobId>,
    pub resolved: bool,
    pub resolution_driver: Option<String>,
    pub resolved_blob: Option<BlobId>,
    #[serde(default)]
    pub resolved_inline: Option<Vec<u8>>,
    #[serde(default)]
    pub keep_deleted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StagedMergeStatus {
    InProgress,
    ReadyToCommit,
    Committed,
    Aborted,
}

/// Persisted interactive three-way merge session (`VER-010`, `INV-016`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedMergeSession {
    pub session_id: MergeSessionId,
    pub volume_id: VolumeId,
    pub target_branch: BranchId,
    pub target_head_commit: CommitId,
    pub target_epoch: BranchEpoch,
    pub source_commit: CommitId,
    pub base_commit: Option<CommitId>,
    pub status: StagedMergeStatus,
    pub staged_blobs: Vec<BlobId>,
    pub conflicts: Vec<StagedMergeConflict>,
    pub clean_merged_paths: Vec<String>,
    pub created_ns: u64,
}

/// Supported independent segment/block compression codecs (`IMG-011`, Stage 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompressionAlgorithm {
    #[default]
    None,
    Lz4,
    Zstd,
}

/// Physical storage tier placement (`TieredBlobStore`, Stage 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageTier {
    #[default]
    Hot,
    Cold,
}

/// Linux `FUSE_PASSTHROUGH` activation policy (`ADR-0011`, `ADR-0017`, `INV-025`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FusePassthroughMode {
    #[default]
    Disabled,
    Opportunistic,
    Required,
}


define_id!(NodeId);
define_id!(LeaseId);
define_id!(FencingToken);
define_id!(ShardId);
define_id!(ShardEpoch);

/// Per-`Branch` write lease grant issued by `LeaseManager` / `RaftMetadataGroup` (`ADR-0018`, `INV-029`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseGrant {
    pub lease_id: LeaseId,
    pub branch_id: BranchId,
    pub holder: NodeId,
    pub fencing_token: FencingToken,
    pub issued_at_ns: u64,
    pub expires_at_ns: u64,
    #[serde(default)]
    pub revoked: bool,
}

/// Persisted consensus-bound lease record replicated in `Route D` WAL/checkpoints (`ADR-0018`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRecord {
    pub lease_id: LeaseId,
    pub branch_id: BranchId,
    pub holder: NodeId,
    pub fencing_token: FencingToken,
    pub term: u64,
    pub raft_index: u64,
    pub issued_at_ns: u64,
    pub expires_at_ns: u64,
    #[serde(default)]
    pub revoked: bool,
}

/// Lightweight `(LeaseId, FencingToken)` carrier passed on fenced mutations and sync publishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseGuard {
    pub lease_id: LeaseId,
    pub fencing_token: FencingToken,
}

/// Replica assignment and leader hint for a single `ShardId` (`ADR-0018`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardAssignment {
    pub shard_id: ShardId,
    pub replicas: Vec<NodeId>,
    #[serde(default)]
    pub leader_hint: Option<NodeId>,
}

/// Replicated versioned routing table mapping `VolumeId`s within a `StoragePool` to `ShardId`s (`ADR-0018`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMapSnapshot {
    pub pool_id: PoolId,
    pub epoch: ShardEpoch,
    pub shard_count: u32,
    pub volume_shards: BTreeMap<VolumeId, ShardId>,
    pub shards: BTreeMap<ShardId, ShardAssignment>,
}

/// Distributed read consistency level (`ADR-0018`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadConsistency {
    #[default]
    Linearizable,
    LeaseRead,
    BoundedStale,
}

/// Bounded `MutationPlan` execution caps enforced before remote/replicated commits (`ADR-0010`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationBounds {
    pub max_ops: usize,
    pub max_bytes: usize,
    pub max_duration_ms: u64,
}

impl Default for MutationBounds {
    fn default() -> Self {
        Self {
            max_ops: 1024,
            max_bytes: 16 * 1024 * 1024,
            max_duration_ms: 5000,
        }
    }
}

/// Cross-device bidirectional conflict resolution policy (`SYN-010`, `VER-012`, `INV-015`, `INV-016`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictPolicy {
    #[default]
    FailAndStage,
    AutoMergeOrStage,
    OursWins,
    TheirsWins,
    DuplicateConflictCopy,
}

/// Trigger mode for `AutoSyncScheduler` (`SYN-011`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutoSyncTrigger {
    Interval { interval_ms: u64 },
    ChangeFeed { debounce_ms: u64 },
}

impl Default for AutoSyncTrigger {
    fn default() -> Self {
        Self::Interval { interval_ms: 1000 }
    }
}

/// Bounded scheduling policy for `AutoSyncScheduler` (`SYN-011`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoSyncPolicy {
    pub trigger: AutoSyncTrigger,
    pub conflict_policy: ConflictPolicy,
    pub max_concurrency: usize,
    pub max_bytes_per_sec: u64,
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub max_retries: u32,
}

impl Default for AutoSyncPolicy {
    fn default() -> Self {
        Self {
            trigger: AutoSyncTrigger::default(),
            conflict_policy: ConflictPolicy::FailAndStage,
            max_concurrency: 2,
            max_bytes_per_sec: 16 * 1024 * 1024,
            initial_backoff_ms: 100,
            max_backoff_ms: 5000,
            max_retries: 5,
        }
    }
}
