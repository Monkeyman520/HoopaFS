use serde::{Deserialize, Serialize};
use thiserror::Error;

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
define_id!(InodeId);
define_id!(InodeGen);
define_id!(BlobId);
define_id!(LocationGen);
define_id!(CommitId);
define_id!(SnapshotId);
define_id!(OperationId);
define_id!(WorkspaceId);
define_id!(HandleId);
define_id!(TxgId);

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

#[derive(Debug, Error, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsError {
    #[error("not found")]
    NotFound,
    #[error("already exists")]
    AlreadyExists,
    #[error("directory not empty")]
    NotEmpty,
    #[error("not a directory")]
    NotADirectory,
    #[error("is a directory")]
    IsADirectory,
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("rename would create directory cycle")]
    RenameCycle,
    #[error("transaction conflict: {0}")]
    Conflict(String),
    #[error("stale branch epoch (ESTALE)")]
    StaleEpoch,
    #[error("operation not supported (ENOTSUP)")]
    NotSupported,
    #[error("no space left on device (ENOSPC)")]
    NoSpace,
    #[error("change feed cursor expired or crossed rollback: resync required")]
    ResyncRequired,
    #[error("data or metadata corruption detected: {0}")]
    CorruptionDetected(String),
    #[error("io error: {0}")]
    Io(String),
    #[error("unknown commit outcome for operation {0}")]
    UnknownOutcome(OperationId),
    #[error("capability unsupported: {0}")]
    CapabilityUnsupported(String),
}

pub type FsResult<T> = Result<T, FsError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeKind {
    File,
    Dir,
    Symlink,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtentEntry {
    pub logical_offset: u64,
    pub blob_id: BlobId,
    pub blob_offset: u64,
    pub len: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeMeta {
    pub id: InodeId,
    pub gen: InodeGen,
    pub kind: NodeKind,
    pub mode: u32,
    pub size: u64,
    /// P0 maintains nlink = 1 (hardlinks deferred to P1).
    pub nlink: u32,
    pub content_rev: u64,
    pub attr_rev: u64,
    pub inline_data: Option<Vec<u8>>,
    pub extents: Vec<ExtentEntry>,
    pub symlink_target: Option<String>,
}

impl InodeMeta {
    pub fn new_dir(id: InodeId, gen: InodeGen, mode: u32) -> Self {
        Self {
            id,
            gen,
            kind: NodeKind::Dir,
            mode,
            size: 0,
            nlink: 1,
            content_rev: 1,
            attr_rev: 1,
            inline_data: None,
            extents: Vec::new(),
            symlink_target: None,
        }
    }

    pub fn new_file(id: InodeId, gen: InodeGen, mode: u32) -> Self {
        Self {
            id,
            gen,
            kind: NodeKind::File,
            mode,
            size: 0,
            nlink: 1,
            content_rev: 1,
            attr_rev: 1,
            inline_data: None,
            extents: Vec::new(),
            symlink_target: None,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Predicate {
    NotExists { parent: InodeId, name: String },
    DirEmpty { dir: InodeId },
    NotAncestor { ancestor: InodeId, descendant: InodeId },
    InodeExists { id: InodeId, expected_rev: Option<u64> },
    DentryPointsTo { parent: InodeId, name: String, expected: InodeId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaOp {
    CreateInode {
        inode: InodeMeta,
    },
    PutDentry {
        parent: InodeId,
        name: String,
        target: InodeId,
    },
    RemoveDentry {
        parent: InodeId,
        name: String,
    },
    DeleteInode {
        id: InodeId,
    },
    UpdateInode {
        inode: InodeMeta,
    },
    Rename {
        src_parent: InodeId,
        src_name: String,
        dst_parent: InodeId,
        dst_name: String,
        overwrite: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadCheck {
    pub inode_id: Option<InodeId>,
    pub expected_content_rev: Option<u64>,
    pub expected_attr_rev: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationPlan {
    pub op_id: OperationId,
    pub workspace_id: WorkspaceId,
    pub branch_id: BranchId,
    pub expected_epoch: BranchEpoch,
    pub read_checks: Vec<ReadCheck>,
    pub predicates: Vec<Predicate>,
    pub ops: Vec<MetaOp>,
    pub payload_digest: [u8; 32],
}

impl MutationPlan {
    pub fn new(
        op_id: OperationId,
        workspace_id: WorkspaceId,
        branch_id: BranchId,
        expected_epoch: BranchEpoch,
        predicates: Vec<Predicate>,
        ops: Vec<MetaOp>,
    ) -> Self {
        Self {
            op_id,
            workspace_id,
            branch_id,
            expected_epoch,
            read_checks: Vec::new(),
            predicates,
            ops,
            payload_digest: [0u8; 32],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TxOutcome {
    Committed { revision: u64 },
    Aborted(FsError),
    Conflict(String),
    Unknown(OperationId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhysicalLocation {
    pub segment_id: u64,
    pub offset: u64,
    pub len: u64,
    pub location_gen: LocationGen,
    pub crc32c: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReserveClass {
    User,
    Metadata,
    Maintenance,
    Emergency,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handle {
    pub id: HandleId,
    pub branch_id: BranchId,
    pub epoch: BranchEpoch,
    pub inode_id: InodeId,
    pub can_read: bool,
    pub can_write: bool,
}
