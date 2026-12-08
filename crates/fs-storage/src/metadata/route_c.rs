use fs_core::{
    BackendCapabilities, BlobId, BlobState, BranchEpoch, BranchId, BranchMeta, ChangeFeedEntry,
    ChangeSummary, CommitId, CommitNode, CommitOutcome, CommitTreeExport, CURRENT_FORMAT_VERSION,
    Dentry, DurabilityMode, ExportedDentryRecord, FormatHeader, FsError, FsResult, Generation,
    InodeId, InodeMeta, LocationGeneration, LogicalLineageId, MAGIC_REDB, MergeSessionId, MetaOp,
    MetadataMemoryStats, MetadataStore, MutationPlan, NodeKind, ObjectRecord, OperationId,
    PhysicalLocation, PoolId, ROOT_INODE_ID, ReadCheck, ReaddirCookie, ReaddirPage,
    RetentionRoots, SnapshotId, SnapshotMeta, StagedMergeSession, StagedMergeStatus, SyncAnchor,
    VolumeId,
};
use parking_lot::Mutex;
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::Path;

use crate::lock::PoolLock;
use crate::metadata::common::{BranchFeedState, CHANGE_FEED_CAPACITY, OP_CACHE_CAPACITY};

const HEADER_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("rc_header");
const GLOBAL_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("rc_global");
const BRANCH_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("rc_branches");
const COMMIT_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("rc_commits");
const SNAP_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("rc_snapshots");
const OBJECT_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("rc_objects");
const HEAD_INODES: TableDefinition<(u64, u64), &[u8]> = TableDefinition::new("rc_head_inodes");
const HEAD_DENTRIES: TableDefinition<(u64, u64, &str), &[u8]> =
    TableDefinition::new("rc_head_dentries");
const SNAP_INODES: TableDefinition<(u64, u64), &[u8]> = TableDefinition::new("rc_snap_inodes");
const SNAP_DENTRIES: TableDefinition<(u64, u64, &str), &[u8]> =
    TableDefinition::new("rc_snap_dentries");

pub const DEFAULT_MAX_CHAIN_DEPTH: u32 = 8;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HeadCell<T> {
    write_rev: u64,
    val: Option<T>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RcBranch {
    meta: BranchMeta,
    head_rev: u64,
    base_commit: Option<CommitId>,
    active_snap_watermarks: Vec<(CommitId, u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RcCommitRecord {
    node: CommitNode,
    origin_branch: BranchId,
    rev: u64,
    base_commit: Option<CommitId>,
    chain_depth: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RcGlobalState {
    pool_id: PoolId,
    next_id: u64,
    durable_rev: u64,
    feed_seq: u64,
    volumes: Vec<(VolumeId, CommitId)>,
    sync_anchors: Vec<SyncAnchor>,
    feeds: Vec<(BranchId, BranchFeedState)>,
    op_cache: Vec<(OperationId, ([u8; 32], CommitOutcome))>,
    #[serde(default)]
    merge_sessions: Vec<StagedMergeSession>,
}

#[derive(Debug, Clone)]
struct RcEphemeralView {
    branch_id: BranchId,
    active_rev: u64,
    inodes: BTreeMap<u64, InodeMeta>,
    dentries: BTreeMap<(u64, String), u64>,
}

/// Route C (`ADR-0008`): `Mutable Head + Snapshot Index` backed by `redb` with bounded snapshot-chain flattening.
pub struct RouteCMetadataStore {
    db: Database,
    pool_id: PoolId,
    durability: DurabilityMode,
    max_chain_depth: u32,
    write_lock: Mutex<()>,
    ephemeral_views: Mutex<(u64, HashMap<u64, RcEphemeralView>)>,
    _lock: PoolLock,
}

impl RouteCMetadataStore {
    pub fn open_dir(
        dir: &Path,
        pool_id: PoolId,
        durability: DurabilityMode,
        max_chain_depth: Option<u32>,
    ) -> FsResult<Self> {
        std::fs::create_dir_all(dir).map_err(|e| FsError::Io(e.to_string()))?;
        let lock = PoolLock::acquire(&dir.join("route_c.lock"))?;
        let db_path = dir.join("meta.redb");
        let existed = db_path.exists();
        let db = Database::create(&db_path).map_err(|e| FsError::Io(e.to_string()))?;

        if !existed {
            let mut tx = db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
            if durability == DurabilityMode::Durable {
                tx.set_durability(redb::Durability::Immediate);
            } else {
                tx.set_durability(redb::Durability::None);
            }
            {
                let mut htab = tx
                    .open_table(HEADER_TABLE)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                let hdr = FormatHeader::new(MAGIC_REDB, CURRENT_FORMAT_VERSION, 0, 0, 0).encode();
                htab.insert("fmt", hdr.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;

                let mut gtab = tx
                    .open_table(GLOBAL_TABLE)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                let global = RcGlobalState {
                    pool_id,
                    next_id: 100,
                    durable_rev: 0,
                    feed_seq: 0,
                    volumes: Vec::new(),
                    sync_anchors: Vec::new(),
                    feeds: Vec::new(),
                    op_cache: Vec::new(),
                    merge_sessions: Vec::new(),
                };
                let gbytes = serde_json::to_vec(&global).map_err(|e| FsError::Io(e.to_string()))?;
                gtab.insert("global", gbytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;

                tx.open_table(BRANCH_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(COMMIT_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(SNAP_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(OBJECT_TABLE).map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(HEAD_INODES).map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(HEAD_DENTRIES).map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(SNAP_INODES).map_err(|e| FsError::Io(e.to_string()))?;
                tx.open_table(SNAP_DENTRIES).map_err(|e| FsError::Io(e.to_string()))?;
            }
            tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        } else {
            let rx = db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
            let htab = rx
                .open_table(HEADER_TABLE)
                .map_err(|e| FsError::IncompatibleFormat(e.to_string()))?;
            let raw = htab
                .get("fmt")
                .map_err(|e| FsError::Io(e.to_string()))?
                .ok_or_else(|| FsError::IncompatibleFormat("missing FMT-001 header".into()))?;
            let hdr = FormatHeader::decode(raw.value())?;
            hdr.validate(MAGIC_REDB, CURRENT_FORMAT_VERSION, 0)?;
        }

        let resolved_pool = {
            let rx = db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
            let gtab = rx
                .open_table(GLOBAL_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let raw = gtab
                .get("global")
                .map_err(|e| FsError::Io(e.to_string()))?
                .ok_or(FsError::NotFound)?;
            let global: RcGlobalState =
                serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
            global.pool_id
        };

        Ok(Self {
            db,
            pool_id: resolved_pool,
            durability,
            max_chain_depth: max_chain_depth.unwrap_or(DEFAULT_MAX_CHAIN_DEPTH).max(1),
            write_lock: Mutex::new(()),
            ephemeral_views: Mutex::new((1, HashMap::new())),
            _lock: lock,
        })
    }

    fn begin_write(&self, durable: bool) -> FsResult<redb::WriteTransaction> {
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        if durable && self.durability != DurabilityMode::Volatile {
            tx.set_durability(redb::Durability::Immediate);
        } else {
            tx.set_durability(redb::Durability::None);
        }
        Ok(tx)
    }

    fn load_global_r(rx: &redb::ReadTransaction) -> FsResult<RcGlobalState> {
        let tab = rx
            .open_table(GLOBAL_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = tab
            .get("global")
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))
    }

    fn load_global_w(tx: &redb::WriteTransaction) -> FsResult<RcGlobalState> {
        let tab = tx
            .open_table(GLOBAL_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = tab
            .get("global")
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))
    }

    fn save_global_w(tx: &redb::WriteTransaction, global: &RcGlobalState) -> FsResult<()> {
        let mut tab = tx
            .open_table(GLOBAL_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let bytes = serde_json::to_vec(global).map_err(|e| FsError::Io(e.to_string()))?;
        tab.insert("global", bytes.as_slice())
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn alloc_id(global: &mut RcGlobalState, count: u64) -> u64 {
        let base = global.next_id;
        global.next_id = global.next_id.saturating_add(count.max(1));
        base
    }

    fn load_branch_r(rx: &redb::ReadTransaction, branch: BranchId) -> FsResult<RcBranch> {
        let tab = rx
            .open_table(BRANCH_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = tab
            .get(branch.0)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))
    }

    fn load_branch_w(tx: &redb::WriteTransaction, branch: BranchId) -> FsResult<RcBranch> {
        let tab = tx
            .open_table(BRANCH_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = tab
            .get(branch.0)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))
    }

    fn save_branch_w(tx: &redb::WriteTransaction, b: &RcBranch) -> FsResult<()> {
        let mut tab = tx
            .open_table(BRANCH_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let bytes = serde_json::to_vec(b).map_err(|e| FsError::Io(e.to_string()))?;
        tab.insert(b.meta.id.0, bytes.as_slice())
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn load_commit_r(rx: &redb::ReadTransaction, commit: CommitId) -> FsResult<RcCommitRecord> {
        let tab = rx
            .open_table(COMMIT_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = tab
            .get(commit.0)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))
    }

    fn load_commit_w(tx: &redb::WriteTransaction, commit: CommitId) -> FsResult<RcCommitRecord> {
        let tab = tx
            .open_table(COMMIT_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let raw = tab
            .get(commit.0)
            .map_err(|e| FsError::Io(e.to_string()))?
            .ok_or(FsError::NotFound)?;
        serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))
    }

    fn get_commit_inode_r(
        rx: &redb::ReadTransaction,
        commit_id: CommitId,
        inode: InodeId,
    ) -> FsResult<Option<InodeMeta>> {
        let snap_inodes = rx
            .open_table(SNAP_INODES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(raw) = snap_inodes
            .get((commit_id.0, inode.0))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            return serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()));
        }
        let rec = Self::load_commit_r(rx, commit_id)?;
        if rec.rev > 0 {
            let head_inodes = rx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            if let Some(raw) = head_inodes
                .get((rec.origin_branch.0, inode.0))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let cell: HeadCell<InodeMeta> =
                    serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    return Ok(cell.val);
                }
            }
        }
        match rec.base_commit {
            Some(base) => Self::get_commit_inode_r(rx, base, inode),
            None => Ok(None),
        }
    }

    fn get_commit_inode_w(
        tx: &redb::WriteTransaction,
        commit_id: CommitId,
        inode: InodeId,
    ) -> FsResult<Option<InodeMeta>> {
        let snap_inodes = tx
            .open_table(SNAP_INODES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(raw) = snap_inodes
            .get((commit_id.0, inode.0))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            return serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()));
        }
        drop(snap_inodes);
        let rec = Self::load_commit_w(tx, commit_id)?;
        if rec.rev > 0 {
            let head_inodes = tx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            if let Some(raw) = head_inodes
                .get((rec.origin_branch.0, inode.0))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let cell: HeadCell<InodeMeta> =
                    serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    return Ok(cell.val);
                }
            }
            drop(head_inodes);
        }
        match rec.base_commit {
            Some(base) => Self::get_commit_inode_w(tx, base, inode),
            None => Ok(None),
        }
    }

    fn lookup_commit_dentry_r(
        rx: &redb::ReadTransaction,
        commit_id: CommitId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let snap_d = rx
            .open_table(SNAP_DENTRIES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(raw) = snap_d
            .get((commit_id.0, parent.0, name))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            return serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()));
        }
        let rec = Self::load_commit_r(rx, commit_id)?;
        if rec.rev > 0 {
            let head_d = rx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            if let Some(raw) = head_d
                .get((rec.origin_branch.0, parent.0, name))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let cell: HeadCell<InodeId> =
                    serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    return Ok(cell.val);
                }
            }
        }
        match rec.base_commit {
            Some(base) => Self::lookup_commit_dentry_r(rx, base, parent, name),
            None => Ok(None),
        }
    }

    fn lookup_commit_dentry_w(
        tx: &redb::WriteTransaction,
        commit_id: CommitId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let snap_d = tx
            .open_table(SNAP_DENTRIES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(raw) = snap_d
            .get((commit_id.0, parent.0, name))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            return serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()));
        }
        drop(snap_d);
        let rec = Self::load_commit_w(tx, commit_id)?;
        if rec.rev > 0 {
            let head_d = tx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            if let Some(raw) = head_d
                .get((rec.origin_branch.0, parent.0, name))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let cell: HeadCell<InodeId> =
                    serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    return Ok(cell.val);
                }
            }
            drop(head_d);
        }
        match rec.base_commit {
            Some(base) => Self::lookup_commit_dentry_w(tx, base, parent, name),
            None => Ok(None),
        }
    }

    fn get_branch_inode_r(
        rx: &redb::ReadTransaction,
        branch: &RcBranch,
        inode: InodeId,
    ) -> FsResult<Option<InodeMeta>> {
        let head_inodes = rx
            .open_table(HEAD_INODES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(raw) = head_inodes
            .get((branch.meta.id.0, inode.0))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            let cell: HeadCell<InodeMeta> =
                serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
            return Ok(cell.val);
        }
        match branch.base_commit {
            Some(base) => Self::get_commit_inode_r(rx, base, inode),
            None => Ok(None),
        }
    }

    fn get_branch_inode_w(
        tx: &redb::WriteTransaction,
        branch: &RcBranch,
        inode: InodeId,
    ) -> FsResult<Option<InodeMeta>> {
        let head_inodes = tx
            .open_table(HEAD_INODES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(raw) = head_inodes
            .get((branch.meta.id.0, inode.0))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            let cell: HeadCell<InodeMeta> =
                serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
            return Ok(cell.val);
        }
        drop(head_inodes);
        match branch.base_commit {
            Some(base) => Self::get_commit_inode_w(tx, base, inode),
            None => Ok(None),
        }
    }

    fn lookup_branch_dentry_r(
        rx: &redb::ReadTransaction,
        branch: &RcBranch,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let head_d = rx
            .open_table(HEAD_DENTRIES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(raw) = head_d
            .get((branch.meta.id.0, parent.0, name))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            let cell: HeadCell<InodeId> =
                serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
            return Ok(cell.val);
        }
        match branch.base_commit {
            Some(base) => Self::lookup_commit_dentry_r(rx, base, parent, name),
            None => Ok(None),
        }
    }

    fn lookup_branch_dentry_w(
        tx: &redb::WriteTransaction,
        branch: &RcBranch,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let head_d = tx
            .open_table(HEAD_DENTRIES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        if let Some(raw) = head_d
            .get((branch.meta.id.0, parent.0, name))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            let cell: HeadCell<InodeId> =
                serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
            return Ok(cell.val);
        }
        drop(head_d);
        match branch.base_commit {
            Some(base) => Self::lookup_commit_dentry_w(tx, base, parent, name),
            None => Ok(None),
        }
    }

    fn collect_commit_dir_r(
        rx: &redb::ReadTransaction,
        commit_id: CommitId,
        parent: InodeId,
        out: &mut BTreeMap<String, Option<InodeId>>,
    ) -> FsResult<()> {
        let rec = Self::load_commit_r(rx, commit_id)?;
        if let Some(base) = rec.base_commit {
            Self::collect_commit_dir_r(rx, base, parent, out)?;
        }
        if rec.rev > 0 {
            let head_d = rx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in head_d
                .range((rec.origin_branch.0, parent.0, "")..=(rec.origin_branch.0, parent.0, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, _, name) = k.value();
                let cell: HeadCell<InodeId> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    out.insert(name.to_string(), cell.val);
                }
            }
        }
        let snap_d = rx
            .open_table(SNAP_DENTRIES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        for item in snap_d
            .range((commit_id.0, parent.0, "")..=(commit_id.0, parent.0, "\u{10ffff}"))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
            let (_, _, name) = k.value();
            let val: Option<InodeId> =
                serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
            out.insert(name.to_string(), val);
        }
        Ok(())
    }

    fn collect_commit_all_w(
        tx: &redb::WriteTransaction,
        commit_id: CommitId,
        inodes: &mut BTreeMap<u64, Option<InodeMeta>>,
        dentries: &mut BTreeMap<(u64, String), Option<InodeId>>,
    ) -> FsResult<()> {
        let rec = Self::load_commit_w(tx, commit_id)?;
        if let Some(base) = rec.base_commit {
            Self::collect_commit_all_w(tx, base, inodes, dentries)?;
        }
        if rec.rev > 0 {
            let head_inodes = tx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in head_inodes
                .range((rec.origin_branch.0, 0)..=(rec.origin_branch.0, u64::MAX))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, ino) = k.value();
                let cell: HeadCell<InodeMeta> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    inodes.insert(ino, cell.val);
                }
            }
        }
        {
            let snap_inodes = tx
                .open_table(SNAP_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in snap_inodes
                .range((commit_id.0, 0)..=(commit_id.0, u64::MAX))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, ino) = k.value();
                let val: Option<InodeMeta> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                inodes.insert(ino, val);
            }
        }
        if rec.rev > 0 {
            let head_d = tx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in head_d
                .range((rec.origin_branch.0, 0, "")..=(rec.origin_branch.0, u64::MAX, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, parent, name) = k.value();
                let cell: HeadCell<InodeId> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    dentries.insert((parent, name.to_string()), cell.val);
                }
            }
        }
        {
            let snap_d = tx
                .open_table(SNAP_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in snap_d
                .range((commit_id.0, 0, "")..=(commit_id.0, u64::MAX, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, parent, name) = k.value();
                let val: Option<InodeId> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                dentries.insert((parent, name.to_string()), val);
            }
        }
        Ok(())
    }

    fn collect_commit_all_r(
        rx: &redb::ReadTransaction,
        commit_id: CommitId,
        inodes: &mut BTreeMap<u64, Option<InodeMeta>>,
        dentries: &mut BTreeMap<(u64, String), Option<InodeId>>,
    ) -> FsResult<()> {
        let rec = Self::load_commit_r(rx, commit_id)?;
        if let Some(base) = rec.base_commit {
            Self::collect_commit_all_r(rx, base, inodes, dentries)?;
        }
        if rec.rev > 0 {
            let head_inodes = rx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in head_inodes
                .range((rec.origin_branch.0, 0)..=(rec.origin_branch.0, u64::MAX))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, ino) = k.value();
                let cell: HeadCell<InodeMeta> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    inodes.insert(ino, cell.val);
                }
            }
        }
        {
            let snap_inodes = rx
                .open_table(SNAP_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in snap_inodes
                .range((commit_id.0, 0)..=(commit_id.0, u64::MAX))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, ino) = k.value();
                let val: Option<InodeMeta> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                inodes.insert(ino, val);
            }
        }
        if rec.rev > 0 {
            let head_d = rx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in head_d
                .range((rec.origin_branch.0, 0, "")..=(rec.origin_branch.0, u64::MAX, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, parent, name) = k.value();
                let cell: HeadCell<InodeId> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                if cell.write_rev <= rec.rev {
                    dentries.insert((parent, name.to_string()), cell.val);
                }
            }
        }
        {
            let snap_d = rx
                .open_table(SNAP_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in snap_d
                .range((commit_id.0, 0, "")..=(commit_id.0, u64::MAX, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, parent, name) = k.value();
                let val: Option<InodeId> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                dentries.insert((parent, name.to_string()), val);
            }
        }
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    fn materialize_branch_w(
        tx: &redb::WriteTransaction,
        branch: &RcBranch,
    ) -> FsResult<(BTreeMap<u64, InodeMeta>, BTreeMap<(u64, String), u64>)> {
        let mut inodes_opt: BTreeMap<u64, Option<InodeMeta>> = BTreeMap::new();
        let mut dentries_opt: BTreeMap<(u64, String), Option<InodeId>> = BTreeMap::new();
        if let Some(base) = branch.base_commit {
            Self::collect_commit_all_w(tx, base, &mut inodes_opt, &mut dentries_opt)?;
        }
        {
            let head_inodes = tx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in head_inodes
                .range((branch.meta.id.0, 0)..=(branch.meta.id.0, u64::MAX))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, ino) = k.value();
                let cell: HeadCell<InodeMeta> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                inodes_opt.insert(ino, cell.val);
            }
        }
        {
            let head_d = tx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in head_d
                .range((branch.meta.id.0, 0, "")..=(branch.meta.id.0, u64::MAX, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
            {
                let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let (_, parent, name) = k.value();
                let cell: HeadCell<InodeId> =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                dentries_opt.insert((parent, name.to_string()), cell.val);
            }
        }
        let inodes = inodes_opt
            .into_iter()
            .filter_map(|(k, v)| v.map(|m| (k, m)))
            .collect();
        let dentries = dentries_opt
            .into_iter()
            .filter_map(|(k, v)| v.map(|id| (k, id.0)))
            .collect();
        Ok((inodes, dentries))
    }

    fn preserve_watermarks_for_inode(
        tx: &redb::WriteTransaction,
        branch: &RcBranch,
        ino: InodeId,
    ) -> FsResult<()> {
        if branch.active_snap_watermarks.is_empty() {
            return Ok(());
        }
        let existing = {
            let head_inodes = tx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let found = head_inodes
                .get((branch.meta.id.0, ino.0))
                .map_err(|e| FsError::Io(e.to_string()))?
                .map(|raw| {
                    serde_json::from_slice::<HeadCell<InodeMeta>>(raw.value())
                        .map_err(|e| FsError::Io(e.to_string()))
                })
                .transpose()?;
            found
        };
        if let Some(cell) = existing {
            let mut snap_inodes = tx
                .open_table(SNAP_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for &(cid, srev) in &branch.active_snap_watermarks {
                if cell.write_rev <= srev
                    && snap_inodes
                        .get((cid.0, ino.0))
                        .map_err(|e| FsError::Io(e.to_string()))?
                        .is_none()
                {
                    let bytes =
                        serde_json::to_vec(&cell.val).map_err(|e| FsError::Io(e.to_string()))?;
                    snap_inodes
                        .insert((cid.0, ino.0), bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
            }
        }
        Ok(())
    }

    fn preserve_watermarks_for_dentry(
        tx: &redb::WriteTransaction,
        branch: &RcBranch,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        if branch.active_snap_watermarks.is_empty() {
            return Ok(());
        }
        let existing = {
            let head_d = tx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let found = head_d
                .get((branch.meta.id.0, parent.0, name))
                .map_err(|e| FsError::Io(e.to_string()))?
                .map(|raw| {
                    serde_json::from_slice::<HeadCell<InodeId>>(raw.value())
                        .map_err(|e| FsError::Io(e.to_string()))
                })
                .transpose()?;
            found
        };
        if let Some(cell) = existing {
            let mut snap_d = tx
                .open_table(SNAP_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for &(cid, srev) in &branch.active_snap_watermarks {
                if cell.write_rev <= srev
                    && snap_d
                        .get((cid.0, parent.0, name))
                        .map_err(|e| FsError::Io(e.to_string()))?
                        .is_none()
                {
                    let bytes =
                        serde_json::to_vec(&cell.val).map_err(|e| FsError::Io(e.to_string()))?;
                    snap_d
                        .insert((cid.0, parent.0, name), bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
            }
        }
        Ok(())
    }

    fn publish_commit_in_tx(
        &self,
        tx: &redb::WriteTransaction,
        global: &mut RcGlobalState,
        branch_id: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        self.publish_commit_with_lineage_in_tx(
            tx, global, branch_id, None, None, message, summary, now_ns,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_commit_with_lineage_in_tx(
        &self,
        tx: &redb::WriteTransaction,
        global: &mut RcGlobalState,
        branch_id: BranchId,
        custom_parents: Option<Vec<CommitId>>,
        custom_lineage: Option<LogicalLineageId>,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let mut branch = Self::load_branch_w(tx, branch_id)?;
        let commit_id = CommitId(Self::alloc_id(global, 1));
        let lineage_id = custom_lineage.unwrap_or_else(|| LogicalLineageId(Self::alloc_id(global, 1)));
        global.feed_seq += 1;
        let seq = global.feed_seq;

        let base_depth = if let Some(base) = branch.base_commit {
            Self::load_commit_w(tx, base)?.chain_depth + 1
        } else {
            0
        };

        let parents = custom_parents.unwrap_or_else(|| vec![branch.meta.head_commit]);
        let node = CommitNode {
            id: commit_id,
            volume_id: branch.meta.volume_id,
            branch_id,
            parents,
            lineage_id,
            active_rev: branch.meta.active_rev,
            message,
            created_ns: now_ns,
        };

        // Bounded snapshot-chain flattening when chain depth >= max_chain_depth (ADR-0008)
        let rec = if base_depth >= self.max_chain_depth {
            let (inodes, dentries) = Self::materialize_branch_w(tx, &branch)?;
            {
                let mut snap_i = tx
                    .open_table(SNAP_INODES)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                for (ino, meta) in inodes {
                    let bytes =
                        serde_json::to_vec(&Some(meta)).map_err(|e| FsError::Io(e.to_string()))?;
                    snap_i
                        .insert((commit_id.0, ino), bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
            }
            {
                let mut snap_d = tx
                    .open_table(SNAP_DENTRIES)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                for ((parent, name), target) in dentries {
                    let bytes = serde_json::to_vec(&Some(InodeId(target)))
                        .map_err(|e| FsError::Io(e.to_string()))?;
                    snap_d
                        .insert((commit_id.0, parent, name.as_str()), bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
            }
            RcCommitRecord {
                node: node.clone(),
                origin_branch: branch_id,
                rev: branch.head_rev,
                base_commit: None,
                chain_depth: 0,
            }
        } else {
            branch
                .active_snap_watermarks
                .push((commit_id, branch.head_rev));
            RcCommitRecord {
                node: node.clone(),
                origin_branch: branch_id,
                rev: branch.head_rev,
                base_commit: branch.base_commit,
                chain_depth: base_depth,
            }
        };

        branch.meta.head_commit = commit_id;
        Self::save_branch_w(tx, &branch)?;
        {
            let mut ctab = tx
                .open_table(COMMIT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let cbytes = serde_json::to_vec(&rec).map_err(|e| FsError::Io(e.to_string()))?;
            ctab.insert(commit_id.0, cbytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }

        let feed_entry = ChangeFeedEntry {
            seq,
            branch_id,
            epoch: branch.meta.epoch,
            commit_id,
            summary,
            created_ns: now_ns,
        };
        if let Some((_, feed)) = global.feeds.iter_mut().find(|(b, _)| *b == branch_id) {
            if feed.entries.len() >= CHANGE_FEED_CAPACITY {
                if let Some(ev) = feed.entries.pop_front() {
                    feed.oldest_retained_seq = ev.seq;
                }
            }
            feed.entries.push_back(feed_entry);
        } else {
            let mut feed = BranchFeedState::default();
            feed.entries.push_back(feed_entry);
            global.feeds.push((branch_id, feed));
        }

        Ok(node)
    }

    pub fn commit_chain_depth(&self, commit_id: CommitId) -> FsResult<u32> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self::load_commit_r(&rx, commit_id)?.chain_depth)
    }

    fn paginate_dentry_map(
        map: BTreeMap<String, Option<InodeId>>,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let max_items = if limit == 0 { usize::MAX } else { limit };
        let mut entries = Vec::new();
        let mut next_cookie = None;
        for (name, target) in map {
            let Some(ino) = target else { continue };
            if let Some(c) = cookie {
                if name <= c.0 {
                    continue;
                }
            }
            if entries.len() < max_items {
                entries.push(Dentry {
                    name,
                    inode_id: ino,
                });
            } else {
                next_cookie = entries.last().map(|d| ReaddirCookie(d.name.clone()));
                break;
            }
        }
        Ok(ReaddirPage {
            entries,
            next_cookie,
        })
    }
}

impl MetadataStore for RouteCMetadataStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            durable_persistence: true,
            shared_transaction_domain: false,
            supports_range_read: true,
            supports_compaction: false,
            supports_ephemeral_checkpoints: true,
            supports_snapshots: true,
            supports_full_encryption: false,
            supports_keychain: false,
            ..Default::default()
        }
    }

    fn pool_id(&self) -> PoolId {
        self.pool_id
    }

    fn init_volume(
        &self,
        volume_id: VolumeId,
        root_mode: u32,
        now_ns: u64,
    ) -> FsResult<(BranchId, CommitId)> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(true)?;
        let mut global = Self::load_global_w(&tx)?;
        if global.volumes.iter().any(|(v, _)| *v == volume_id) {
            return Err(FsError::AlreadyExists);
        }

        let branch_id = BranchId(Self::alloc_id(&mut global, 1));
        let commit_id = CommitId(Self::alloc_id(&mut global, 1));
        let lineage_id = LogicalLineageId(Self::alloc_id(&mut global, 1));

        let root = InodeMeta::new_dir(ROOT_INODE_ID, Generation(1), root_mode, now_ns);
        let root_cell = HeadCell {
            write_rev: 1,
            val: Some(root),
        };
        {
            let mut hi = tx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let bytes = serde_json::to_vec(&root_cell).map_err(|e| FsError::Io(e.to_string()))?;
            hi.insert((branch_id.0, ROOT_INODE_ID.0), bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }

        let commit_node = CommitNode {
            id: commit_id,
            volume_id,
            branch_id,
            parents: Vec::new(),
            lineage_id,
            active_rev: 1,
            message: Some("init volume".into()),
            created_ns: now_ns,
        };
        let commit_rec = RcCommitRecord {
            node: commit_node,
            origin_branch: branch_id,
            rev: 1,
            base_commit: None,
            chain_depth: 0,
        };
        {
            let mut ctab = tx
                .open_table(COMMIT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let bytes = serde_json::to_vec(&commit_rec).map_err(|e| FsError::Io(e.to_string()))?;
            ctab.insert(commit_id.0, bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }

        let branch = RcBranch {
            meta: BranchMeta {
                id: branch_id,
                volume_id,
                name: "main".into(),
                head_commit: commit_id,
                base_commit: None,
                epoch: BranchEpoch(1),
                active_rev: 1,
                durable_rev: if self.durability == DurabilityMode::Durable { 1 } else { 0 },
                created_ns: now_ns,
            },
            head_rev: 1,
            base_commit: None,
            active_snap_watermarks: vec![(commit_id, 1)],
        };
        Self::save_branch_w(&tx, &branch)?;
        global.volumes.push((volume_id, commit_id));
        global.feeds.push((branch_id, BranchFeedState::default()));
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok((branch_id, commit_id))
    }

    fn apply_plan(&self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        let _g = self.write_lock.lock();
        let durable = plan.durability == DurabilityMode::Durable;
        let tx = self.begin_write(durable)?;
        let mut global = Self::load_global_w(&tx)?;

        if let Some((_, (stored_digest, outcome))) =
            global.op_cache.iter().find(|(id, _)| *id == plan.op_id)
        {
            if *stored_digest != plan.payload_digest {
                return Err(FsError::OperationDigestMismatch(plan.op_id));
            }
            return Ok(outcome.clone());
        }

        let mut branch = Self::load_branch_w(&tx, plan.branch_id)?;
        if branch.meta.epoch != plan.expected_epoch {
            return Err(FsError::StaleEpoch);
        }

        // Validate read checks
        for check in &plan.checks {
            match check {
                ReadCheck::BranchEpochMatches(bid, exp) => {
                    let b = Self::load_branch_w(&tx, *bid)?;
                    if b.meta.epoch != *exp {
                        return Err(FsError::StaleEpoch);
                    }
                }
                ReadCheck::InodeExists(ino, exp_gen) => {
                    let meta = Self::get_branch_inode_w(&tx, &branch, *ino)?
                        .ok_or(FsError::NotFound)?;
                    if let Some(g) = exp_gen {
                        if meta.gen != *g {
                            let out = CommitOutcome::Conflict {
                                reason: "inode generation changed".into(),
                            };
                            Self::record_op_global(&mut global, plan.op_id, plan.payload_digest, out.clone());
                            Self::save_global_w(&tx, &global)?;
                            tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
                            return Ok(out);
                        }
                    }
                }
                ReadCheck::InodeContentRev(ino, exp_rev) => {
                    let meta = Self::get_branch_inode_w(&tx, &branch, *ino)?
                        .ok_or(FsError::NotFound)?;
                    if meta.content_rev != *exp_rev {
                        let out = CommitOutcome::Conflict {
                            reason: "inode content_rev changed".into(),
                        };
                        Self::record_op_global(&mut global, plan.op_id, plan.payload_digest, out.clone());
                        Self::save_global_w(&tx, &global)?;
                        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
                        return Ok(out);
                    }
                }
                ReadCheck::DentryExists(parent, name, exp_target) => {
                    let got = Self::lookup_branch_dentry_w(&tx, &branch, *parent, name)?
                        .ok_or(FsError::NotFound)?;
                    if got != *exp_target {
                        let out = CommitOutcome::Conflict {
                            reason: "dentry target changed".into(),
                        };
                        Self::record_op_global(&mut global, plan.op_id, plan.payload_digest, out.clone());
                        Self::save_global_w(&tx, &global)?;
                        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
                        return Ok(out);
                    }
                }
                ReadCheck::DentryAbsent(parent, name) => {
                    if Self::lookup_branch_dentry_w(&tx, &branch, *parent, name)?.is_some() {
                        return Err(FsError::AlreadyExists);
                    }
                }
                ReadCheck::DirEmpty(dir) => {
                    let meta = Self::get_branch_inode_w(&tx, &branch, *dir)?
                        .ok_or(FsError::NotFound)?;
                    if meta.kind != NodeKind::Dir {
                        return Err(FsError::NotADirectory);
                    }
                    let (_, dentries) = Self::materialize_branch_w(&tx, &branch)?;
                    if dentries.keys().any(|(p, _)| *p == dir.0) {
                        return Err(FsError::NotEmpty);
                    }
                }
                ReadCheck::RenameNoCycle {
                    src_inode,
                    dst_parent,
                } => {
                    if src_inode == dst_parent {
                        return Err(FsError::RenameCycle);
                    }
                    let (_, dentries) = Self::materialize_branch_w(&tx, &branch)?;
                    let mut parent_map = BTreeMap::new();
                    for ((p, _), t) in dentries {
                        parent_map.insert(t, p);
                    }
                    let mut cur = dst_parent.0;
                    let mut visited = BTreeSet::new();
                    while cur != ROOT_INODE_ID.0 && visited.insert(cur) {
                        if cur == src_inode.0 {
                            return Err(FsError::RenameCycle);
                        }
                        match parent_map.get(&cur) {
                            Some(&p) => cur = p,
                            None => break,
                        }
                    }
                    if cur == src_inode.0 {
                        return Err(FsError::RenameCycle);
                    }
                }
            }
        }

        branch.head_rev += 1;
        branch.meta.active_rev += 1;
        let write_rev = branch.head_rev;

        for op in &plan.ops {
            match op {
                MetaOp::PutInode(meta) => {
                    Self::preserve_watermarks_for_inode(&tx, &branch, meta.id)?;
                    let cell = HeadCell {
                        write_rev,
                        val: Some(meta.clone()),
                    };
                    let bytes = serde_json::to_vec(&cell).map_err(|e| FsError::Io(e.to_string()))?;
                    let mut hi = tx
                        .open_table(HEAD_INODES)
                        .map_err(|e| FsError::Io(e.to_string()))?;
                    hi.insert((branch.meta.id.0, meta.id.0), bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
                MetaOp::DeleteInode(ino) => {
                    Self::preserve_watermarks_for_inode(&tx, &branch, *ino)?;
                    let cell: HeadCell<InodeMeta> = HeadCell {
                        write_rev,
                        val: None,
                    };
                    let bytes = serde_json::to_vec(&cell).map_err(|e| FsError::Io(e.to_string()))?;
                    let mut hi = tx
                        .open_table(HEAD_INODES)
                        .map_err(|e| FsError::Io(e.to_string()))?;
                    hi.insert((branch.meta.id.0, ino.0), bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
                MetaOp::PutDentry {
                    parent,
                    name,
                    target,
                } => {
                    Self::preserve_watermarks_for_dentry(&tx, &branch, *parent, name)?;
                    let cell = HeadCell {
                        write_rev,
                        val: Some(*target),
                    };
                    let bytes = serde_json::to_vec(&cell).map_err(|e| FsError::Io(e.to_string()))?;
                    let mut hd = tx
                        .open_table(HEAD_DENTRIES)
                        .map_err(|e| FsError::Io(e.to_string()))?;
                    hd.insert((branch.meta.id.0, parent.0, name.as_str()), bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
                MetaOp::DeleteDentry { parent, name } => {
                    Self::preserve_watermarks_for_dentry(&tx, &branch, *parent, name)?;
                    let cell: HeadCell<InodeId> = HeadCell {
                        write_rev,
                        val: None,
                    };
                    let bytes = serde_json::to_vec(&cell).map_err(|e| FsError::Io(e.to_string()))?;
                    let mut hd = tx
                        .open_table(HEAD_DENTRIES)
                        .map_err(|e| FsError::Io(e.to_string()))?;
                    hd.insert((branch.meta.id.0, parent.0, name.as_str()), bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
                MetaOp::RegisterObject(rec) => {
                    let mut otab = tx
                        .open_table(OBJECT_TABLE)
                        .map_err(|e| FsError::Io(e.to_string()))?;
                    let bytes = serde_json::to_vec(rec).map_err(|e| FsError::Io(e.to_string()))?;
                    otab.insert(rec.blob_id.0, bytes.as_slice())
                        .map_err(|e| FsError::Io(e.to_string()))?;
                }
                MetaOp::MarkBlobRetired(blob_id) => {
                    let mut otab = tx
                        .open_table(OBJECT_TABLE)
                        .map_err(|e| FsError::Io(e.to_string()))?;
                    let existing = otab
                        .get(blob_id.0)
                        .map_err(|e| FsError::Io(e.to_string()))?
                        .map(|v| serde_json::from_slice::<ObjectRecord>(v.value()))
                        .transpose()
                        .map_err(|e| FsError::Io(e.to_string()))?;
                    if let Some(mut rec) = existing {
                        if rec.state == BlobState::Published || rec.state == BlobState::Staged {
                            rec.state = BlobState::Retired;
                            let bytes =
                                serde_json::to_vec(&rec).map_err(|e| FsError::Io(e.to_string()))?;
                            otab.insert(blob_id.0, bytes.as_slice())
                                .map_err(|e| FsError::Io(e.to_string()))?;
                        }
                    }
                }
            }
        }

        if durable {
            branch.meta.durable_rev = branch.meta.active_rev;
            global.durable_rev = global.durable_rev.max(branch.meta.durable_rev);
        }
        let outcome = CommitOutcome::Committed {
            active_rev: branch.meta.active_rev,
            durable_rev: global.durable_rev,
        };
        Self::save_branch_w(&tx, &branch)?;
        Self::record_op_global(&mut global, plan.op_id, plan.payload_digest, outcome.clone());
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(outcome)
    }

    fn lookup_operation(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
    ) -> FsResult<Option<CommitOutcome>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let global = Self::load_global_r(&rx)?;
        if let Some((_, (stored_digest, outcome))) =
            global.op_cache.iter().find(|(id, _)| *id == op_id)
        {
            if *stored_digest != payload_digest {
                return Err(FsError::OperationDigestMismatch(op_id));
            }
            return Ok(Some(outcome.clone()));
        }
        Ok(None)
    }

    fn sync_durable(&self) -> FsResult<u64> {
        let _g = self.write_lock.lock();
        let mut tx = self.db.begin_write().map_err(|e| FsError::Io(e.to_string()))?;
        tx.set_durability(redb::Durability::Immediate);
        let mut global = Self::load_global_w(&tx)?;
        let mut max_rev = global.durable_rev;
        let mut updated_branches = Vec::new();
        {
            let btab = tx
                .open_table(BRANCH_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in btab.iter().map_err(|e| FsError::Io(e.to_string()))? {
                let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let mut b: RcBranch =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                b.meta.durable_rev = b.meta.active_rev;
                max_rev = max_rev.max(b.meta.durable_rev);
                updated_branches.push(b);
            }
        }
        for b in updated_branches {
            Self::save_branch_w(&tx, &b)?;
        }
        global.durable_rev = max_rev;
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(max_rev)
    }

    fn get_inode(&self, branch: BranchId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let b = Self::load_branch_r(&rx, branch)?;
        Self::get_branch_inode_r(&rx, &b, inode)
    }

    fn get_inode_at_commit(&self, commit: CommitId, inode: InodeId) -> FsResult<Option<InodeMeta>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        Self::get_commit_inode_r(&rx, commit, inode)
    }

    fn lookup_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let b = Self::load_branch_r(&rx, branch)?;
        Self::lookup_branch_dentry_r(&rx, &b, parent, name)
    }

    fn lookup_dentry_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        Self::lookup_commit_dentry_r(&rx, commit, parent, name)
    }

    fn readdir(
        &self,
        branch: BranchId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let b = Self::load_branch_r(&rx, branch)?;
        let parent_meta =
            Self::get_branch_inode_r(&rx, &b, parent)?.ok_or(FsError::NotFound)?;
        if parent_meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }

        let mut map: BTreeMap<String, Option<InodeId>> = BTreeMap::new();
        if let Some(base) = b.base_commit {
            Self::collect_commit_dir_r(&rx, base, parent, &mut map)?;
        }
        let head_d = rx
            .open_table(HEAD_DENTRIES)
            .map_err(|e| FsError::Io(e.to_string()))?;
        for item in head_d
            .range((branch.0, parent.0, "")..=(branch.0, parent.0, "\u{10ffff}"))
            .map_err(|e| FsError::Io(e.to_string()))?
        {
            let (k, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
            let (_, _, name) = k.value();
            let cell: HeadCell<InodeId> =
                serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
            map.insert(name.to_string(), cell.val);
        }

        Self::paginate_dentry_map(map, cookie, limit)
    }

    fn readdir_at_commit(
        &self,
        commit: CommitId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let parent_meta =
            Self::get_commit_inode_r(&rx, commit, parent)?.ok_or(FsError::NotFound)?;
        if parent_meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        let mut map: BTreeMap<String, Option<InodeId>> = BTreeMap::new();
        Self::collect_commit_dir_r(&rx, commit, parent, &mut map)?;
        Self::paginate_dentry_map(map, cookie, limit)
    }

    fn get_branch(&self, branch: BranchId) -> FsResult<Option<BranchMeta>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let tab = rx
            .open_table(BRANCH_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        match tab.get(branch.0).map_err(|e| FsError::Io(e.to_string()))? {
            Some(raw) => {
                let b: RcBranch =
                    serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
                Ok(Some(b.meta))
            }
            None => Ok(None),
        }
    }

    fn list_branches(&self, volume: VolumeId) -> FsResult<Vec<BranchMeta>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let tab = rx
            .open_table(BRANCH_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut out = Vec::new();
        for item in tab.iter().map_err(|e| FsError::Io(e.to_string()))? {
            let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
            let b: RcBranch =
                serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
            if b.meta.volume_id == volume {
                out.push(b.meta);
            }
        }
        Ok(out)
    }

    fn get_commit(&self, commit: CommitId) -> FsResult<Option<CommitNode>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let tab = rx
            .open_table(COMMIT_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        match tab.get(commit.0).map_err(|e| FsError::Io(e.to_string()))? {
            Some(raw) => {
                let c: RcCommitRecord =
                    serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
                Ok(Some(c.node))
            }
            None => Ok(None),
        }
    }

    fn get_snapshot(&self, snap: SnapshotId) -> FsResult<Option<SnapshotMeta>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let tab = rx
            .open_table(SNAP_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        match tab.get(snap.0).map_err(|e| FsError::Io(e.to_string()))? {
            Some(raw) => {
                let s: SnapshotMeta =
                    serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
                Ok(Some(s))
            }
            None => Ok(None),
        }
    }

    fn list_snapshots(&self, volume: VolumeId) -> FsResult<Vec<SnapshotMeta>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let tab = rx
            .open_table(SNAP_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut out = Vec::new();
        for item in tab.iter().map_err(|e| FsError::Io(e.to_string()))? {
            let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
            let s: SnapshotMeta =
                serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
            if s.volume_id == volume {
                out.push(s);
            }
        }
        Ok(out)
    }

    fn create_snapshot(
        &self,
        volume_id: VolumeId,
        branch_id: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(durable)?;
        let mut global = Self::load_global_w(&tx)?;
        let commit = self.publish_commit_in_tx(
            &tx,
            &mut global,
            branch_id,
            Some(format!("snapshot:{name}")),
            ChangeSummary::default(),
            now_ns,
        )?;
        let snap_id = SnapshotId(Self::alloc_id(&mut global, 1));
        let snap = SnapshotMeta {
            id: snap_id,
            volume_id,
            origin_branch: branch_id,
            commit_id: commit.id,
            name,
            durable,
            created_ns: now_ns,
        };
        {
            let mut stab = tx
                .open_table(SNAP_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let bytes = serde_json::to_vec(&snap).map_err(|e| FsError::Io(e.to_string()))?;
            stab.insert(snap_id.0, bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(snap)
    }

    fn delete_snapshot(&self, snap: SnapshotId) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        {
            let mut stab = tx
                .open_table(SNAP_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let existed = stab
                .remove(snap.0)
                .map_err(|e| FsError::Io(e.to_string()))?
                .is_some();
            if !existed {
                return Err(FsError::NotFound);
            }
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn create_branch(
        &self,
        volume_id: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let mut global = Self::load_global_w(&tx)?;
        let commit_rec = Self::load_commit_w(&tx, base_commit)?;
        if commit_rec.node.volume_id != volume_id {
            return Err(FsError::InvalidArgument(
                "base_commit belongs to different volume".into(),
            ));
        }
        let branch_id = BranchId(Self::alloc_id(&mut global, 1));
        let branch = RcBranch {
            meta: BranchMeta {
                id: branch_id,
                volume_id,
                name,
                head_commit: base_commit,
                base_commit: Some(base_commit),
                epoch: BranchEpoch(1),
                active_rev: commit_rec.node.active_rev,
                durable_rev: 0,
                created_ns: now_ns,
            },
            head_rev: 0,
            base_commit: Some(base_commit),
            active_snap_watermarks: Vec::new(),
        };
        Self::save_branch_w(&tx, &branch)?;
        global.feeds.push((branch_id, BranchFeedState::default()));
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(branch.meta)
    }

    fn delete_branch(&self, branch: BranchId) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let mut global = Self::load_global_w(&tx)?;
        {
            let mut btab = tx
                .open_table(BRANCH_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            if btab
                .remove(branch.0)
                .map_err(|e| FsError::Io(e.to_string()))?
                .is_none()
            {
                return Err(FsError::NotFound);
            }
        }
        global.feeds.retain(|(b, _)| *b != branch);
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn rollback_branch(
        &self,
        branch_id: BranchId,
        target_commit: CommitId,
        _now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(true)?;
        let mut global = Self::load_global_w(&tx)?;
        let mut branch = Self::load_branch_w(&tx, branch_id)?;
        let target = Self::load_commit_w(&tx, target_commit)?;
        if target.node.volume_id != branch.meta.volume_id {
            return Err(FsError::InvalidArgument(
                "target_commit belongs to different volume".into(),
            ));
        }

        // Preserve any head cells needed by existing watermarks before clearing branch head
        if !branch.active_snap_watermarks.is_empty() {
            let mut inode_keys = Vec::new();
            {
                let hi = tx
                    .open_table(HEAD_INODES)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                for item in hi
                    .range((branch_id.0, 0)..=(branch_id.0, u64::MAX))
                    .map_err(|e| FsError::Io(e.to_string()))?
                {
                    let (k, _) = item.map_err(|e| FsError::Io(e.to_string()))?;
                    inode_keys.push(InodeId(k.value().1));
                }
            }
            for ino in inode_keys {
                Self::preserve_watermarks_for_inode(&tx, &branch, ino)?;
            }

            let mut dentry_keys = Vec::new();
            {
                let hd = tx
                    .open_table(HEAD_DENTRIES)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                for item in hd
                    .range((branch_id.0, 0, "")..=(branch_id.0, u64::MAX, "\u{10ffff}"))
                    .map_err(|e| FsError::Io(e.to_string()))?
                {
                    let (k, _) = item.map_err(|e| FsError::Io(e.to_string()))?;
                    let (_, p, name) = k.value();
                    dentry_keys.push((InodeId(p), name.to_string()));
                }
            }
            for (p, name) in dentry_keys {
                Self::preserve_watermarks_for_dentry(&tx, &branch, p, &name)?;
            }
        }

        // Clear head entries for this branch
        {
            let mut hi = tx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let keys: Vec<(u64, u64)> = hi
                .range((branch_id.0, 0)..=(branch_id.0, u64::MAX))
                .map_err(|e| FsError::Io(e.to_string()))?
                .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                .collect();
            for k in keys {
                hi.remove(k).map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        {
            let mut hd = tx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let keys: Vec<(u64, u64, String)> = hd
                .range((branch_id.0, 0, "")..=(branch_id.0, u64::MAX, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
                .filter_map(|r| {
                    r.ok().map(|(k, _)| {
                        let (a, b, c) = k.value();
                        (a, b, c.to_string())
                    })
                })
                .collect();
            for (a, b, c) in keys {
                hd.remove((a, b, c.as_str()))
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }

        branch.meta.epoch = BranchEpoch(branch.meta.epoch.0 + 1);
        branch.meta.head_commit = target_commit;
        branch.meta.active_rev += 1;
        branch.head_rev += 1;
        branch.base_commit = Some(target_commit);
        branch.active_snap_watermarks.clear();
        Self::save_branch_w(&tx, &branch)?;

        global.feed_seq += 1;
        let barrier = global.feed_seq;
        if let Some((_, feed)) = global.feeds.iter_mut().find(|(b, _)| *b == branch_id) {
            feed.entries.clear();
            feed.resync_before_seq = barrier;
            feed.oldest_retained_seq = barrier;
        } else {
            global.feeds.push((
                branch_id,
                BranchFeedState {
                    entries: VecDeque::new(),
                    resync_before_seq: barrier,
                    oldest_retained_seq: barrier,
                },
            ));
        }

        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(branch.meta)
    }

    fn publish_commit(
        &self,
        branch: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let mut global = Self::load_global_w(&tx)?;
        let node =
            self.publish_commit_in_tx(&tx, &mut global, branch, message, summary, now_ns)?;
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(node)
    }

    fn watch_commits(
        &self,
        branch: BranchId,
        from_seq: u64,
        limit: usize,
    ) -> FsResult<Vec<ChangeFeedEntry>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let _ = Self::load_branch_r(&rx, branch)?;
        let global = Self::load_global_r(&rx)?;
        let Some((_, feed)) = global.feeds.iter().find(|(b, _)| *b == branch) else {
            return Ok(Vec::new());
        };
        if feed.resync_before_seq > 0 && from_seq < feed.resync_before_seq {
            return Err(FsError::ResyncRequired);
        }
        if feed.oldest_retained_seq > 0 && from_seq < feed.oldest_retained_seq {
            return Err(FsError::ResyncRequired);
        }
        let max_items = if limit == 0 { usize::MAX } else { limit };
        Ok(feed
            .entries
            .iter()
            .filter(|e| e.seq > from_seq)
            .take(max_items)
            .cloned()
            .collect())
    }

    fn register_sync_anchor(&self, anchor: SyncAnchor) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let mut global = Self::load_global_w(&tx)?;
        global
            .sync_anchors
            .retain(|a| a.anchor_id != anchor.anchor_id);
        global.sync_anchors.push(anchor);
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn remove_sync_anchor(&self, anchor_id: u64) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let mut global = Self::load_global_w(&tx)?;
        let before = global.sync_anchors.len();
        global.sync_anchors.retain(|a| a.anchor_id != anchor_id);
        if global.sync_anchors.len() == before {
            return Err(FsError::NotFound);
        }
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn get_object(&self, blob_id: BlobId) -> FsResult<Option<ObjectRecord>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let otab = rx
            .open_table(OBJECT_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        match otab.get(blob_id.0).map_err(|e| FsError::Io(e.to_string()))? {
            Some(raw) => Ok(Some(
                serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?,
            )),
            None => Ok(None),
        }
    }

    fn list_objects(&self) -> FsResult<Vec<ObjectRecord>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let otab = rx
            .open_table(OBJECT_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut out = Vec::new();
        for item in otab.iter().map_err(|e| FsError::Io(e.to_string()))? {
            let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
            out.push(serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?);
        }
        Ok(out)
    }

    fn put_object(&self, record: ObjectRecord) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        {
            let mut otab = tx
                .open_table(OBJECT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let bytes = serde_json::to_vec(&record).map_err(|e| FsError::Io(e.to_string()))?;
            otab.insert(record.blob_id.0, bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn transition_object_state(
        &self,
        blob_id: BlobId,
        expected: BlobState,
        next: BlobState,
    ) -> FsResult<ObjectRecord> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let updated = {
            let mut otab = tx
                .open_table(OBJECT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let raw = otab
                .get(blob_id.0)
                .map_err(|e| FsError::Io(e.to_string()))?
                .ok_or(FsError::NotFound)?;
            let mut rec: ObjectRecord =
                serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
            drop(raw);
            if rec.state != expected {
                return Err(FsError::Conflict(format!(
                    "blob {:?} state {:?} != expected {:?}",
                    blob_id, rec.state, expected
                )));
            }
            if expected == BlobState::Reclaimable && next != BlobState::Deleted {
                return Err(FsError::Conflict("reclaimable blob cannot resurrect".into()));
            }
            rec.state = next;
            let bytes = serde_json::to_vec(&rec).map_err(|e| FsError::Io(e.to_string()))?;
            otab.insert(blob_id.0, bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
            rec
        };
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(updated)
    }

    fn update_object_location(
        &self,
        blob_id: BlobId,
        expected_gen: LocationGeneration,
        new_location: PhysicalLocation,
    ) -> FsResult<ObjectRecord> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(true)?;
        let updated = {
            let mut otab = tx
                .open_table(OBJECT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let raw = otab
                .get(blob_id.0)
                .map_err(|e| FsError::Io(e.to_string()))?
                .ok_or(FsError::NotFound)?;
            let mut rec: ObjectRecord =
                serde_json::from_slice(raw.value()).map_err(|e| FsError::Io(e.to_string()))?;
            drop(raw);
            if rec.location.location_gen != expected_gen {
                return Err(FsError::Conflict("location_gen mismatch".into()));
            }
            rec.location = new_location;
            let bytes = serde_json::to_vec(&rec).map_err(|e| FsError::Io(e.to_string()))?;
            otab.insert(blob_id.0, bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
            rec
        };
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(updated)
    }

    fn collect_retention_roots(
        &self,
        pinned_inodes: &[InodeId],
        pinned_blobs: &[BlobId],
    ) -> FsResult<RetentionRoots> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let global = Self::load_global_w(&tx)?;
        let mut roots = RetentionRoots::default();
        for ino in pinned_inodes {
            roots.active_inodes.insert(*ino);
        }
        for b in pinned_blobs {
            roots.live_blobs.insert(*b);
        }

        let mut branches = Vec::new();
        {
            let btab = tx
                .open_table(BRANCH_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in btab.iter().map_err(|e| FsError::Io(e.to_string()))? {
                let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let b: RcBranch =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                branches.push(b);
            }
        }
        for b in branches {
            roots.snapshot_commits.insert(b.meta.head_commit);
            if let Some(base) = b.meta.base_commit {
                roots.snapshot_commits.insert(base);
            }
            let (inodes, _) = Self::materialize_branch_w(&tx, &b)?;
            for meta in inodes.values() {
                roots.active_inodes.insert(meta.id);
                for ext in &meta.extents {
                    roots.live_blobs.insert(ext.blob_id);
                }
            }
        }

        let mut snap_commits = Vec::new();
        {
            let stab = tx
                .open_table(SNAP_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in stab.iter().map_err(|e| FsError::Io(e.to_string()))? {
                let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let s: SnapshotMeta =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                roots.snapshot_commits.insert(s.commit_id);
                snap_commits.push(s.commit_id);
            }
        }
        for anc in &global.sync_anchors {
            roots.sync_anchor_commits.insert(anc.commit_id);
            snap_commits.push(anc.commit_id);
        }
        for cid in snap_commits {
            let mut inodes_opt = BTreeMap::new();
            let mut dentries_opt = BTreeMap::new();
            Self::collect_commit_all_w(&tx, cid, &mut inodes_opt, &mut dentries_opt)?;
            for meta in inodes_opt.into_values().flatten() {
                roots.active_inodes.insert(meta.id);
                for ext in meta.extents {
                    roots.live_blobs.insert(ext.blob_id);
                }
            }
        }
        for view in self.ephemeral_views.lock().1.values() {
            for meta in view.inodes.values() {
                roots.active_inodes.insert(meta.id);
                for ext in &meta.extents {
                    roots.live_blobs.insert(ext.blob_id);
                }
            }
        }
        for sess in &global.merge_sessions {
            if matches!(
                sess.status,
                StagedMergeStatus::InProgress | StagedMergeStatus::ReadyToCommit
            ) {
                for bid in &sess.staged_blobs {
                    roots.live_blobs.insert(*bid);
                }
                for c in &sess.conflicts {
                    if let Some(bid) = c.resolved_blob {
                        roots.live_blobs.insert(bid);
                    }
                }
            }
        }
        tx.abort().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(roots)
    }

    fn capture_active_view(&self, branch: BranchId) -> FsResult<u64> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let b = Self::load_branch_w(&tx, branch)?;
        let (inodes, dentries) = Self::materialize_branch_w(&tx, &b)?;
        tx.abort().map_err(|e| FsError::Io(e.to_string()))?;
        let mut views = self.ephemeral_views.lock();
        let id = views.0;
        views.0 += 1;
        views.1.insert(
            id,
            RcEphemeralView {
                branch_id: branch,
                active_rev: b.meta.active_rev,
                inodes,
                dentries,
            },
        );
        Ok(id)
    }

    fn restore_active_view(&self, branch: BranchId, view_id: u64) -> FsResult<()> {
        let view = self
            .ephemeral_views
            .lock()
            .1
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if view.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view belongs to different branch".into(),
            ));
        }
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let mut b = Self::load_branch_w(&tx, branch)?;
        b.head_rev += 1;
        b.meta.active_rev += 1;
        b.base_commit = None;
        b.active_snap_watermarks.clear();
        {
            let mut hi = tx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let keys: Vec<(u64, u64)> = hi
                .range((branch.0, 0)..=(branch.0, u64::MAX))
                .map_err(|e| FsError::Io(e.to_string()))?
                .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                .collect();
            for k in keys {
                hi.remove(k).map_err(|e| FsError::Io(e.to_string()))?;
            }
            for (ino, meta) in view.inodes {
                let cell = HeadCell {
                    write_rev: b.head_rev,
                    val: Some(meta),
                };
                let bytes = serde_json::to_vec(&cell).map_err(|e| FsError::Io(e.to_string()))?;
                hi.insert((branch.0, ino), bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        {
            let mut hd = tx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let keys: Vec<(u64, u64, String)> = hd
                .range((branch.0, 0, "")..=(branch.0, u64::MAX, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
                .filter_map(|r| {
                    r.ok().map(|(k, _)| {
                        let (a, b, c) = k.value();
                        (a, b, c.to_string())
                    })
                })
                .collect();
            for (x, y, z) in keys {
                hd.remove((x, y, z.as_str()))
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
            for ((parent, name), target) in view.dentries {
                let cell = HeadCell {
                    write_rev: b.head_rev,
                    val: Some(InodeId(target)),
                };
                let bytes = serde_json::to_vec(&cell).map_err(|e| FsError::Io(e.to_string()))?;
                hd.insert((branch.0, parent, name.as_str()), bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        Self::save_branch_w(&tx, &b)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn drop_active_view(&self, view_id: u64) -> FsResult<()> {
        self.ephemeral_views.lock().1.remove(&view_id);
        Ok(())
    }

    fn promote_active_view(
        &self,
        branch: BranchId,
        view_id: u64,
        name: String,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let view = self
            .ephemeral_views
            .lock()
            .1
            .get(&view_id)
            .ok_or(FsError::NotFound)?
            .clone();
        if view.branch_id != branch {
            return Err(FsError::InvalidArgument(
                "ephemeral view belongs to different branch".into(),
            ));
        }
        let _g = self.write_lock.lock();
        let tx = self.begin_write(true)?;
        let mut global = Self::load_global_w(&tx)?;
        let b = Self::load_branch_w(&tx, branch)?;
        let commit_id = CommitId(Self::alloc_id(&mut global, 1));
        let lineage_id = LogicalLineageId(Self::alloc_id(&mut global, 1));
        let node = CommitNode {
            id: commit_id,
            volume_id: b.meta.volume_id,
            branch_id: branch,
            parents: vec![b.meta.head_commit],
            lineage_id,
            active_rev: view.active_rev,
            message: Some(format!("promoted:{name}")),
            created_ns: now_ns,
        };
        {
            let mut snap_i = tx
                .open_table(SNAP_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for (ino, meta) in view.inodes {
                let bytes =
                    serde_json::to_vec(&Some(meta)).map_err(|e| FsError::Io(e.to_string()))?;
                snap_i
                    .insert((commit_id.0, ino), bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        {
            let mut snap_d = tx
                .open_table(SNAP_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for ((parent, dname), target) in view.dentries {
                let bytes = serde_json::to_vec(&Some(InodeId(target)))
                    .map_err(|e| FsError::Io(e.to_string()))?;
                snap_d
                    .insert((commit_id.0, parent, dname.as_str()), bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        let rec = RcCommitRecord {
            node,
            origin_branch: branch,
            rev: b.head_rev,
            base_commit: None,
            chain_depth: 0,
        };
        {
            let mut ctab = tx
                .open_table(COMMIT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let bytes = serde_json::to_vec(&rec).map_err(|e| FsError::Io(e.to_string()))?;
            ctab.insert(commit_id.0, bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        let snap_id = SnapshotId(Self::alloc_id(&mut global, 1));
        let snap = SnapshotMeta {
            id: snap_id,
            volume_id: b.meta.volume_id,
            origin_branch: branch,
            commit_id,
            name,
            durable: true,
            created_ns: now_ns,
        };
        {
            let mut stab = tx
                .open_table(SNAP_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let bytes = serde_json::to_vec(&snap).map_err(|e| FsError::Io(e.to_string()))?;
            stab.insert(snap_id.0, bytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(snap)
    }

    fn allocate_ids(&self, count: u64) -> FsResult<u64> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let mut global = Self::load_global_w(&tx)?;
        let base = Self::alloc_id(&mut global, count);
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(base)
    }

    fn memory_stats(&self) -> MetadataMemoryStats {
        let rx = match self.db.begin_read() {
            Ok(r) => r,
            Err(_) => return MetadataMemoryStats::default(),
        };
        let branch_count = rx
            .open_table(BRANCH_TABLE)
            .map(|t| t.len().unwrap_or(0))
            .unwrap_or(0);
        let inode_count = rx
            .open_table(HEAD_INODES)
            .map(|t| t.len().unwrap_or(0))
            .unwrap_or(0);
        MetadataMemoryStats {
            estimated_bytes: inode_count * 128 + branch_count * 256,
            inode_count,
            branch_count,
            wal_pending_bytes: 0,
        }
    }

    fn durable_revision(&self) -> u64 {
        self.db
            .begin_read()
            .ok()
            .and_then(|rx| Self::load_global_r(&rx).ok())
            .map(|g| g.durable_rev)
            .unwrap_or(0)
    }

    fn active_revision(&self, branch: BranchId) -> FsResult<u64> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(Self::load_branch_r(&rx, branch)?.meta.active_rev)
    }

    fn verify_integrity(&self) -> FsResult<Vec<String>> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(false)?;
        let mut issues = Vec::new();
        let mut branches = Vec::new();
        {
            let btab = tx
                .open_table(BRANCH_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in btab.iter().map_err(|e| FsError::Io(e.to_string()))? {
                let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                branches.push(
                    serde_json::from_slice::<RcBranch>(v.value())
                        .map_err(|e| FsError::Io(e.to_string()))?,
                );
            }
        }
        let mut objects = HashMap::new();
        {
            let otab = tx
                .open_table(OBJECT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for item in otab.iter().map_err(|e| FsError::Io(e.to_string()))? {
                let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
                let obj: ObjectRecord =
                    serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
                objects.insert(obj.blob_id, obj);
            }
        }
        for b in branches {
            let (inodes, dentries) = Self::materialize_branch_w(&tx, &b)?;
            let mut dentry_counts: HashMap<u64, u32> = HashMap::new();
            for ((parent, name), target) in &dentries {
                if !inodes.contains_key(parent) {
                    issues.push(format!(
                        "branch {:?}: dentry ({}, {:?}) missing parent",
                        b.meta.id, parent, name
                    ));
                }
                if !inodes.contains_key(target) {
                    issues.push(format!(
                        "branch {:?}: dentry ({}, {:?}) -> {} missing inode (INV-001)",
                        b.meta.id, parent, name, target
                    ));
                } else {
                    let cnt = dentry_counts.entry(*target).or_insert(0);
                    *cnt = cnt.saturating_add(1);
                }
            }
            for meta in inodes.values() {
                let dentry_count = dentry_counts.get(&meta.id.0).copied().unwrap_or(0);
                if !meta.overlay_whiteout {
                    if meta.kind == NodeKind::Dir {
                        if meta.nlink != 1 {
                            issues.push(format!(
                                "branch {:?}: dir inode {} has nlink={} != 1 (INV-007)",
                                b.meta.id, meta.id, meta.nlink
                            ));
                        }
                        if meta.id == ROOT_INODE_ID {
                            if dentry_count != 0 {
                                issues.push(format!(
                                    "branch {:?}: root dir inode {} has {} parent dentries (INV-007)",
                                    b.meta.id, meta.id, dentry_count
                                ));
                            }
                        } else if dentry_count != 1 {
                            issues.push(format!(
                                "branch {:?}: dir inode {} has dentry_count={} != 1 (INV-007)",
                                b.meta.id, meta.id, dentry_count
                            ));
                        }
                    } else if meta.nlink == 0 && dentry_count == 0 {
                        // Active open-unlinked inode (`INV-008`) awaiting final handle close.
                    } else if meta.nlink != dentry_count {
                        issues.push(format!(
                            "branch {:?}: inode {} has nlink={} != dentry_count={} (INV-007)",
                            b.meta.id, meta.id, meta.nlink, dentry_count
                        ));
                    }
                }
                for ext in &meta.extents {
                    match objects.get(&ext.blob_id) {
                        None => issues.push(format!(
                            "branch {:?}: inode {} missing blob {:?} (INV-003)",
                            b.meta.id, meta.id, ext.blob_id
                        )),
                        Some(obj)
                            if obj.state == BlobState::Deleted
                                || obj.state == BlobState::Reclaimable =>
                        {
                            issues.push(format!(
                                "branch {:?}: inode {} extent references {:?} in state {:?} (INV-009)",
                                b.meta.id, meta.id, ext.blob_id, obj.state
                            ));
                        }
                        _ => {}
                    }
                }
            }
        }
        tx.abort().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(issues)
    }

    fn list_volumes(&self) -> FsResult<Vec<VolumeId>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let global = Self::load_global_r(&rx)?;
        let mut out: Vec<VolumeId> = global.volumes.into_iter().map(|(v, _)| v).collect();
        out.sort_by_key(|v| v.0);
        out.dedup();
        Ok(out)
    }

    fn list_commits(&self, volume: VolumeId) -> FsResult<Vec<CommitNode>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let ctab = rx
            .open_table(COMMIT_TABLE)
            .map_err(|e| FsError::Io(e.to_string()))?;
        let mut out = Vec::new();
        for item in ctab.iter().map_err(|e| FsError::Io(e.to_string()))? {
            let (_, v) = item.map_err(|e| FsError::Io(e.to_string()))?;
            let rec: RcCommitRecord =
                serde_json::from_slice(v.value()).map_err(|e| FsError::Io(e.to_string()))?;
            if rec.node.volume_id == volume {
                out.push(rec.node);
            }
        }
        out.sort_by_key(|c| c.id.0);
        Ok(out)
    }

    fn list_sync_anchors(&self, volume: VolumeId) -> FsResult<Vec<SyncAnchor>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let global = Self::load_global_r(&rx)?;
        let mut out: Vec<SyncAnchor> = global
            .sync_anchors
            .into_iter()
            .filter(|a| a.volume_id == volume)
            .collect();
        out.sort_by_key(|a| a.anchor_id);
        Ok(out)
    }

    fn publish_restored_commit(
        &self,
        volume: VolumeId,
        branch: BranchId,
        parents: Vec<CommitId>,
        lineage_id: LogicalLineageId,
        message: Option<String>,
        created_ns: u64,
    ) -> FsResult<CommitNode> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(self.durability == DurabilityMode::Durable)?;
        let mut global = Self::load_global_w(&tx)?;
        let b_meta = Self::load_branch_w(&tx, branch)?;
        if b_meta.meta.volume_id != volume {
            return Err(FsError::InvalidArgument(
                "branch belongs to different volume".into(),
            ));
        }
        let node = self.publish_commit_with_lineage_in_tx(
            &tx,
            &mut global,
            branch,
            Some(parents),
            Some(lineage_id),
            message,
            ChangeSummary::default(),
            created_ns,
        )?;
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(node)
    }

    fn publish_merge_commit(
        &self,
        volume: VolumeId,
        branch: BranchId,
        parents: Vec<CommitId>,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(self.durability == DurabilityMode::Durable)?;
        let mut global = Self::load_global_w(&tx)?;
        let b_meta = Self::load_branch_w(&tx, branch)?;
        if b_meta.meta.volume_id != volume {
            return Err(FsError::InvalidArgument(
                "branch belongs to different volume".into(),
            ));
        }
        if parents.is_empty() {
            return Err(FsError::InvalidArgument(
                "merge commit requires at least one parent".into(),
            ));
        }
        for &parent in &parents {
            let p_rec = Self::load_commit_w(&tx, parent)?;
            if p_rec.node.volume_id != volume {
                return Err(FsError::InvalidArgument(
                    "parent commit belongs to different volume".into(),
                ));
            }
        }
        let node = self.publish_commit_with_lineage_in_tx(
            &tx,
            &mut global,
            branch,
            Some(parents),
            None,
            message,
            summary,
            now_ns,
        )?;
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(node)
    }

    fn put_merge_session(&self, session: StagedMergeSession) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(self.durability == DurabilityMode::Durable)?;
        let mut global = Self::load_global_w(&tx)?;
        global
            .merge_sessions
            .retain(|s| s.session_id != session.session_id);
        global.merge_sessions.push(session);
        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn get_merge_session(&self, session_id: MergeSessionId) -> FsResult<Option<StagedMergeSession>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let global = Self::load_global_r(&rx)?;
        Ok(global
            .merge_sessions
            .into_iter()
            .find(|s| s.session_id == session_id))
    }

    fn list_merge_sessions(&self, branch: Option<BranchId>) -> FsResult<Vec<StagedMergeSession>> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let global = Self::load_global_r(&rx)?;
        let mut out: Vec<StagedMergeSession> = global
            .merge_sessions
            .into_iter()
            .filter(|s| branch.map_or(true, |b| s.target_branch == b))
            .collect();
        out.sort_by_key(|s| s.session_id.0);
        Ok(out)
    }

    fn delete_merge_session(&self, session_id: MergeSessionId) -> FsResult<bool> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(self.durability == DurabilityMode::Durable)?;
        let mut global = Self::load_global_w(&tx)?;
        let before = global.merge_sessions.len();
        global.merge_sessions.retain(|s| s.session_id != session_id);
        let removed = global.merge_sessions.len() != before;
        if removed {
            Self::save_global_w(&tx, &global)?;
            tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        } else {
            tx.abort().map_err(|e| FsError::Io(e.to_string()))?;
        }
        Ok(removed)
    }

    fn export_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        let rx = self.db.begin_read().map_err(|e| FsError::Io(e.to_string()))?;
        let rec = Self::load_commit_r(&rx, commit)?;
        let mut inodes_opt: BTreeMap<u64, Option<InodeMeta>> = BTreeMap::new();
        let mut dentries_opt: BTreeMap<(u64, String), Option<InodeId>> = BTreeMap::new();
        Self::collect_commit_all_r(&rx, commit, &mut inodes_opt, &mut dentries_opt)?;
        let inodes = inodes_opt.into_values().flatten().collect();
        let dentries = dentries_opt
            .into_iter()
            .filter_map(|((parent, name), target)| {
                target.map(|t| ExportedDentryRecord {
                    parent: InodeId(parent),
                    name,
                    target: t,
                })
            })
            .collect();
        Ok(CommitTreeExport {
            node: rec.node,
            inodes,
            dentries,
        })
    }

    fn import_commit_snapshot(&self, export: CommitTreeExport) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(self.durability == DurabilityMode::Durable)?;
        let mut global = Self::load_global_w(&tx)?;
        global.next_id = global.next_id.max(export.node.id.0.saturating_add(1));

        let already = {
            let ctab = tx
                .open_table(COMMIT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let exists = ctab
                .get(export.node.id.0)
                .map_err(|e| FsError::Io(e.to_string()))?
                .is_some();
            exists
        };
        if already {
            Self::save_global_w(&tx, &global)?;
            tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
            return Ok(());
        }

        let commit_id = export.node.id;
        let rec = RcCommitRecord {
            node: export.node,
            origin_branch: BranchId(0),
            rev: 0,
            base_commit: None,
            chain_depth: 0,
        };
        {
            let mut ctab = tx
                .open_table(COMMIT_TABLE)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let cbytes = serde_json::to_vec(&rec).map_err(|e| FsError::Io(e.to_string()))?;
            ctab.insert(commit_id.0, cbytes.as_slice())
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        {
            let mut snap_i = tx
                .open_table(SNAP_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for meta in export.inodes {
                let id = meta.id.0;
                let bytes =
                    serde_json::to_vec(&Some(meta)).map_err(|e| FsError::Io(e.to_string()))?;
                snap_i
                    .insert((commit_id.0, id), bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        {
            let mut snap_d = tx
                .open_table(SNAP_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            for d in export.dentries {
                let bytes = serde_json::to_vec(&Some(d.target))
                    .map_err(|e| FsError::Io(e.to_string()))?;
                snap_d
                    .insert((commit_id.0, d.parent.0, d.name.as_str()), bytes.as_slice())
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }

        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(())
    }

    fn advance_branch_head_checked(
        &self,
        branch_id: BranchId,
        expected_head: CommitId,
        expected_epoch: BranchEpoch,
        new_head: CommitId,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let _g = self.write_lock.lock();
        let tx = self.begin_write(self.durability == DurabilityMode::Durable)?;
        let mut global = Self::load_global_w(&tx)?;
        let mut branch = Self::load_branch_w(&tx, branch_id)?;
        let target = Self::load_commit_w(&tx, new_head)?;
        if target.node.volume_id != branch.meta.volume_id {
            return Err(FsError::InvalidArgument(
                "new_head commit belongs to different volume".into(),
            ));
        }
        if branch.meta.epoch != expected_epoch {
            return Err(FsError::StaleEpoch);
        }
        if branch.meta.head_commit != expected_head {
            return Err(FsError::SyncDiverged(format!(
                "branch {:?} head {:?} != expected {:?}",
                branch_id, branch.meta.head_commit, expected_head
            )));
        }

        if !branch.active_snap_watermarks.is_empty() {
            let mut inode_keys = Vec::new();
            {
                let hi = tx
                    .open_table(HEAD_INODES)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                for item in hi
                    .range((branch_id.0, 0)..=(branch_id.0, u64::MAX))
                    .map_err(|e| FsError::Io(e.to_string()))?
                {
                    let (k, _) = item.map_err(|e| FsError::Io(e.to_string()))?;
                    inode_keys.push(InodeId(k.value().1));
                }
            }
            for ino in inode_keys {
                Self::preserve_watermarks_for_inode(&tx, &branch, ino)?;
            }

            let mut dentry_keys = Vec::new();
            {
                let hd = tx
                    .open_table(HEAD_DENTRIES)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                for item in hd
                    .range((branch_id.0, 0, "")..=(branch_id.0, u64::MAX, "\u{10ffff}"))
                    .map_err(|e| FsError::Io(e.to_string()))?
                {
                    let (k, _) = item.map_err(|e| FsError::Io(e.to_string()))?;
                    let (_, p, name) = k.value();
                    dentry_keys.push((InodeId(p), name.to_string()));
                }
            }
            for (p, name) in dentry_keys {
                Self::preserve_watermarks_for_dentry(&tx, &branch, p, &name)?;
            }
        }

        {
            let mut hi = tx
                .open_table(HEAD_INODES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let keys: Vec<(u64, u64)> = hi
                .range((branch_id.0, 0)..=(branch_id.0, u64::MAX))
                .map_err(|e| FsError::Io(e.to_string()))?
                .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                .collect();
            for k in keys {
                hi.remove(k).map_err(|e| FsError::Io(e.to_string()))?;
            }
        }
        {
            let mut hd = tx
                .open_table(HEAD_DENTRIES)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let keys: Vec<(u64, u64, String)> = hd
                .range((branch_id.0, 0, "")..=(branch_id.0, u64::MAX, "\u{10ffff}"))
                .map_err(|e| FsError::Io(e.to_string()))?
                .filter_map(|r| {
                    r.ok().map(|(k, _)| {
                        let (a, b, c) = k.value();
                        (a, b, c.to_string())
                    })
                })
                .collect();
            for (a, b, c) in keys {
                hd.remove((a, b, c.as_str()))
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }

        branch.meta.head_commit = new_head;
        branch.meta.active_rev += 1;
        branch.head_rev += 1;
        branch.base_commit = Some(new_head);
        branch.active_snap_watermarks.clear();
        Self::save_branch_w(&tx, &branch)?;

        global.feed_seq += 1;
        let seq = global.feed_seq;
        let feed_entry = ChangeFeedEntry {
            seq,
            branch_id,
            epoch: branch.meta.epoch,
            commit_id: new_head,
            summary,
            created_ns: now_ns,
        };
        if let Some((_, feed)) = global.feeds.iter_mut().find(|(b, _)| *b == branch_id) {
            if feed.entries.len() >= CHANGE_FEED_CAPACITY {
                if let Some(ev) = feed.entries.pop_front() {
                    feed.oldest_retained_seq = ev.seq;
                }
            }
            feed.entries.push_back(feed_entry);
        } else {
            let mut feed = BranchFeedState::default();
            feed.entries.push_back(feed_entry);
            global.feeds.push((branch_id, feed));
        }

        Self::save_global_w(&tx, &global)?;
        tx.commit().map_err(|e| FsError::Io(e.to_string()))?;
        Ok(branch.meta)
    }
}

impl RouteCMetadataStore {
    fn record_op_global(
        global: &mut RcGlobalState,
        op_id: OperationId,
        digest: [u8; 32],
        outcome: CommitOutcome,
    ) {
        if let Some((_, entry)) = global.op_cache.iter_mut().find(|(id, _)| *id == op_id) {
            *entry = (digest, outcome);
            return;
        }
        if global.op_cache.len() >= OP_CACHE_CAPACITY {
            global.op_cache.remove(0);
        }
        global.op_cache.push((op_id, (digest, outcome)));
    }
}
