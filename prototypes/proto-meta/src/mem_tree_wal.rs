use parking_lot::RwLock;
use proto_common::{
    BranchEpoch, BranchId, Dentry, DurabilityMode, FsError, FsResult, InodeId, InodeMeta, MetaOp,
    MetadataEngine, MutationPlan, ReaddirCookie, ReaddirPage, SnapshotId, TxOutcome,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::common::{
    check_is_ancestor_via_scan, make_root_inode, paginate_dentries, validate_plan_against_view,
};

const MAX_KEYS: usize = 31;
const WAL_MAGIC: [u8; 4] = *b"HWAL";

#[derive(Debug, Clone)]
enum PNode<K, V> {
    Leaf {
        entries: Vec<(K, V)>,
    },
    Internal {
        keys: Vec<K>,
        children: Vec<Arc<PNode<K, V>>>,
    },
}

/// Structural-sharing `Arc` path-copied persistent B-Tree.
/// `Clone` is O(1) (`Arc::clone`), preserving existing snapshots immutably.
#[derive(Debug, Clone)]
pub struct PersistentBTree<K, V> {
    root: Arc<PNode<K, V>>,
    len: usize,
}

impl<K: Ord + Clone, V: Clone> PersistentBTree<K, V> {
    pub fn new() -> Self {
        Self {
            root: Arc::new(PNode::Leaf {
                entries: Vec::new(),
            }),
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        let mut cur = &self.root;
        loop {
            match cur.as_ref() {
                PNode::Leaf { entries } => {
                    return entries
                        .binary_search_by(|(k, _)| k.cmp(key))
                        .ok()
                        .map(|idx| &entries[idx].1);
                }
                PNode::Internal { keys, children } => {
                    let idx = match keys.binary_search(key) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    cur = &children[idx];
                }
            }
        }
    }

    pub fn range_from(&self, start: &K, mut on_kv: impl FnMut(&K, &V) -> bool) {
        Self::range_rec(&self.root, start, &mut on_kv);
    }

    fn range_rec(node: &PNode<K, V>, start: &K, on_kv: &mut impl FnMut(&K, &V) -> bool) -> bool {
        match node {
            PNode::Leaf { entries } => {
                let idx = entries.partition_point(|(k, _)| k < start);
                for (k, v) in &entries[idx..] {
                    if !on_kv(k, v) {
                        return false;
                    }
                }
                true
            }
            PNode::Internal { keys, children } => {
                let start_child = keys.partition_point(|k| k <= start);
                for child in &children[start_child..] {
                    if !Self::range_rec(child, start, on_kv) {
                        return false;
                    }
                }
                true
            }
        }
    }

    pub fn insert(&self, key: K, val: V) -> Self {
        enum Res<K, V> {
            Single(Arc<PNode<K, V>>, bool),
            Split(Arc<PNode<K, V>>, K, Arc<PNode<K, V>>, bool),
        }

        fn rec<K: Ord + Clone, V: Clone>(node: &PNode<K, V>, key: K, val: V) -> Res<K, V> {
            match node {
                PNode::Leaf { entries } => {
                    let mut next = entries.clone();
                    let inserted = match next.binary_search_by(|(k, _)| k.cmp(&key)) {
                        Ok(i) => {
                            next[i].1 = val;
                            false
                        }
                        Err(i) => {
                            next.insert(i, (key, val));
                            true
                        }
                    };
                    if next.len() <= MAX_KEYS {
                        Res::Single(Arc::new(PNode::Leaf { entries: next }), inserted)
                    } else {
                        let mid = next.len() / 2;
                        let right = next.split_off(mid);
                        let sep = right[0].0.clone();
                        Res::Split(
                            Arc::new(PNode::Leaf { entries: next }),
                            sep,
                            Arc::new(PNode::Leaf { entries: right }),
                            inserted,
                        )
                    }
                }
                PNode::Internal { keys, children } => {
                    let idx = match keys.binary_search(&key) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    match rec(&children[idx], key, val) {
                        Res::Single(nc, inserted) => {
                            let mut next_children = children.clone();
                            next_children[idx] = nc;
                            Res::Single(
                                Arc::new(PNode::Internal {
                                    keys: keys.clone(),
                                    children: next_children,
                                }),
                                inserted,
                            )
                        }
                        Res::Split(l, sep, r, inserted) => {
                            let mut next_keys = keys.clone();
                            let mut next_children = children.clone();
                            next_children[idx] = l;
                            next_keys.insert(idx, sep);
                            next_children.insert(idx + 1, r);
                            if next_keys.len() <= MAX_KEYS {
                                Res::Single(
                                    Arc::new(PNode::Internal {
                                        keys: next_keys,
                                        children: next_children,
                                    }),
                                    inserted,
                                )
                            } else {
                                let mid = next_keys.len() / 2;
                                let up_sep = next_keys[mid].clone();
                                let right_keys = next_keys.split_off(mid + 1);
                                next_keys.pop();
                                let right_children = next_children.split_off(mid + 1);
                                Res::Split(
                                    Arc::new(PNode::Internal {
                                        keys: next_keys,
                                        children: next_children,
                                    }),
                                    up_sep,
                                    Arc::new(PNode::Internal {
                                        keys: right_keys,
                                        children: right_children,
                                    }),
                                    inserted,
                                )
                            }
                        }
                    }
                }
            }
        }

        match rec(&self.root, key, val) {
            Res::Single(root, inserted) => Self {
                root,
                len: if inserted { self.len + 1 } else { self.len },
            },
            Res::Split(l, sep, r, inserted) => Self {
                root: Arc::new(PNode::Internal {
                    keys: vec![sep],
                    children: vec![l, r],
                }),
                len: if inserted { self.len + 1 } else { self.len },
            },
        }
    }

    pub fn remove(&self, key: &K) -> Self {
        fn rec<K: Ord + Clone, V: Clone>(
            node: &PNode<K, V>,
            key: &K,
        ) -> Option<Arc<PNode<K, V>>> {
            match node {
                PNode::Leaf { entries } => {
                    if let Ok(idx) = entries.binary_search_by(|(k, _)| k.cmp(key)) {
                        let mut next = entries.clone();
                        next.remove(idx);
                        Some(Arc::new(PNode::Leaf { entries: next }))
                    } else {
                        None
                    }
                }
                PNode::Internal { keys, children } => {
                    let idx = match keys.binary_search(key) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    rec(&children[idx], key).map(|nc| {
                        let mut next_children = children.clone();
                        next_children[idx] = nc;
                        Arc::new(PNode::Internal {
                            keys: keys.clone(),
                            children: next_children,
                        })
                    })
                }
            }
        }

        match rec(&self.root, key) {
            Some(root) => Self {
                root,
                len: self.len.saturating_sub(1),
            },
            None => self.clone(),
        }
    }

    pub fn collect_all(&self) -> Vec<(K, V)> {
        let mut out = Vec::with_capacity(self.len);
        fn rec<K: Clone, V: Clone>(node: &PNode<K, V>, out: &mut Vec<(K, V)>) {
            match node {
                PNode::Leaf { entries } => out.extend(entries.iter().cloned()),
                PNode::Internal { children, .. } => {
                    for c in children {
                        rec(c, out);
                    }
                }
            }
        }
        rec(&self.root, &mut out);
        out
    }
}

impl<K: Ord + Clone, V: Clone> Default for PersistentBTree<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
struct TreeState {
    inodes: PersistentBTree<u64, InodeMeta>,
    dentries: PersistentBTree<(u64, String), u64>,
    rev: u64,
    epoch: BranchEpoch,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum WalRecord {
    ApplyOps {
        branch: BranchId,
        new_rev: u64,
        ops: Vec<MetaOp>,
    },
    CreateSnapshot {
        branch: BranchId,
        snapshot: SnapshotId,
    },
    CreateBranch {
        snapshot: SnapshotId,
        new_branch: BranchId,
    },
    Rollback {
        branch: BranchId,
        snapshot: SnapshotId,
        new_epoch: BranchEpoch,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckpointBranch {
    branch: BranchId,
    rev: u64,
    epoch: BranchEpoch,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckpointSnapshot {
    snapshot: SnapshotId,
    rev: u64,
    inodes: Vec<(u64, InodeMeta)>,
    dentries: Vec<((u64, String), u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckpointImage {
    branches: Vec<CheckpointBranch>,
    snapshots: Vec<CheckpointSnapshot>,
}

struct MemTreeInner {
    branches: HashMap<BranchId, TreeState>,
    snapshots: HashMap<SnapshotId, TreeState>,
    wal_writer: Option<BufWriter<File>>,
    wal_dir: Option<PathBuf>,
    ops_since_ckpt: usize,
    checkpoint_every: usize,
}

/// Route D: `Arc`-path-copied In-Memory Persistent B-Tree + Sequential CRC32C WAL + Periodic Checkpoint.
pub struct MemTreeWalEngine {
    inner: RwLock<MemTreeInner>,
    durability: DurabilityMode,
    bytes_written: AtomicU64,
}

impl MemTreeWalEngine {
    pub fn new_volatile() -> Self {
        let mut branches = HashMap::new();
        let inodes = PersistentBTree::new().insert(1, make_root_inode());
        branches.insert(
            BranchId(0),
            TreeState {
                inodes,
                dentries: PersistentBTree::new(),
                rev: 1,
                epoch: BranchEpoch(1),
            },
        );
        Self {
            inner: RwLock::new(MemTreeInner {
                branches,
                snapshots: HashMap::new(),
                wal_writer: None,
                wal_dir: None,
                ops_since_ckpt: 0,
                checkpoint_every: usize::MAX,
            }),
            durability: DurabilityMode::Volatile,
            bytes_written: AtomicU64::new(0),
        }
    }

    pub fn open_or_recover(
        dir: &Path,
        durability: DurabilityMode,
        checkpoint_every: usize,
    ) -> FsResult<Self> {
        fs::create_dir_all(dir).map_err(|e| FsError::Io(e.to_string()))?;
        let ckpt_path = dir.join("checkpoint.bin");
        let wal_path = dir.join("wal.log");

        let mut branches = HashMap::new();
        let mut snapshots = HashMap::new();

        if ckpt_path.exists() {
            let bytes = fs::read(&ckpt_path).map_err(|e| FsError::Io(e.to_string()))?;
            if bytes.len() >= 4 {
                let stored_crc = u32::from_le_bytes(bytes[..4].try_into().unwrap());
                let payload = &bytes[4..];
                if crc32fast::hash(payload) == stored_crc {
                    let img: CheckpointImage =
                        serde_json::from_slice(payload).map_err(|e| FsError::Io(e.to_string()))?;
                    for b in img.branches {
                        let mut itree = PersistentBTree::new();
                        for (k, v) in b.inodes {
                            itree = itree.insert(k, v);
                        }
                        let mut dtree = PersistentBTree::new();
                        for (k, v) in b.dentries {
                            dtree = dtree.insert(k, v);
                        }
                        branches.insert(
                            b.branch,
                            TreeState {
                                inodes: itree,
                                dentries: dtree,
                                rev: b.rev,
                                epoch: b.epoch,
                            },
                        );
                    }
                    for s in img.snapshots {
                        let mut itree = PersistentBTree::new();
                        for (k, v) in s.inodes {
                            itree = itree.insert(k, v);
                        }
                        let mut dtree = PersistentBTree::new();
                        for (k, v) in s.dentries {
                            dtree = dtree.insert(k, v);
                        }
                        snapshots.insert(
                            s.snapshot,
                            TreeState {
                                inodes: itree,
                                dentries: dtree,
                                rev: s.rev,
                                epoch: BranchEpoch(1),
                            },
                        );
                    }
                }
            }
        }

        if branches.is_empty() {
            let inodes = PersistentBTree::new().insert(1, make_root_inode());
            branches.insert(
                BranchId(0),
                TreeState {
                    inodes,
                    dentries: PersistentBTree::new(),
                    rev: 1,
                    epoch: BranchEpoch(1),
                },
            );
        }

        // Replay valid WAL frames; gracefully stop at truncated or corrupted tail frame.
        let mut valid_len = 0usize;
        if wal_path.exists() {
            let mut buf = Vec::new();
            File::open(&wal_path)
                .map_err(|e| FsError::Io(e.to_string()))?
                .read_to_end(&mut buf)
                .map_err(|e| FsError::Io(e.to_string()))?;
            let mut pos = 0usize;
            while pos + 12 <= buf.len() {
                if buf[pos..pos + 4] != WAL_MAGIC {
                    break;
                }
                let len = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap()) as usize;
                let expected_crc = u32::from_le_bytes(buf[pos + 8..pos + 12].try_into().unwrap());
                if pos + 12 + len > buf.len() {
                    break; // truncated tail frame on crash
                }
                let payload = &buf[pos + 12..pos + 12 + len];
                if crc32fast::hash(payload) != expected_crc {
                    break; // corrupted tail frame on crash
                }
                let rec: WalRecord = match serde_json::from_slice(payload) {
                    Ok(r) => r,
                    Err(_) => break,
                };
                apply_wal_record(&mut branches, &mut snapshots, rec)?;
                pos += 12 + len;
                valid_len = pos;
            }
            if valid_len < buf.len() {
                let f = OpenOptions::new()
                    .write(true)
                    .open(&wal_path)
                    .map_err(|e| FsError::Io(e.to_string()))?;
                f.set_len(valid_len as u64)
                    .map_err(|e| FsError::Io(e.to_string()))?;
            }
        }

        let wal_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&wal_path)
            .map_err(|e| FsError::Io(e.to_string()))?;

        Ok(Self {
            inner: RwLock::new(MemTreeInner {
                branches,
                snapshots,
                wal_writer: Some(BufWriter::new(wal_file)),
                wal_dir: Some(dir.to_path_buf()),
                ops_since_ckpt: 0,
                checkpoint_every: checkpoint_every.max(1),
            }),
            durability,
            bytes_written: AtomicU64::new(0),
        })
    }

    pub fn force_checkpoint(&self) -> FsResult<()> {
        let mut g = self.inner.write();
        self.write_checkpoint_locked(&mut g)
    }

    fn append_wal_locked(&self, g: &mut MemTreeInner, rec: &WalRecord) -> FsResult<()> {
        if self.durability == DurabilityMode::Volatile {
            return Ok(());
        }
        let Some(ref mut writer) = g.wal_writer else {
            return Ok(());
        };
        let payload = serde_json::to_vec(rec).map_err(|e| FsError::Io(e.to_string()))?;
        let crc = crc32fast::hash(&payload);
        let len_u32 = payload.len() as u32;
        writer
            .write_all(&WAL_MAGIC)
            .map_err(|e| FsError::Io(e.to_string()))?;
        writer
            .write_all(&len_u32.to_le_bytes())
            .map_err(|e| FsError::Io(e.to_string()))?;
        writer
            .write_all(&crc.to_le_bytes())
            .map_err(|e| FsError::Io(e.to_string()))?;
        writer
            .write_all(&payload)
            .map_err(|e| FsError::Io(e.to_string()))?;
        self.bytes_written
            .fetch_add((12 + payload.len()) as u64, Ordering::Relaxed);

        if self.durability == DurabilityMode::Durable {
            writer.flush().map_err(|e| FsError::Io(e.to_string()))?;
            writer
                .get_ref()
                .sync_data()
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        g.ops_since_ckpt += 1;
        Ok(())
    }

    fn maybe_checkpoint_locked(&self, g: &mut MemTreeInner) -> FsResult<()> {
        if self.durability != DurabilityMode::Volatile && g.ops_since_ckpt >= g.checkpoint_every {
            self.write_checkpoint_locked(g)?;
        }
        Ok(())
    }

    fn write_checkpoint_locked(&self, g: &mut MemTreeInner) -> FsResult<()> {
        let Some(ref dir) = g.wal_dir else {
            return Ok(());
        };
        let branches = g
            .branches
            .iter()
            .map(|(&branch, st)| CheckpointBranch {
                branch,
                rev: st.rev,
                epoch: st.epoch,
                inodes: st.inodes.collect_all(),
                dentries: st.dentries.collect_all(),
            })
            .collect();
        let snapshots = g
            .snapshots
            .iter()
            .map(|(&snapshot, st)| CheckpointSnapshot {
                snapshot,
                rev: st.rev,
                inodes: st.inodes.collect_all(),
                dentries: st.dentries.collect_all(),
            })
            .collect();
        let img = CheckpointImage {
            branches,
            snapshots,
        };
        let payload = serde_json::to_vec(&img).map_err(|e| FsError::Io(e.to_string()))?;
        let crc = crc32fast::hash(&payload);
        let tmp = dir.join("checkpoint.tmp");
        let target = dir.join("checkpoint.bin");
        {
            let mut f = File::create(&tmp).map_err(|e| FsError::Io(e.to_string()))?;
            f.write_all(&crc.to_le_bytes())
                .map_err(|e| FsError::Io(e.to_string()))?;
            f.write_all(&payload)
                .map_err(|e| FsError::Io(e.to_string()))?;
            f.sync_all().map_err(|e| FsError::Io(e.to_string()))?;
        }
        fs::rename(&tmp, &target).map_err(|e| FsError::Io(e.to_string()))?;
        self.bytes_written
            .fetch_add((4 + payload.len()) as u64, Ordering::Relaxed);

        // Reset WAL after durable checkpoint swap.
        g.wal_writer = None;
        let wal_path = dir.join("wal.log");
        let wal_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&wal_path)
            .map_err(|e| FsError::Io(e.to_string()))?;
        wal_file.sync_all().map_err(|e| FsError::Io(e.to_string()))?;
        g.wal_writer = Some(BufWriter::new(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&wal_path)
                .map_err(|e| FsError::Io(e.to_string()))?,
        ));
        g.ops_since_ckpt = 0;
        Ok(())
    }
}

fn apply_ops_to_state(state: &mut TreeState, ops: &[MetaOp]) -> FsResult<()> {
    let mut inodes = state.inodes.clone();
    let mut dentries = state.dentries.clone();
    for op in ops {
        match op {
            MetaOp::CreateInode { inode } | MetaOp::UpdateInode { inode } => {
                inodes = inodes.insert(inode.id.0, inode.clone());
            }
            MetaOp::DeleteInode { id } => {
                inodes = inodes.remove(&id.0);
            }
            MetaOp::PutDentry {
                parent,
                name,
                target,
            } => {
                dentries = dentries.insert((parent.0, name.clone()), target.0);
            }
            MetaOp::RemoveDentry { parent, name } => {
                dentries = dentries.remove(&(parent.0, name.clone()));
            }
            MetaOp::Rename {
                src_parent,
                src_name,
                dst_parent,
                dst_name,
                overwrite,
            } => {
                let src_key = (src_parent.0, src_name.clone());
                let Some(&target) = dentries.get(&src_key) else {
                    return Err(FsError::NotFound);
                };
                let dst_key = (dst_parent.0, dst_name.clone());
                if dentries.get(&dst_key).is_some() && !*overwrite {
                    return Err(FsError::AlreadyExists);
                }
                dentries = dentries.remove(&src_key).insert(dst_key, target);
            }
        }
    }
    state.inodes = inodes;
    state.dentries = dentries;
    Ok(())
}

fn apply_wal_record(
    branches: &mut HashMap<BranchId, TreeState>,
    snapshots: &mut HashMap<SnapshotId, TreeState>,
    rec: WalRecord,
) -> FsResult<()> {
    match rec {
        WalRecord::ApplyOps {
            branch,
            new_rev,
            ops,
        } => {
            if let Some(st) = branches.get_mut(&branch) {
                apply_ops_to_state(st, &ops)?;
                st.rev = new_rev;
            }
        }
        WalRecord::CreateSnapshot { branch, snapshot } => {
            if let Some(st) = branches.get(&branch) {
                snapshots.insert(snapshot, st.clone());
            }
        }
        WalRecord::CreateBranch {
            snapshot,
            new_branch,
        } => {
            if let Some(st) = snapshots.get(&snapshot) {
                let mut b = st.clone();
                b.rev = 0;
                b.epoch = BranchEpoch(1);
                branches.insert(new_branch, b);
            }
        }
        WalRecord::Rollback {
            branch,
            snapshot,
            new_epoch,
        } => {
            if let (Some(snap), Some(cur)) = (snapshots.get(&snapshot).cloned(), branches.get_mut(&branch)) {
                cur.inodes = snap.inodes;
                cur.dentries = snap.dentries;
                cur.epoch = new_epoch;
                cur.rev += 1;
            }
        }
    }
    Ok(())
}

fn readdir_tree(
    tree: &PersistentBTree<(u64, String), u64>,
    dir: InodeId,
    cookie: Option<&ReaddirCookie>,
    limit: usize,
) -> ReaddirPage {
    let mut map = BTreeMap::new();
    tree.range_from(&(dir.0, String::new()), |(p, name), &ino| {
        if *p != dir.0 {
            return false;
        }
        map.insert(name.clone(), Some(InodeId(ino)));
        true
    });
    paginate_dentries(map, cookie, limit)
}

fn find_parent_tree(tree: &PersistentBTree<(u64, String), u64>, target: InodeId) -> Option<InodeId> {
    let mut found = None;
    tree.range_from(&(0, String::new()), |(p, _), &ino| {
        if ino == target.0 {
            found = Some(InodeId(*p));
            return false;
        }
        true
    });
    found
}

impl MetadataEngine for MemTreeWalEngine {
    fn engine_name(&self) -> &'static str {
        match self.durability {
            DurabilityMode::Volatile => "route-d-arc-tree-volatile",
            DurabilityMode::Writeback => "route-d-arc-tree-wal-writeback",
            DurabilityMode::Durable => "route-d-arc-tree-wal-durable",
        }
    }

    fn durability_mode(&self) -> DurabilityMode {
        self.durability
    }

    fn current_revision(&self, branch: BranchId) -> FsResult<u64> {
        let g = self.inner.read();
        Ok(g.branches.get(&branch).ok_or(FsError::NotFound)?.rev)
    }

    fn current_epoch(&self, branch: BranchId) -> FsResult<BranchEpoch> {
        let g = self.inner.read();
        Ok(g.branches.get(&branch).ok_or(FsError::NotFound)?.epoch)
    }

    fn get_inode(&self, branch: BranchId, id: InodeId) -> FsResult<Option<InodeMeta>> {
        let g = self.inner.read();
        let st = g.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(st.inodes.get(&id.0).cloned())
    }

    fn lookup_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.inner.read();
        let st = g.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(st.dentries.get(&(parent.0, name.to_string())).copied().map(InodeId))
    }

    fn readdir(
        &self,
        branch: BranchId,
        dir: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let g = self.inner.read();
        let st = g.branches.get(&branch).ok_or(FsError::NotFound)?;
        Ok(readdir_tree(&st.dentries, dir, cookie, limit))
    }

    fn is_dir_empty(&self, branch: BranchId, dir: InodeId) -> FsResult<bool> {
        let g = self.inner.read();
        let st = g.branches.get(&branch).ok_or(FsError::NotFound)?;
        let mut empty = true;
        st.dentries.range_from(&(dir.0, String::new()), |(p, _), _| {
            if *p == dir.0 {
                empty = false;
                return false;
            }
            false
        });
        Ok(empty)
    }

    fn is_ancestor(
        &self,
        branch: BranchId,
        ancestor: InodeId,
        descendant: InodeId,
    ) -> FsResult<bool> {
        let g = self.inner.read();
        let st = g.branches.get(&branch).ok_or(FsError::NotFound)?;
        check_is_ancestor_via_scan(ancestor, descendant, |id| {
            Ok(find_parent_tree(&st.dentries, id))
        })
    }

    fn apply_plan(&self, plan: &MutationPlan) -> TxOutcome {
        let mut g = self.inner.write();
        // Validate using read-only snapshot of state inside write lock.
        let mut st = match g.branches.get(&plan.branch_id).cloned() {
            Some(s) => s,
            None => return TxOutcome::Aborted(FsError::NotFound),
        };
        if let Err(e) = validate_plan_on_state(&st, plan) {
            return match e {
                FsError::Conflict(msg) => TxOutcome::Conflict(msg),
                other => TxOutcome::Aborted(other),
            };
        }
        if let Err(e) = apply_ops_to_state(&mut st, &plan.ops) {
            return TxOutcome::Aborted(e);
        }
        st.rev += 1;
        let rec = WalRecord::ApplyOps {
            branch: plan.branch_id,
            new_rev: st.rev,
            ops: plan.ops.clone(),
        };
        if let Err(e) = self.append_wal_locked(&mut g, &rec) {
            return TxOutcome::Aborted(e);
        }
        g.branches.insert(plan.branch_id, st.clone());
        let _ = self.maybe_checkpoint_locked(&mut g);
        TxOutcome::Committed { revision: st.rev }
    }

    fn create_snapshot(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<u64> {
        let mut g = self.inner.write();
        let st = g.branches.get(&branch).ok_or(FsError::NotFound)?.clone();
        let rev = st.rev;
        let rec = WalRecord::CreateSnapshot { branch, snapshot };
        self.append_wal_locked(&mut g, &rec)?;
        g.snapshots.insert(snapshot, st);
        self.maybe_checkpoint_locked(&mut g)?;
        Ok(rev)
    }

    fn create_branch_from_snapshot(
        &self,
        snapshot: SnapshotId,
        new_branch: BranchId,
    ) -> FsResult<()> {
        let mut g = self.inner.write();
        if g.branches.contains_key(&new_branch) {
            return Err(FsError::AlreadyExists);
        }
        let st = g.snapshots.get(&snapshot).ok_or(FsError::NotFound)?.clone();
        let rec = WalRecord::CreateBranch {
            snapshot,
            new_branch,
        };
        self.append_wal_locked(&mut g, &rec)?;
        g.branches.insert(
            new_branch,
            TreeState {
                inodes: st.inodes,
                dentries: st.dentries,
                rev: 0,
                epoch: BranchEpoch(1),
            },
        );
        self.maybe_checkpoint_locked(&mut g)?;
        Ok(())
    }

    fn rollback_branch(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<BranchEpoch> {
        let mut g = self.inner.write();
        let snap = g.snapshots.get(&snapshot).ok_or(FsError::NotFound)?.clone();
        let cur = g.branches.get(&branch).ok_or(FsError::NotFound)?.clone();
        let new_epoch = BranchEpoch(cur.epoch.0 + 1);
        let rec = WalRecord::Rollback {
            branch,
            snapshot,
            new_epoch,
        };
        self.append_wal_locked(&mut g, &rec)?;
        let st = g.branches.get_mut(&branch).unwrap();
        st.inodes = snap.inodes;
        st.dentries = snap.dentries;
        st.epoch = new_epoch;
        st.rev += 1;
        self.maybe_checkpoint_locked(&mut g)?;
        Ok(new_epoch)
    }

    fn get_snapshot_inode(&self, snapshot: SnapshotId, id: InodeId) -> FsResult<Option<InodeMeta>> {
        let g = self.inner.read();
        let st = g.snapshots.get(&snapshot).ok_or(FsError::NotFound)?;
        Ok(st.inodes.get(&id.0).cloned())
    }

    fn lookup_snapshot_dentry(
        &self,
        snapshot: SnapshotId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let g = self.inner.read();
        let st = g.snapshots.get(&snapshot).ok_or(FsError::NotFound)?;
        Ok(st.dentries.get(&(parent.0, name.to_string())).copied().map(InodeId))
    }

    fn readdir_snapshot(&self, snapshot: SnapshotId, dir: InodeId) -> FsResult<Vec<Dentry>> {
        let g = self.inner.read();
        let st = g.snapshots.get(&snapshot).ok_or(FsError::NotFound)?;
        Ok(readdir_tree(&st.dentries, dir, None, usize::MAX).entries)
    }

    fn sync_durable(&self) -> FsResult<()> {
        let mut g = self.inner.write();
        if let Some(ref mut writer) = g.wal_writer {
            writer.flush().map_err(|e| FsError::Io(e.to_string()))?;
            writer
                .get_ref()
                .sync_data()
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        Ok(())
    }

    fn bytes_written(&self) -> u64 {
        self.bytes_written.load(Ordering::Relaxed)
    }

    fn approx_memory_bytes(&self) -> usize {
        let g = self.inner.read();
        // Approximate unique in-memory footprint for active branches (plus shared-node overhead).
        let primary_inodes: usize = g.branches.get(&BranchId(0)).map(|b| b.inodes.len()).unwrap_or(0);
        let primary_dentries: usize = g.branches.get(&BranchId(0)).map(|b| b.dentries.len()).unwrap_or(0);
        let branch_overhead = g.branches.len() * 256 + g.snapshots.len() * 128;
        primary_inodes * 192 + primary_dentries * 72 + branch_overhead
    }
}

fn validate_plan_on_state(st: &TreeState, plan: &MutationPlan) -> Result<(), FsError> {
    if st.epoch != plan.expected_epoch {
        return Err(FsError::StaleEpoch);
    }
    for rc in &plan.read_checks {
        if let Some(id) = rc.inode_id {
            let m = st
                .inodes
                .get(&id.0)
                .ok_or_else(|| FsError::Conflict(format!("inode {id} missing")))?;
            if let Some(er) = rc.expected_content_rev {
                if m.content_rev != er {
                    return Err(FsError::Conflict("content_rev mismatch".into()));
                }
            }
            if let Some(ar) = rc.expected_attr_rev {
                if m.attr_rev != ar {
                    return Err(FsError::Conflict("attr_rev mismatch".into()));
                }
            }
        }
    }
    for pred in &plan.predicates {
        match pred {
            proto_common::Predicate::NotExists { parent, name } => {
                if st.dentries.get(&(parent.0, name.clone())).is_some() {
                    return Err(FsError::AlreadyExists);
                }
            }
            proto_common::Predicate::DirEmpty { dir } => {
                let mut empty = true;
                st.dentries.range_from(&(dir.0, String::new()), |(p, _), _| {
                    if *p == dir.0 {
                        empty = false;
                        return false;
                    }
                    false
                });
                if !empty {
                    return Err(FsError::NotEmpty);
                }
            }
            proto_common::Predicate::NotAncestor {
                ancestor,
                descendant,
            } => {
                if check_is_ancestor_via_scan(*ancestor, *descendant, |id| {
                    Ok(find_parent_tree(&st.dentries, id))
                })? {
                    return Err(FsError::RenameCycle);
                }
            }
            proto_common::Predicate::InodeExists { id, expected_rev } => {
                let m = st.inodes.get(&id.0).ok_or(FsError::NotFound)?;
                if let Some(rev) = expected_rev {
                    if m.content_rev != *rev {
                        return Err(FsError::Conflict("inode rev mismatch".into()));
                    }
                }
            }
            proto_common::Predicate::DentryPointsTo {
                parent,
                name,
                expected,
            } => {
                if st.dentries.get(&(parent.0, name.clone())).copied() != Some(expected.0) {
                    return Err(FsError::Conflict("dentry mismatch".into()));
                }
            }
        }
    }
    for op in &plan.ops {
        if let MetaOp::Rename {
            src_parent,
            src_name,
            dst_parent,
            ..
        } = op
        {
            if let Some(&src_id) = st.dentries.get(&(src_parent.0, src_name.clone())) {
                if let Some(m) = st.inodes.get(&src_id) {
                    if m.kind == proto_common::NodeKind::Dir
                        && check_is_ancestor_via_scan(InodeId(src_id), *dst_parent, |id| {
                            Ok(find_parent_tree(&st.dentries, id))
                        })?
                    {
                        return Err(FsError::RenameCycle);
                    }
                }
            }
        }
    }
    Ok(())
}

// Keep validate_plan_against_view import referenced cleanly if needed, or remove unused import.
#[allow(dead_code)]
fn _unused_ref<E: MetadataEngine>(e: &E, p: &MutationPlan) -> Result<(), FsError> {
    validate_plan_against_view(e, p)
}
